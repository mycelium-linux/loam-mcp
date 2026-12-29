//! Per-project ACL enforcement for gateway-native index + VFS tools
//! (2026-12-28, Avery: "gateway ACL go"). Mirrors the board backend
//! decide() core (project-acl.mjs / lib/project-acl.soil): config from
//! MYCELIUM_MCP_PROJECT_ACL (JSON, same shape as the board lane).
//!
//! Semantics, fail-closed:
//! - Env absent/empty: legacy desktop ACL only (rollback-safe).
//! - Env present but unparseable / not an object / empty object:
//!   INVALID — index/VFS tools deny for every principal
//!   (acl_config_invalid) rather than silently widening.
//! - Principal absent from config: not governed (Avery/JW unchanged).
//! - Governed principal: default DENY. Allow only an unexpired grant
//!   row matching (desktop, project) at >= requested level. Hard deny
//!   (desktop or project) overrides grants. Wildcard "*" honoured only
//!   on the principal's own personal-<nick> desktop.
//! - Path -> project: `projects/<slug>/...` or a leading `<slug>/...`
//!   where slug is a granted/hard-denied project; own-personal paths
//!   classify as "*". Anything else is unclassified => deny.
//! - `marbles-board/posts/<cid>.json` is content-scoped: the post's
//!   own project/author/title decide (principal-inbox recipient rule),
//!   never the directory name. `marbles-board/index.json` (all posts)
//!   always denies for governed principals.
//! - `projects/principal-inbox/...` reads additionally require the
//!   caller's nick as a path segment (recipient scope); writes use
//!   the grant alone (creating one's own inbox file).
//! - Every governed decide is audited JSONL (best-effort; audit
//!   failure never widens access). Audit rows carry project slug +
//!   verdict only, never paths or content.
//!
//! projects_* spore tools (2026-12-28, Avery per-project/directors
//! ACL + "JW can direct kurts-law"): the spore receives only the
//! caller's arguments JSON — no principal, no desktops — so the
//! gateway is the enforcement point. Roles are
//! none < read < propose < direct (= write) < share < admin.
//! Governed principals reuse MYCELIUM_MCP_PROJECT_ACL entries;
//! principals who are ungoverned on board/index/VFS but scoped on
//! the projects surface (Avery admin, JW direct-on-kurts-law-only)
//! live in MYCELIUM_MCP_PROJECTS_ROLES, same entry shape, so adding
//! them never narrows their board/index/VFS access. A principal
//! with no entry in either config is default-denied on projects_*.
//! Either env absent = that config contributes no entries (legacy
//! rollback); either present-but-invalid = projects_* deny for
//! everyone. Desktop authorization (principal policy desktops
//! intersected with token-selected desktops) applies regardless.

use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

fn rank(level: &str) -> u8 {
    match level {
        "read" => 1,
        // propose: read + a workspace/proposal that does not take
        // effect alone (projects worktree-open). direct: set
        // direction of record (file-edit, commit-push); "write" is
        // the pre-existing grant spelling of the same rank, so board
        // /index/VFS decide() outcomes are unchanged.
        "propose" => 2,
        "direct" | "write" => 3,
        "share" => 4,
        "admin" => 5,
        _ => 0,
    }
}

/// UTC today as YYYY-MM-DD (civil-from-days, no chrono dependency).
pub fn today_utc() -> String {
    let days = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| (d.as_secs() / 86_400) as i64)
        .unwrap_or(0);
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

#[derive(Debug, Clone)]
pub enum AclState {
    Absent,
    Invalid,
    Config(Value),
}

fn load_env(name: &str) -> AclState {
    match std::env::var(name) {
        Err(_) => AclState::Absent,
        Ok(raw) if raw.trim().is_empty() => AclState::Absent,
        Ok(raw) => match serde_json::from_str::<Value>(&raw) {
            Ok(Value::Object(map)) if !map.is_empty() => AclState::Config(Value::Object(map)),
            _ => AclState::Invalid,
        },
    }
}

pub fn load() -> AclState {
    load_env("MYCELIUM_MCP_PROJECT_ACL")
}

/// projects_*-only role entries (Avery/JW), same shape as the
/// governed config. Kept separate so scoping a principal on the
/// projects surface never governs their board/index/VFS access.
pub fn load_roles() -> AclState {
    load_env("MYCELIUM_MCP_PROJECTS_ROLES")
}

/// Required role level for a projects_* tool; None = not a
/// projects-spore tool. command-exec is arbitrary host command
/// execution in the worktree, beyond direct: admin only.
pub fn projects_tool_level(name: &str) -> Option<&'static str> {
    match name {
        "projects_list_projects" | "projects_preview" | "projects_file_read" => Some("read"),
        "projects_worktree_open" => Some("propose"),
        "projects_file_edit" | "projects_commit_push" => Some("direct"),
        "projects_command_exec" => Some("admin"),
        _ => None,
    }
}

/// Simple identifier (desktop/project/agent slug): the spore builds
/// host paths from these, so anything else is traversal, not a name.
pub fn ident_ok(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 80
        && text != "."
        && text != ".."
        && text
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
}

/// Decide for the projects surface. Like `decide`, except a grant
/// project "*" matches any project on the grant's desktop (JW
/// propose on fpl, own-personal direct) and a grant desktop "*"
/// matches any authorized desktop (Avery admin). Desktop
/// authorization itself is checked by the caller before this.
pub fn projects_decide(
    entry: &Value,
    desktop: &str,
    project: &str,
    action: &str,
) -> (bool, &'static str) {
    if str_list(entry, "hard_deny_desktops").contains(&desktop) {
        return (false, "hard-deny-desktop");
    }
    if str_list(entry, "hard_deny_projects").contains(&project) {
        return (false, "hard-deny-project");
    }
    if let Some(expires) = entry.get("expires").and_then(Value::as_str) {
        if today_utc().as_str() > expires {
            return (false, "grant-expired");
        }
    }
    let granted = entry
        .get("grants")
        .and_then(Value::as_array)
        .map(|grants| {
            grants.iter().any(|g| {
                matches!(g.get("desktop").and_then(Value::as_str),
                         Some(d) if d == desktop || d == "*")
                    && matches!(g.get("project").and_then(Value::as_str),
                                Some(p) if p == project || p == "*")
                    && rank(action) > 0
                    && rank(g.get("level").and_then(Value::as_str).unwrap_or("")) >= rank(action)
            })
        })
        .unwrap_or(false);
    if granted {
        (true, "grant")
    } else {
        (false, "default-deny-no-grant")
    }
}

/// Governed entry for a principal: config key, stable_id, or uuid.
pub fn entry_for<'a>(config: &'a Value, principal: &str) -> Option<&'a Value> {
    if let Some(entry) = config.get(principal) {
        return Some(entry);
    }
    config.as_object()?.values().find(|entry| {
        entry.get("stable_id").and_then(Value::as_str) == Some(principal)
            || entry.get("uuid").and_then(Value::as_str) == Some(principal)
    })
}

pub fn inbox_nick(entry: &Value) -> &str {
    entry.get("inbox_nick").and_then(Value::as_str).unwrap_or("")
}

fn str_list<'a>(entry: &'a Value, key: &str) -> Vec<&'a str> {
    entry
        .get(key)
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

/// Core decide, mirroring project-acl.mjs. `post` is (author, title)
/// for principal-inbox recipient scoping when known.
pub fn decide(
    entry: &Value,
    principal: &str,
    desktop: &str,
    project: &str,
    action: &str,
    post: Option<(&str, &str)>,
) -> (bool, &'static str) {
    if str_list(entry, "hard_deny_desktops").contains(&desktop) {
        return (false, "hard-deny-desktop");
    }
    if str_list(entry, "hard_deny_projects").contains(&project) {
        return (false, "hard-deny-project");
    }
    if let Some(expires) = entry.get("expires").and_then(Value::as_str) {
        if today_utc().as_str() > expires {
            return (false, "grant-expired");
        }
    }
    if project == "principal-inbox" {
        if let Some((author, title)) = post {
            let nick = inbox_nick(entry);
            let own = author == principal
                || (!nick.is_empty() && title.starts_with(&format!("[inbox:{nick}]")));
            if !own {
                return (false, "inbox-recipient-mismatch");
            }
        }
    }
    let own_personal = desktop == format!("personal-{}", inbox_nick(entry));
    let granted = entry
        .get("grants")
        .and_then(Value::as_array)
        .map(|grants| {
            grants.iter().any(|g| {
                g.get("desktop").and_then(Value::as_str) == Some(desktop)
                    && match g.get("project").and_then(Value::as_str) {
                        Some(p) if p == project => true,
                        Some("*") => own_personal,
                        _ => false,
                    }
                    && rank(g.get("level").and_then(Value::as_str).unwrap_or(""))
                        >= rank(action).max(1)
                    && rank(action) > 0
            })
        })
        .unwrap_or(false);
    if granted {
        (true, "grant")
    } else {
        (false, "default-deny-no-grant")
    }
}

/// Normalize a VFS/index path to segments; None on traversal/absolute
/// escapes. Strips `vfs://<desktop>/`, leading `/` and `./`.
pub fn path_segments(path: &str) -> Option<Vec<String>> {
    let mut p = path.trim();
    if let Some(rest) = p.strip_prefix("vfs://") {
        p = rest.split_once('/').map(|(_, tail)| tail).unwrap_or("");
    }
    let p = p.trim_start_matches('/');
    let p = p.strip_prefix("./").unwrap_or(p);
    let mut segments = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => continue,
            ".." => return None,
            s => segments.push(s.to_string()),
        }
    }
    Some(segments)
}

pub fn is_board_post_path(path: &str) -> bool {
    match path_segments(path) {
        Some(segs) => {
            segs.len() == 3
                && segs[0] == "marbles-board"
                && segs[1] == "posts"
                && segs[2].ends_with(".json")
        }
        None => false,
    }
}

pub fn is_board_index_path(path: &str) -> bool {
    matches!(path_segments(path).as_deref(), Some([a, b]) if a == "marbles-board" && b == "index.json")
}

/// Classify a path to a project slug for a governed entry.
/// None = unclassified (deny). Board post paths return None here;
/// they are content-scoped via `decide_board_post`.
pub fn project_of_path(entry: &Value, desktop: &str, path: &str) -> Option<String> {
    let segs = path_segments(path)?;
    if segs.is_empty() {
        // Desktop root: only meaningful on own personal desktop.
        if desktop == format!("personal-{}", inbox_nick(entry)) {
            return Some("*".to_string());
        }
        return None;
    }
    if segs[0] == "projects" {
        return segs.get(1).cloned();
    }
    if segs[0] == "marbles-board" {
        // Directory itself is the marbles-board project; posts/index
        // are handled content-scoped / always-deny by callers.
        return Some("marbles-board".to_string());
    }
    // Leading slug naming a granted or hard-denied project.
    let known = |slug: &str| {
        str_list(entry, "hard_deny_projects").contains(&slug)
            || entry
                .get("grants")
                .and_then(Value::as_array)
                .map(|grants| {
                    grants.iter().any(|g| {
                        g.get("project").and_then(Value::as_str) == Some(slug)
                    })
                })
                .unwrap_or(false)
    };
    if known(&segs[0]) {
        return Some(segs[0].clone());
    }
    if desktop == format!("personal-{}", inbox_nick(entry)) {
        return Some("*".to_string());
    }
    None
}

/// Full path decide for a governed principal (non-board-post paths).
/// Returns (allow, reason, project-for-audit).
pub fn decide_path(
    entry: &Value,
    principal: &str,
    desktop: &str,
    path: &str,
    action: &str,
) -> (bool, &'static str, String) {
    if is_board_index_path(path) {
        return (false, "board-index-aggregate", "marbles-board".to_string());
    }
    let Some(project) = project_of_path(entry, desktop, path) else {
        return (false, "unclassified-path", String::new());
    };
    // principal-inbox VFS reads are recipient-scoped by nick segment;
    // the board surface (recipient-filtered) is the canonical inbox.
    if project == "principal-inbox" && action == "read" {
        let nick = inbox_nick(entry);
        let segs = path_segments(path).unwrap_or_default();
        if nick.is_empty() || !segs.iter().any(|s| s == nick) {
            return (false, "inbox-recipient-mismatch", project);
        }
    }
    let (allow, reason) = decide(entry, principal, desktop, &project, action, None);
    (allow, reason, project)
}

/// Content-scoped decide for a marbles-board post JSON document.
/// Unparseable / missing project => deny.
pub fn decide_board_post(
    entry: &Value,
    principal: &str,
    desktop: &str,
    post_json_text: &str,
    action: &str,
) -> (bool, &'static str, String) {
    let Ok(post) = serde_json::from_str::<Value>(post_json_text) else {
        return (false, "board-post-unparseable", String::new());
    };
    let Some(project) = post.get("project").and_then(Value::as_str) else {
        return (false, "board-post-no-project", String::new());
    };
    let author = post.get("author").and_then(Value::as_str).unwrap_or("");
    let title = post.get("title").and_then(Value::as_str).unwrap_or("");
    let (allow, reason) = decide(
        entry,
        principal,
        desktop,
        project,
        action,
        Some((author, title)),
    );
    (allow, reason, project.to_string())
}

pub fn audit(surface: &str, principal: &str, desktop: &str, project: &str,
             action: &str, allow: bool, reason: &str, extra: Value) {
    let path = std::env::var("MYCELIUM_MCP_PROJECT_ACL_AUDIT")
        .ok()
        .filter(|p| !p.trim().is_empty())
        .unwrap_or_else(|| {
            let home = std::env::var("HOME").unwrap_or_default();
            format!("{home}/.local/share/mycelium/mcp/project-acl-audit.jsonl")
        });
    let row = json!({
        "kind": "project-acl.decide.v1",
        "ts_ms": SystemTime::now().duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as u64).unwrap_or(0),
        "surface": surface,
        "principal": principal,
        "desktop": desktop,
        "project": project,
        "action": action,
        "verdict": if allow { "allow" } else { "deny" },
        "reason": reason,
        "extra": extra,
    });
    if let Some(parent) = std::path::Path::new(&path).parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(mut file) = std::fs::OpenOptions::new().create(true).append(true).open(&path) {
        let _ = writeln!(file, "{row}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> Value {
        serde_json::from_str(
            r#"{
            "daniel@meilech.bio": {
              "uuid": "9eb5fa6d-ed0e-5db5-abf2-9e683f27a191",
              "stable_id": "principal:daniel", "placement": "guest",
              "expires": "2027-01-26", "inbox_nick": "daniel",
              "grants": [
                {"desktop": "fpl", "project": "principal-inbox", "level": "write"},
                {"desktop": "fpl", "project": "marbles-board", "level": "read"},
                {"desktop": "mycelium", "project": "mycelium-program", "level": "read"},
                {"desktop": "personal-daniel", "project": "*", "level": "write"}
              ],
              "hard_deny_projects": ["kurts-leads", "kurts-law", "closing-the-books", "job-hunt"],
              "hard_deny_desktops": ["personal", "puget-audio", "ohm", "personal-jm"]
            },
            "jm@fpl.dev": {
              "stable_id": "principal:jm", "placement": "team", "expires": null,
              "inbox_nick": "jm",
              "grants": [
                {"desktop": "fpl", "project": "principal-inbox", "level": "write"},
                {"desktop": "fpl", "project": "marbles-board", "level": "read"},
                {"desktop": "mycelium", "project": "mycelium-program", "level": "read"},
                {"desktop": "personal-jm", "project": "*", "level": "write"}
              ],
              "hard_deny_projects": ["kurts-leads", "kurts-law", "closing-the-books", "job-hunt"],
              "hard_deny_desktops": ["personal", "puget-audio", "ohm", "personal-daniel"]
            }
          }"#,
        )
        .unwrap()
    }

    fn daniel(cfg: &Value) -> &Value {
        entry_for(cfg, "daniel@meilech.bio").unwrap()
    }

    #[test]
    fn daniel_scoped_allow_and_hard_deny() {
        let cfg = config();
        let e = daniel(&cfg);
        let p = "daniel@meilech.bio";
        // Granted projects by path.
        assert!(decide_path(e, p, "mycelium", "projects/mycelium-program/notes.md", "read").0);
        assert!(decide_path(e, p, "fpl", "projects/principal-inbox/daniel/msg.md", "read").0);
        assert!(decide_path(e, p, "fpl", "projects/principal-inbox/out.md", "write").0);
        assert!(decide_path(e, p, "personal-daniel", "anything/at/all.md", "write").0);
        assert!(decide_path(e, p, "personal-daniel", "", "read").0);
        // Hard deny: kurts + personal desktop + other personal.
        assert_eq!(decide_path(e, p, "fpl", "projects/kurts-law/x.md", "read").1, "hard-deny-project");
        assert_eq!(decide_path(e, p, "fpl", "kurts-law/x.md", "read").1, "hard-deny-project");
        assert_eq!(decide_path(e, p, "personal", "projects/mycelium-program/x.md", "read").1, "hard-deny-desktop");
        assert!(!decide_path(e, p, "personal-jm", "notes.md", "read").0);
        // Default deny: ungranted project, unclassified path, root list.
        assert!(!decide_path(e, p, "fpl", "projects/transmog/x.md", "read").0);
        assert!(!decide_path(e, p, "fpl", "notes/random.md", "read").0);
        assert!(!decide_path(e, p, "fpl", "", "read").0);
        assert!(!decide_path(e, p, "fpl", "projects", "read").0);
        // Write on read grant denies; traversal denies.
        assert!(!decide_path(e, p, "mycelium", "projects/mycelium-program/x.md", "write").0);
        assert!(!decide_path(e, p, "fpl", "projects/mycelium-program/../kurts-law/x.md", "read").0);
        // Inbox read without own nick segment denies.
        assert_eq!(decide_path(e, p, "fpl", "projects/principal-inbox/jm/msg.md", "read").1, "inbox-recipient-mismatch");
        // Board aggregate index always denies.
        assert!(!decide_path(e, p, "fpl", "marbles-board/index.json", "read").0);
    }

    #[test]
    fn board_post_content_scoped() {
        let cfg = config();
        let e = daniel(&cfg);
        let p = "daniel@meilech.bio";
        let post = |project: &str, author: &str, title: &str| {
            json!({"kind": "board.post", "project": project, "author": author,
                   "title": title, "body": "x", "desktop": "fpl"}).to_string()
        };
        assert!(decide_board_post(e, p, "fpl", &post("marbles-board", "avery@fpl.dev", "hi"), "read").0);
        assert!(decide_board_post(e, p, "mycelium", &post("mycelium-program", "avery@fpl.dev", "hi"), "read").0);
        assert!(decide_board_post(e, p, "fpl", &post("principal-inbox", "avery@fpl.dev", "[inbox:daniel] hi"), "read").0);
        assert!(!decide_board_post(e, p, "fpl", &post("principal-inbox", "avery@fpl.dev", "[inbox:jm] hi"), "read").0);
        assert_eq!(decide_board_post(e, p, "fpl", &post("kurts-law", "avery@fpl.dev", "hi"), "read").1, "hard-deny-project");
        assert!(!decide_board_post(e, p, "fpl", &post("transmog", "avery@fpl.dev", "hi"), "read").0);
        assert!(!decide_board_post(e, p, "fpl", "not json", "read").0);
        assert!(!decide_board_post(e, p, "fpl", "{}", "read").0);
    }

    #[test]
    fn jm_precedent_and_ungoverned() {
        let cfg = config();
        // Avery ungoverned: no entry.
        assert!(entry_for(&cfg, "avery@fpl.dev").is_none());
        let jm = entry_for(&cfg, "jm@fpl.dev").unwrap();
        assert!(decide_path(jm, "jm@fpl.dev", "mycelium", "projects/mycelium-program/x.md", "read").0);
        assert!(!decide_path(jm, "jm@fpl.dev", "mycelium", "projects/mycelium-program/x.md", "write").0);
        assert!(!decide_path(jm, "jm@fpl.dev", "personal-daniel", "x.md", "read").0);
        assert!(!decide_path(jm, "jm@fpl.dev", "fpl", "projects/kurts-leads/x.md", "read").0);
        // stable_id lookup (chief:daniel-cos style keys).
        assert!(entry_for(&cfg, "principal:daniel").is_some());
    }

    #[test]
    fn projects_roles_jw_direct_kurts_only() {
        // Avery Dec 28 16:06 PT: JW direct on kurts-law only.
        let roles: Value = serde_json::from_str(
            r#"{
            "avery@fpl.dev": {"inbox_nick": "avery", "expires": null,
              "grants": [{"desktop": "*", "project": "*", "level": "admin"}],
              "hard_deny_desktops": [], "hard_deny_projects": []},
            "jw@fpl.dev": {"inbox_nick": "jw", "expires": null,
              "grants": [
                {"desktop": "fpl", "project": "kurts-law", "level": "direct"},
                {"desktop": "fpl", "project": "*", "level": "propose"},
                {"desktop": "personal-jw", "project": "*", "level": "direct"}
              ],
              "hard_deny_desktops": ["personal", "puget-audio", "ohm",
                                     "personal-daniel", "personal-jm", "personal-nick"],
              "hard_deny_projects": ["kurts-leads", "closing-the-books", "job-hunt"]}
          }"#,
        )
        .unwrap();
        let jw = entry_for(&roles, "jw@fpl.dev").unwrap();
        // Direct kurts-law: read/propose/direct, not admin (exec).
        for level in ["read", "propose", "direct"] {
            assert!(projects_decide(jw, "fpl", "kurts-law", level).0, "{level}");
        }
        assert!(!projects_decide(jw, "fpl", "kurts-law", "admin").0);
        // Other FPL projects: propose (read+worktree) kept, direct denied.
        assert!(projects_decide(jw, "fpl", "transmog", "propose").0);
        assert!(!projects_decide(jw, "fpl", "transmog", "direct").0);
        // Sensitive set + non-own desktops hard-denied.
        assert_eq!(
            projects_decide(jw, "fpl", "kurts-leads", "read").1,
            "hard-deny-project"
        );
        assert_eq!(
            projects_decide(jw, "personal", "kurts-law", "read").1,
            "hard-deny-desktop"
        );
        assert!(!projects_decide(jw, "puget-audio", "x", "read").0);
        assert!(!projects_decide(jw, "ohm", "x", "read").0);
        // Own personal desktop direct.
        assert!(projects_decide(jw, "personal-jw", "anything", "direct").0);
        // Avery admin everywhere (desktop auth still applies upstream).
        let avery = entry_for(&roles, "avery@fpl.dev").unwrap();
        assert!(projects_decide(avery, "fpl", "kurts-law", "admin").0);
        assert!(projects_decide(avery, "personal", "x", "direct").0);
        // Governed entries reuse: Daniel/JM kurts hard-deny, read
        // grant does not reach propose (worktree-open).
        let cfg = config();
        let daniel = entry_for(&cfg, "daniel@meilech.bio").unwrap();
        assert_eq!(
            projects_decide(daniel, "fpl", "kurts-law", "read").1,
            "hard-deny-project"
        );
        assert!(projects_decide(daniel, "mycelium", "mycelium-program", "read").0);
        assert!(!projects_decide(daniel, "mycelium", "mycelium-program", "propose").0);
        assert!(projects_decide(daniel, "personal-daniel", "x", "direct").0);
        let jm = entry_for(&cfg, "jm@fpl.dev").unwrap();
        assert!(!projects_decide(jm, "fpl", "kurts-law", "read").0);
        // Tool levels + ident validation.
        assert_eq!(
            projects_tool_level("projects_worktree_open"),
            Some("propose")
        );
        assert_eq!(projects_tool_level("projects_file_edit"), Some("direct"));
        assert_eq!(projects_tool_level("projects_commit_push"), Some("direct"));
        assert_eq!(projects_tool_level("projects_command_exec"), Some("admin"));
        assert_eq!(projects_tool_level("board_read"), None);
        assert!(ident_ok("kurts-law"));
        assert!(!ident_ok("../personal"));
        assert!(!ident_ok("a/b"));
        assert!(!ident_ok(""));
    }

    #[test]
    fn today_shape() {
        let t = today_utc();
        assert_eq!(t.len(), 10);
        assert!(t.as_str() >= "2026-01-01" && t.as_str() <= "2100-01-01");
    }
}

//! Native `index` MCP family: index_search/fetch/chain/state/cluster over
//! the per-Desktop soil:index SQLite database (`<desktop-root>/.fungos/
//! soil-index.sqlite3`, schema owned by Loam `vfs_host`).
//!
//! Pattern A catalog (wit/mcp-tools/families.wit `interface index`) with a
//! native Rust handler, like `loam_*`/`directors_*`: the Soil projection
//! image has no soil:index runner capability and cannot read SQLite, so a
//! Soil projection cannot serve these tools today. Read-only: the DB is
//! opened `SQLITE_OPEN_READ_ONLY` + `PRAGMA query_only`; this module never
//! refreshes or writes. Query embedding is local Model2Vec (same crate,
//! model, and encode args as the Loam host indexer) over a vendored model
//! directory; a caller-supplied `query_vector` still wins, and vectors
//! from a different model id are never mixed (typed degraded reason). Desktop ACL (principal policy intersected
//! with the caller's selected desktops) is enforced before any DB path is
//! resolved, and one call only ever opens one Desktop's DB, so results can
//! never merge across desktops.
//!
//! Token-compact contract (2026-12-25 optimization): `index_search` and
//! `index_fetch` default to `format:"compact"` — short keys, a short
//! resolvable handle (`<content-prefix-12>:<ordinal>`) instead of repeated
//! 95-char chunk_ids, server-extracted evidence windows so most queries
//! need no fetch, and a minimal envelope whose `tok` counts the actual
//! compact payload chars/4. `format:"full"` is the legacy shape verbatim
//! (legacy defaults included). Ranking adds an exact-term boost over the
//! RRF score (entity/capitalized terms weighted) plus near-duplicate
//! suppression by normalized-text hash, and `mode:"auto"` routes
//! entity/identifier/quoted/short queries to lexical+boost and paraphrase
//! to hybrid. Every index result also carries `mcp_content` with the
//! compact JSON text once (see `with_mcp_content`), so the gateway
//! envelope no longer pretty-prints a second copy.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Mutex, OnceLock};
use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{Connection, OpenFlags};
use serde_json::{json, Map, Value};

pub fn is_index_tool(name: &str) -> bool {
    matches!(
        name,
        "index_search" | "index_fetch" | "index_chain" | "index_state" | "index_cluster"
    )
}

#[derive(Debug)]
pub struct IndexError {
    pub code: i64,
    pub kind: &'static str,
    pub message: String,
    pub data: Value,
}

impl IndexError {
    fn new(code: i64, kind: &'static str, message: impl Into<String>, data: Value) -> Self {
        Self { code, kind, message: message.into(), data }
    }
    fn invalid(message: impl Into<String>, data: Value) -> Self {
        Self::new(-32602, "invalid", message, data)
    }
    fn forbidden(message: impl Into<String>, data: Value) -> Self {
        Self::new(-32003, "forbidden_scope", message, data)
    }
    fn not_ready(message: impl Into<String>, data: Value) -> Self {
        Self::new(-32004, "not_ready", message, data)
    }
    fn unsupported(message: impl Into<String>, data: Value) -> Self {
        Self::new(-32004, "unsupported", message, data)
    }
    fn io(message: impl Into<String>, data: Value) -> Self {
        Self::new(-32004, "dependency_unavailable", message, data)
    }
}

type R<T> = Result<T, IndexError>;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn arg_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key).and_then(Value::as_str).map(str::trim).filter(|s| !s.is_empty())
}

fn arg_i64(args: &Value, key: &str, default: i64, min: i64, max: i64) -> i64 {
    args.get(key)
        .and_then(Value::as_i64)
        .unwrap_or(default)
        .clamp(min, max)
}

fn arg_str_list(args: &Value, key: &str, max: usize) -> Vec<String> {
    args.get(key)
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .take(max)
                .collect()
        })
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Desktop registry + ACL (mirrors runtime/wit-projection.soil semantics:
// ~/.config/fungos/desktops/*.toml id/root, principal policy desktops,
// intersected with the caller's selected desktops when present).

#[derive(Debug, Clone)]
struct Desktop {
    id: String,
    root: PathBuf,
}

fn desktops_dir() -> PathBuf {
    if let Ok(dir) = std::env::var("MYCELIUM_MCP_DESKTOPS_DIR") {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir);
        }
    }
    let home = std::env::var("HOME").unwrap_or_default();
    PathBuf::from(home).join(".config/fungos/desktops")
}

fn expand_home(value: &str) -> PathBuf {
    if let Some(rest) = value.strip_prefix("~/") {
        let home = std::env::var("HOME").unwrap_or_default();
        return PathBuf::from(home).join(rest);
    }
    PathBuf::from(value)
}

/// Minimal top-level `key = "value"` TOML read, same subset the Soil
/// projection parses (id/root only; sections and projects ignored).
fn parse_desktop_toml(text: &str, stem: &str) -> Option<Desktop> {
    let mut id = String::new();
    let mut root = String::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('[') {
            continue;
        }
        let Some((key, raw)) = line.split_once('=') else { continue };
        let value = raw
            .trim()
            .trim_matches('"')
            .trim_matches('\'')
            .to_string();
        match key.trim() {
            "id" => id = value,
            "root" => root = value,
            _ => {}
        }
    }
    if root.is_empty() {
        return None;
    }
    Some(Desktop {
        id: if id.is_empty() { stem.to_string() } else { id },
        root: expand_home(&root),
    })
}

fn load_desktops() -> Vec<Desktop> {
    let dir = desktops_dir();
    let mut out = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&dir) {
        let mut paths: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().map(|e| e == "toml").unwrap_or(false))
            .collect();
        paths.sort();
        for path in paths {
            let stem = path
                .file_stem()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_default();
            if let Ok(text) = std::fs::read_to_string(&path) {
                if let Some(desktop) = parse_desktop_toml(&text, &stem) {
                    out.push(desktop);
                }
            }
        }
    }
    out
}

/// Desktops this principal may use. Fail closed: no policy entry, no
/// desktops. `"*"` in policy means every registered desktop; a non-empty
/// caller selection only ever narrows.
fn allowed_desktops(
    principals_json: &str,
    principal: &str,
    selected: &[String],
    registry: &[Desktop],
) -> (Vec<String>, Option<String>) {
    let policy: Value = serde_json::from_str(principals_json).unwrap_or(Value::Null);
    let Some(entry) = policy.get(principal) else {
        return (Vec::new(), None);
    };
    let default_desktop = entry
        .get("default_desktop")
        .and_then(Value::as_str)
        .map(str::to_string);
    let mut allowed: Vec<String> = match entry.get("desktops") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect(),
        Some(Value::String(value)) if value == "*" => {
            registry.iter().map(|d| d.id.clone()).collect()
        }
        _ => Vec::new(),
    };
    if allowed.iter().any(|d| d == "*") {
        allowed = registry.iter().map(|d| d.id.clone()).collect();
    }
    if !selected.is_empty() {
        allowed.retain(|d| selected.iter().any(|s| s == d));
    }
    (allowed, default_desktop)
}

fn resolve_desktop(
    args: &Value,
    principal: &str,
    principals_json: &str,
    selected: &[String],
) -> R<Desktop> {
    let registry = load_desktops();
    let (allowed, default_desktop) =
        allowed_desktops(principals_json, principal, selected, &registry);
    let requested = arg_str(args, "desktop").map(str::to_string);
    let id = match requested {
        Some(id) => id,
        None => match default_desktop.filter(|d| allowed.iter().any(|a| a == d)) {
            Some(id) => id,
            None if allowed.len() == 1 => allowed[0].clone(),
            None => {
                return Err(IndexError::invalid(
                    "desktop is required; this principal has no usable default desktop",
                    json!({"allowed_desktops": allowed}),
                ))
            }
        },
    };
    if !allowed.iter().any(|a| a == &id) {
        return Err(IndexError::forbidden(
            format!("desktop {id} is outside the authorized scope"),
            json!({"desktop": id, "allowed_desktops": allowed}),
        ));
    }
    registry
        .into_iter()
        .find(|d| d.id == id)
        .ok_or_else(|| {
            IndexError::invalid(
                format!("desktop {id} is allowed but not in the desktop registry"),
                json!({"desktop": id}),
            )
        })
}

/// Operator override: LOAM_GATEWAY_INDEX_DB_DIR/<desktop>.sqlite3, else the
/// canonical per-root DB. The override exists so an operator can point a
/// desktop at a Lane-A-built DB explicitly; it is never set by default and
/// must never alias one desktop's DB to another desktop.
fn index_db_path(desktop: &Desktop) -> PathBuf {
    if let Ok(dir) = std::env::var("LOAM_GATEWAY_INDEX_DB_DIR") {
        if !dir.trim().is_empty() {
            return PathBuf::from(dir).join(format!("{}.sqlite3", desktop.id));
        }
    }
    desktop.root.join(".fungos").join("soil-index.sqlite3")
}

fn open_index(desktop: &Desktop) -> R<(Connection, PathBuf)> {
    let path = index_db_path(desktop);
    if !path.is_file() {
        return Err(IndexError::not_ready(
            format!(
                "no soil:index database for desktop {} yet (checked {})",
                desktop.id,
                path.display()
            ),
            json!({"desktop": desktop.id, "db_path": path.display().to_string(), "ready": false}),
        ));
    }
    let conn = Connection::open_with_flags(
        &path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| {
        IndexError::io(
            format!("open index DB for {}: {e}", desktop.id),
            json!({"desktop": desktop.id, "db_path": path.display().to_string()}),
        )
    })?;
    let _ = conn.busy_timeout(std::time::Duration::from_millis(2000));
    let _ = conn.execute_batch("PRAGMA query_only = ON;");
    Ok((conn, path))
}

fn table_columns(conn: &Connection, table: &str) -> HashSet<String> {
    let mut cols = HashSet::new();
    if let Ok(mut stmt) = conn.prepare(&format!("PRAGMA table_info({table})")) {
        if let Ok(rows) = stmt.query_map([], |row| row.get::<_, String>(1)) {
            for name in rows.flatten() {
                cols.insert(name);
            }
        }
    }
    cols
}

fn count(conn: &Connection, sql: &str) -> i64 {
    conn.query_row(sql, [], |row| row.get::<_, i64>(0)).unwrap_or(0)
}

fn meta_map(conn: &Connection) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    if let Ok(mut stmt) = conn.prepare("SELECT key, value FROM meta") {
        if let Ok(rows) = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        }) {
            for pair in rows.flatten() {
                out.insert(pair.0, pair.1);
            }
        }
    }
    out
}

fn state_value(desktop: &Desktop) -> Value {
    let path = index_db_path(desktop);
    if !path.is_file() {
        return json!({
            "desktop": desktop.id,
            "root": desktop.root.display().to_string(),
            "db_path": path.display().to_string(),
            "ready": false,
            "reason": "no soil:index database for this desktop root yet",
        });
    }
    match open_index(desktop) {
        Ok((conn, _)) => {
            let meta = meta_map(&conn);
            let mut vectors_by_model = Map::new();
            if let Ok(mut stmt) =
                conn.prepare("SELECT model, dimension, count(*) FROM vectors GROUP BY model, dimension")
            {
                if let Ok(rows) = stmt.query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, i64>(2)?,
                    ))
                }) {
                    for (model, dimension, n) in rows.flatten() {
                        vectors_by_model.insert(
                            model,
                            json!({"dimension": dimension, "vectors": n}),
                        );
                    }
                }
            }
            let rebuilt_at_ms = meta
                .get("rebuilt_at_ms")
                .and_then(|v| v.parse::<i64>().ok());
            json!({
                "desktop": desktop.id,
                "root": desktop.root.display().to_string(),
                "db_path": path.display().to_string(),
                "ready": meta.get("ready").map(|v| v == "1").unwrap_or(false),
                "generation": meta.get("generation").and_then(|v| v.parse::<i64>().ok()),
                "rebuilt_at_ms": rebuilt_at_ms,
                "age_ms": rebuilt_at_ms.map(|t| now_ms() - t),
                "entries": count(&conn, "SELECT count(*) FROM entries"),
                "chunks": count(&conn, "SELECT count(*) FROM chunks"),
                "fts_rows": count(&conn, "SELECT count(*) FROM chunks_fts"),
                "vectors": count(&conn, "SELECT count(*) FROM vectors"),
                "vectors_by_model": Value::Object(vectors_by_model),
                "gateway_embedder": embedder_status(),
            })
        }
        Err(error) => json!({
            "desktop": desktop.id,
            "root": desktop.root.display().to_string(),
            "db_path": path.display().to_string(),
            "ready": false,
            "reason": error.message,
        }),
    }
}


// ---------------------------------------------------------------------------
// Gateway query embedder: local Model2Vec, mirroring Loam host
// `vfs_host::embeddings::Model2VecEmbedder` (model2vec-rs 0.4,
// `encode_with_args(texts, Some(512), 32)`, model_id `model2vec:<path>`).
// Config (gateway names win, indexer names accepted so one env configures
// both): LOAM_GATEWAY_INDEX_EMBEDDER|LOAM_INDEX_EMBEDDER =
// model2vec|none (unset: model2vec iff a vendored model dir exists),
// LOAM_GATEWAY_INDEX_MODEL_PATH|LOAM_INDEX_MODEL_PATH (default
// ~/.local/share/loam/models/potion-base-8M). Local path load only; the
// gateway never downloads a model and never calls hosted inference, so
// personal queries stay on-host. Load is lazy (first semantic search) and
// cached for the process; a load failure is a typed degraded reason, not
// a gateway failure, and lexical search keeps working.

struct GatewayEmbedder {
    model: Mutex<model2vec_rs::model::StaticModel>,
    model_id: String,
    dimension: usize,
}

/// Pure config resolution, unit-tested. `default_path` is the vendored
/// candidate (already existence-checked by the caller when mode is unset).
fn embedder_config(
    mode: &str,
    explicit_path: Option<PathBuf>,
    default_path: Option<PathBuf>,
) -> Result<Option<PathBuf>, String> {
    match mode {
        "none" | "off" => Ok(None),
        "model2vec" => match explicit_path.or(default_path) {
            Some(path) => Ok(Some(path)),
            None => Err(
                "gateway embedder mode=model2vec but no vendored model directory                  (set LOAM_GATEWAY_INDEX_MODEL_PATH)"
                    .to_string(),
            ),
        },
        "" => Ok(explicit_path.or(default_path)),
        other => Err(format!(
            "gateway embedder mode {other:?} is not model2vec|none"
        )),
    }
}

fn embedder_env_config() -> Result<Option<PathBuf>, String> {
    let mode = std::env::var("LOAM_GATEWAY_INDEX_EMBEDDER")
        .or_else(|_| std::env::var("LOAM_INDEX_EMBEDDER"))
        .unwrap_or_default();
    let explicit = std::env::var_os("LOAM_GATEWAY_INDEX_MODEL_PATH")
        .or_else(|| std::env::var_os("LOAM_INDEX_MODEL_PATH"))
        .map(PathBuf::from);
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let default = home
        .map(|h| h.join(".local/share/loam/models/potion-base-8M"))
        .filter(|p| p.is_dir());
    // An explicit path that does not exist is a config error worth naming,
    // not a silent fallthrough to a different model.
    if let Some(path) = &explicit {
        if mode != "none" && mode != "off" && !path.is_dir() {
            return Err(format!(
                "gateway embedder model path {} is not a directory",
                path.display()
            ));
        }
    }
    embedder_config(&mode, explicit, default)
}

/// Config-only status for index_state; never loads the model.
fn embedder_status() -> Value {
    match embedder_env_config() {
        Ok(Some(path)) => json!({
            "configured": true,
            "kind": "model2vec",
            "model_id": format!("model2vec:{}", path.display()),
            "model_path": path.display().to_string(),
            "local_only": true,
        }),
        Ok(None) => json!({
            "configured": false,
            "kind": "model2vec",
            "reason": "no vendored Model2Vec model directory or embedder disabled",
            "local_only": true,
        }),
        Err(reason) => json!({
            "configured": false,
            "kind": "model2vec",
            "reason": reason,
            "local_only": true,
        }),
    }
}

fn gateway_embedder() -> Result<&'static GatewayEmbedder, String> {
    static EMBEDDER: OnceLock<Result<GatewayEmbedder, String>> = OnceLock::new();
    EMBEDDER
        .get_or_init(|| {
            let path = embedder_env_config()?
                .ok_or_else(|| "gateway embedder not configured (no vendored Model2Vec model directory, or disabled)".to_string())?;
            let model = model2vec_rs::model::StaticModel::from_pretrained(&path, None, None, None)
                .map_err(|e| format!("load vendored Model2Vec {}: {e}", path.display()))?;
            let dimension = model.dim();
            Ok(GatewayEmbedder {
                model: Mutex::new(model),
                model_id: format!("model2vec:{}", path.display()),
                dimension,
            })
        })
        .as_ref()
        .map_err(|e| e.clone())
}

/// Vectors from two models must never mix: exact model_id match required.
fn model_matches(embedder_model_id: &str, indexed_model: &str) -> bool {
    embedder_model_id == indexed_model
}

/// Embed one query locally. Err is a human/typed degraded reason.
fn embed_query(q: &str, indexed_model: &str) -> Result<(Vec<f64>, String, usize), String> {
    let embedder = gateway_embedder()?;
    if !model_matches(&embedder.model_id, indexed_model) {
        return Err(format!(
            "gateway embedder {} does not match indexed model {}; refusing to mix vector spaces",
            embedder.model_id, indexed_model
        ));
    }
    let vectors = {
        let model = embedder
            .model
            .lock()
            .map_err(|_| "gateway embedder model lock poisoned".to_string())?;
        model.encode_with_args(&[q.to_string()], Some(512), 32)
    };
    let vector = vectors
        .into_iter()
        .next()
        .ok_or_else(|| "gateway embedder returned no vector".to_string())?;
    if vector.len() != embedder.dimension {
        return Err(format!(
            "gateway embedder dimension {} != model dimension {}",
            vector.len(),
            embedder.dimension
        ));
    }
    Ok((
        vector.iter().map(|x| *x as f64).collect(),
        embedder.model_id.clone(),
        embedder.dimension,
    ))
}

// ---------------------------------------------------------------------------
// index_search: FTS5 bm25 + exact-cosine semantic, RRF-merged.

#[derive(Debug, Clone)]
struct Hit {
    chunk_id: String,
    path: String,
    content_id: String,
    ordinal: i64,
    start: i64,
    end: i64,
    offsets_estimated: bool,
    title: String,
    tags: Vec<String>,
    kind: String,
    media_type: String,
    updated_at_ms: i64,
    snippet: Option<String>,
    bm25: Option<f64>,
    lexical_rank: Option<usize>,
    cosine: Option<f64>,
    semantic_rank: Option<usize>,
    score: f64,
    /// Chunk text, fetched only for the top candidate pool (exact-term
    /// boost, near-dupe hash, evidence extraction). Never serialized raw
    /// by search; evidence windows are cut from it.
    text: Option<String>,
    /// Weighted fraction of distinct query terms present in text/path.
    term_frac: f64,
}

fn title_of(path: &str) -> String {
    path.rsplit('/').next().unwrap_or(path).to_string()
}

fn parse_tags(raw: Option<String>) -> Vec<String> {
    let Some(raw) = raw else { return Vec::new() };
    if let Ok(Value::Array(items)) = serde_json::from_str::<Value>(&raw) {
        return items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect();
    }
    raw.split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Column expressions tolerant of Lane-A schema growth: real span/tag/title
/// columns win when present, otherwise offsets are estimated from the
/// host's fixed 4 KiB chunking and labelled as such.
struct Schema {
    chunk_start: String,
    chunk_end: String,
    estimated: bool,
    tags: String,
    title: String,
}

fn schema(conn: &Connection) -> Schema {
    let chunks = table_columns(conn, "chunks");
    let entries = table_columns(conn, "entries");
    // Loam host (soil:index 1.3.0) writes chunks.span_start/span_end;
    // accept start/end as a fallback spelling.
    let span_cols = if chunks.contains("span_start") && chunks.contains("span_end") {
        Some(("c.span_start", "c.span_end"))
    } else if chunks.contains("start") && chunks.contains("end") {
        Some(("c.start", "c.end"))
    } else {
        None
    };
    let has_span = span_cols.is_some();
    Schema {
        chunk_start: span_cols.map(|(s, _)| s.into()).unwrap_or_else(|| "c.ordinal * 4096".into()),
        chunk_end: span_cols
            .map(|(_, e)| e.into())
            .unwrap_or_else(|| "c.ordinal * 4096 + length(c.text)".into()),
        estimated: !has_span,
        tags: if entries.contains("tags") { "e.tags".into() } else { "NULL".into() },
        title: if entries.contains("title") { "e.title".into() } else { "NULL".into() },
    }
}

fn fts_query(q: &str) -> String {
    // Same tokenization contract as the Loam host: quoted tokens OR-joined.
    // Quoting every token keeps user input out of FTS5 operator syntax.
    q.split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|t| !t.is_empty())
        .take(32)
        .map(|t| format!("\"{}\"", t.replace('"', "")))
        .collect::<Vec<_>>()
        .join(" OR ")
}

fn lexical_hits(
    conn: &Connection,
    schema: &Schema,
    q: &str,
    kinds: &[String],
    since_ms: Option<i64>,
    snippet_chars: i64,
    pool: i64,
) -> R<Vec<Hit>> {
    let fts = fts_query(q);
    if fts.is_empty() {
        return Err(IndexError::invalid("q has no searchable tokens", json!({})));
    }
    let snippet_expr = if snippet_chars > 0 {
        "snippet(chunks_fts, 2, '', '', '…', 16)"
    } else {
        "NULL"
    };
    let sql = format!(
        "SELECT c.chunk_id, c.path, c.content_id, c.ordinal, {start}, {end}, \
         e.kind, e.media_type, e.updated_at_ms, {tags}, {title}, \
         bm25(chunks_fts), {snippet} \
         FROM chunks_fts \
         JOIN chunks c ON c.chunk_id = chunks_fts.chunk_id \
         JOIN entries e ON e.path = c.path \
         WHERE chunks_fts MATCH ?1 \
         ORDER BY bm25(chunks_fts) LIMIT ?2",
        start = schema.chunk_start,
        end = schema.chunk_end,
        tags = schema.tags,
        title = schema.title,
        snippet = snippet_expr,
    );
    let mut stmt = conn.prepare(&sql).map_err(|e| {
        IndexError::io(format!("prepare lexical search: {e}"), json!({}))
    })?;
    let rows = stmt
        .query_map(rusqlite::params![fts, pool], |row| {
            Ok(Hit {
                chunk_id: row.get(0)?,
                path: row.get(1)?,
                content_id: row.get(2)?,
                ordinal: row.get(3)?,
                start: row.get(4)?,
                end: row.get(5)?,
                offsets_estimated: schema.estimated,
                kind: row.get::<_, Option<String>>(6)?.unwrap_or_default(),
                media_type: row.get::<_, Option<String>>(7)?.unwrap_or_default(),
                updated_at_ms: row.get::<_, Option<i64>>(8)?.unwrap_or(0),
                tags: parse_tags(row.get::<_, Option<String>>(9)?),
                title: row
                    .get::<_, Option<String>>(10)?
                    .filter(|t| !t.is_empty())
                    .unwrap_or_default(),
                bm25: row.get(11)?,
                snippet: row.get(12)?,
                lexical_rank: None,
                cosine: None,
                semantic_rank: None,
                score: 0.0,
                text: None,
                term_frac: 0.0,
            })
        })
        .map_err(|e| IndexError::io(format!("lexical search: {e}"), json!({})))?;
    let mut hits = Vec::new();
    for row in rows {
        let mut hit = row.map_err(|e| IndexError::io(format!("lexical row: {e}"), json!({})))?;
        if !kinds.is_empty() && !kinds.iter().any(|k| k == &hit.kind) {
            continue;
        }
        if let Some(since) = since_ms {
            if hit.updated_at_ms < since {
                continue;
            }
        }
        if hit.title.is_empty() {
            hit.title = title_of(&hit.path);
        }
        if let Some(snippet) = &hit.snippet {
            let capped: String = snippet.chars().take(snippet_chars as usize).collect();
            hit.snippet = Some(capped);
        }
        hit.lexical_rank = Some(hits.len());
        hits.push(hit);
    }
    Ok(hits)
}

fn decode_vector(blob: &[u8], dimension: i64) -> Option<Vec<f32>> {
    // Host stores little-endian f32 (indexer.rs vectors blob).
    if dimension <= 0 || blob.len() != dimension as usize * 4 {
        return None;
    }
    Some(
        blob.chunks_exact(4)
            .map(|b| f32::from_le_bytes([b[0], b[1], b[2], b[3]]))
            .collect(),
    )
}

fn cosine(a: &[f64], b: &[f32], b_norm: f64) -> Option<f64> {
    if a.len() != b.len() || b_norm <= 0.0 {
        return None;
    }
    let a_norm = a.iter().map(|x| x * x).sum::<f64>().sqrt();
    if a_norm <= 0.0 {
        return None;
    }
    let dot: f64 = a.iter().zip(b.iter()).map(|(x, y)| x * *y as f64).sum();
    Some(dot / (a_norm * b_norm))
}

fn semantic_hits(
    conn: &Connection,
    schema: &Schema,
    model: &str,
    query_vector: &[f64],
    kinds: &[String],
    since_ms: Option<i64>,
    pool: usize,
) -> R<Vec<Hit>> {
    let sql = format!(
        "SELECT c.chunk_id, c.path, c.content_id, c.ordinal, {start}, {end}, \
         e.kind, e.media_type, e.updated_at_ms, {tags}, {title}, \
         v.dimension, v.vector, v.norm \
         FROM vectors v \
         JOIN chunks c ON c.chunk_id = v.chunk_id \
         JOIN entries e ON e.path = c.path \
         WHERE v.model = ?1",
        start = schema.chunk_start,
        end = schema.chunk_end,
        tags = schema.tags,
        title = schema.title,
    );
    let mut stmt = conn
        .prepare(&sql)
        .map_err(|e| IndexError::io(format!("prepare semantic search: {e}"), json!({})))?;
    let rows = stmt
        .query_map(rusqlite::params![model], |row| {
            Ok((
                Hit {
                    chunk_id: row.get(0)?,
                    path: row.get(1)?,
                    content_id: row.get(2)?,
                    ordinal: row.get(3)?,
                    start: row.get(4)?,
                    end: row.get(5)?,
                    offsets_estimated: schema.estimated,
                    kind: row.get::<_, Option<String>>(6)?.unwrap_or_default(),
                    media_type: row.get::<_, Option<String>>(7)?.unwrap_or_default(),
                    updated_at_ms: row.get::<_, Option<i64>>(8)?.unwrap_or(0),
                    tags: parse_tags(row.get::<_, Option<String>>(9)?),
                    title: row
                        .get::<_, Option<String>>(10)?
                        .filter(|t| !t.is_empty())
                        .unwrap_or_default(),
                    bm25: None,
                    snippet: None,
                    lexical_rank: None,
                    cosine: None,
                    semantic_rank: None,
                    score: 0.0,
                    text: None,
                    term_frac: 0.0,
                },
                row.get::<_, i64>(11)?,
                row.get::<_, Vec<u8>>(12)?,
                row.get::<_, f64>(13)?,
            ))
        })
        .map_err(|e| IndexError::io(format!("semantic search: {e}"), json!({})))?;
    let mut scored: Vec<Hit> = Vec::new();
    for row in rows {
        let (mut hit, dimension, blob, norm) =
            row.map_err(|e| IndexError::io(format!("semantic row: {e}"), json!({})))?;
        if !kinds.is_empty() && !kinds.iter().any(|k| k == &hit.kind) {
            continue;
        }
        if let Some(since) = since_ms {
            if hit.updated_at_ms < since {
                continue;
            }
        }
        let Some(vector) = decode_vector(&blob, dimension) else { continue };
        let Some(cos) = cosine(query_vector, &vector, norm) else { continue };
        if hit.title.is_empty() {
            hit.title = title_of(&hit.path);
        }
        hit.cosine = Some(cos);
        scored.push(hit);
    }
    scored.sort_by(|a, b| {
        b.cosine
            .unwrap_or(f64::MIN)
            .partial_cmp(&a.cosine.unwrap_or(f64::MIN))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    scored.truncate(pool);
    for (rank, hit) in scored.iter_mut().enumerate() {
        hit.semantic_rank = Some(rank);
    }
    Ok(scored)
}

fn pick_model(conn: &Connection, requested: Option<&str>) -> R<Option<String>> {
    if let Some(model) = requested {
        return Ok(Some(model.to_string()));
    }
    let mut stmt = conn
        .prepare("SELECT model, count(*) AS n FROM vectors GROUP BY model ORDER BY n DESC")
        .map_err(|e| IndexError::io(format!("list vector models: {e}"), json!({})))?;
    let models: Vec<String> = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|e| IndexError::io(format!("list vector models: {e}"), json!({})))?
        .flatten()
        .collect();
    match models.len() {
        0 => Ok(None),
        1 => Ok(Some(models[0].clone())),
        _ => Err(IndexError::invalid(
            "multiple embedding models are indexed; pass model explicitly so vectors never mix",
            json!({"models": models}),
        )),
    }
}

// ---------------------------------------------------------------------------
// Compact contract helpers: format, handles, query terms, exact-term boost,
// evidence windows, near-dupe keys, handle resolution.

/// `format:"compact"` is the new default; `format:"full"` is the legacy
/// shape (and legacy defaults) verbatim.
fn compact_format(args: &Value) -> R<bool> {
    match arg_str(args, "format") {
        None | Some("compact") => Ok(true),
        Some("full") => Ok(false),
        Some(other) => Err(IndexError::invalid(
            "format must be compact or full",
            json!({"format": other}),
        )),
    }
}

/// Short resolvable handle: first 12 chars of the content_id hash segment
/// plus the chunk ordinal, e.g. `074d28e19dd7:0` (<=24 chars for any
/// realistic ordinal). `index_fetch`/`index_chain` resolve it by
/// content-prefix + ordinal; ambiguity is a typed error, never a guess.
fn handle_of(content_id: &str, ordinal: i64) -> String {
    let segment = content_id.rsplit(':').next().unwrap_or(content_id);
    let prefix: String = segment.chars().take(12).collect();
    format!("{prefix}:{ordinal}")
}

fn round4(value: f64) -> f64 {
    (value * 10_000.0).round() / 10_000.0
}

#[derive(Debug, Clone)]
struct QTerm {
    term: String,
    weight: f64,
    entity: bool,
}

const STOPWORDS: &[&str] = &[
    "a", "an", "the", "of", "to", "in", "on", "for", "and", "or", "is", "are", "was", "were",
    "how", "what", "when", "where", "why", "who", "does", "do", "did", "with", "from", "that",
    "this", "it", "as", "at", "by", "be", "can", "i", "we", "you", "my", "our", "me", "about",
];

/// Distinct query terms with entity weighting. A term is an entity when it
/// was quoted, contains an uppercase letter (names, acronyms, CamelCase),
/// a digit, or identifier punctuation (`_`, internal `.`/`-`/`/`). Entity
/// terms weigh 2x in the exact-term boost; stopwords are dropped unless
/// quoted/entity. Order is first-appearance (phrase bonus uses it).
fn parse_query_terms(q: &str) -> Vec<QTerm> {
    let mut quoted: HashSet<String> = HashSet::new();
    let mut rest = q;
    while let Some(open) = rest.find('"') {
        let after = &rest[open + 1..];
        let Some(close) = after.find('"') else { break };
        for token in after[..close].split(|c: char| !c.is_alphanumeric() && c != '_') {
            if !token.is_empty() {
                quoted.insert(token.to_lowercase());
            }
        }
        rest = &after[close + 1..];
    }
    let mut terms: Vec<QTerm> = Vec::new();
    for raw in q.split(|c: char| c.is_whitespace()) {
        let token = raw.trim_matches(|c: char| !c.is_alphanumeric() && c != '_' && c != '.');
        if token.is_empty() {
            continue;
        }
        let has_upper = token.chars().any(|c| c.is_uppercase());
        let has_digit = token.chars().any(|c| c.is_ascii_digit());
        let identifier = token.contains('_')
            || token.trim_matches('.').contains('.')
            || (token.contains('-') && has_digit);
        // Split hyphenated/slashed words into searchable parts, but keep
        // underscored identifiers whole (FTS tokenizes them whole too).
        let parts: Vec<&str> = if token.contains('_') {
            vec![token]
        } else {
            token
                .split(|c: char| !c.is_alphanumeric())
                .filter(|t| !t.is_empty())
                .collect()
        };
        for part in parts {
            let term = part.to_lowercase();
            if term.chars().count() < 2 && !term.chars().any(|c| c.is_ascii_digit()) {
                continue;
            }
            let entity = has_upper || has_digit || identifier || quoted.contains(&term);
            if !entity && STOPWORDS.contains(&term.as_str()) {
                continue;
            }
            if let Some(existing) = terms.iter_mut().find(|t| t.term == term) {
                if entity && !existing.entity {
                    existing.entity = true;
                    existing.weight = 2.0;
                }
                continue;
            }
            terms.push(QTerm {
                weight: if entity { 2.0 } else { 1.0 },
                term,
                entity,
            });
            if terms.len() >= 32 {
                return terms;
            }
        }
    }
    terms
}

/// `mode:"auto"` routing: entity/identifier/caps/quoted or short queries
/// go lexical (exact terms are the signal; hybrid promoted
/// semantically-near chunks over exact-term chunks on F6/F7/P1-type
/// queries), longer paraphrase/concept queries go hybrid. The exact-term
/// boost applies on both routes.
fn auto_mode(q: &str, terms: &[QTerm]) -> &'static str {
    if q.contains('"') || terms.iter().any(|t| t.entity) || terms.len() <= 3 {
        "lexical"
    } else {
        "hybrid"
    }
}

fn text_tokens(text: &str) -> HashSet<String> {
    text.split(|c: char| !c.is_alphanumeric() && c != '_')
        .filter(|t| !t.is_empty())
        .map(|t| t.to_lowercase())
        .collect()
}

/// Weighted fraction of distinct query terms present in chunk text or
/// path, plus the entity-only fraction. Presence is token equality, a
/// >=4-char prefix relation either way (burn/burning), or substring for
/// identifier terms. A contiguous phrase match of the term sequence adds
/// a capped bonus. Entity fraction is 1.0 when the query has no entity
/// terms (no penalty applies).
fn term_frac(terms: &[QTerm], text: &str, path: &str) -> (f64, f64) {
    if terms.is_empty() {
        return (0.0, 1.0);
    }
    let mut tokens = text_tokens(text);
    tokens.extend(text_tokens(path));
    let lower_text = text.to_lowercase();
    let lower_path = path.to_lowercase();
    let mut present_weight = 0.0;
    let mut total_weight = 0.0;
    let mut entity_present = 0.0;
    let mut entity_total = 0.0;
    for qterm in terms {
        total_weight += qterm.weight;
        if qterm.entity {
            entity_total += qterm.weight;
        }
        let term = &qterm.term;
        let present = tokens.contains(term)
            || (term.len() >= 4
                && tokens
                    .iter()
                    .any(|t| t.len() >= 4 && (t.starts_with(term.as_str()) || term.starts_with(t.as_str()))))
            || (!term.chars().all(|c| c.is_alphanumeric() || c == '_')
                && (lower_text.contains(term.as_str()) || lower_path.contains(term.as_str())));
        if present {
            present_weight += qterm.weight;
            if qterm.entity {
                entity_present += qterm.weight;
            }
        }
    }
    let mut frac = present_weight / total_weight;
    if terms.len() >= 2 {
        let phrase = terms
            .iter()
            .map(|t| t.term.as_str())
            .collect::<Vec<_>>()
            .join(" ");
        let normalized: String = lower_text
            .split(|c: char| !c.is_alphanumeric() && c != '_')
            .filter(|t| !t.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        if normalized.contains(&phrase) || lower_path.replace(['/', '-', '_'], " ").contains(&phrase) {
            frac = (frac + 0.2).min(1.0);
        }
    }
    let entity_frac = if entity_total > 0.0 {
        entity_present / entity_total
    } else {
        1.0
    };
    (frac, entity_frac)
}

/// Near-duplicate key: FNV-1a over the first 2048 chars of normalized text
/// (lowercase, digit runs collapsed to `#`, punctuation dropped), so
/// snapshot copies that differ only in timestamps/ids/numbers suppress
/// beyond exact content_id dedupe. Short chunks return None (a shared
/// boilerplate stub is not evidence of duplication).
fn near_dupe_key(text: &str) -> Option<u64> {
    let mut normalized = String::new();
    let mut last_space = true;
    let mut in_digits = false;
    for c in text.chars() {
        if normalized.len() >= 2048 {
            break;
        }
        if c.is_ascii_digit() {
            if !in_digits {
                normalized.push('#');
                in_digits = true;
                last_space = false;
            }
        } else if c.is_alphanumeric() {
            in_digits = false;
            normalized.extend(c.to_lowercase());
            last_space = false;
        } else {
            in_digits = false;
            if !last_space {
                normalized.push(' ');
                last_space = true;
            }
        }
    }
    let normalized = normalized.trim();
    if normalized.chars().count() < 256 {
        return None;
    }
    let mut hash: u64 = 0xcbf29ce484222325;
    for byte in normalized.bytes() {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    Some(hash)
}

/// Extract a minimal window around query-term occurrences. Picks the
/// occurrence whose budget window covers the most weighted distinct
/// terms, then trims to sentence-ish boundaries. Returns the evidence
/// text plus its char offsets within the chunk. With no occurrence
/// (semantic-only hit) the chunk head is returned. `collapse` squeezes
/// whitespace for search evidence; fetch windows keep raw text.
fn evidence_window(
    text: &str,
    terms: &[QTerm],
    budget: usize,
    collapse: bool,
) -> Option<(String, usize, usize)> {
    let chars: Vec<char> = text.chars().collect();
    let len = chars.len();
    if len == 0 || budget == 0 {
        return None;
    }
    let budget = budget.min(len.max(1));
    // ASCII-lowered copy preserves byte offsets into the original.
    let lowered: String = text.chars().map(|c| c.to_ascii_lowercase()).collect();
    let byte_to_char = |byte: usize| text[..byte.min(text.len())].chars().count();
    // (char_start, char_end, weight, term_index)
    let mut occurrences: Vec<(usize, usize, f64, usize)> = Vec::new();
    for (index, qterm) in terms.iter().enumerate() {
        let mut needles = vec![qterm.term.clone()];
        if qterm.term.chars().count() >= 6 {
            needles.push(
                qterm
                    .term
                    .chars()
                    .take(qterm.term.chars().count() - 2)
                    .collect(),
            );
        }
        for needle in needles {
            let mut found = 0;
            let mut from = 0;
            while found < 32 {
                let Some(pos) = lowered[from..].find(&needle) else { break };
                let byte_start = from + pos;
                occurrences.push((
                    byte_to_char(byte_start),
                    byte_to_char(byte_start + needle.len()),
                    qterm.weight,
                    index,
                ));
                found += 1;
                from = byte_start + needle.len().max(1);
            }
            if found > 0 {
                break;
            }
        }
    }
    let (mut start, mut end) = if occurrences.is_empty() {
        (0, budget)
    } else {
        let mut best: Option<(f64, usize, usize)> = None;
        for &(occ_start, _occ_end, _weight, _index) in &occurrences {
            let win_start = occ_start.saturating_sub(budget / 3);
            let win_end = (win_start + budget).min(len);
            let win_start = win_end.saturating_sub(budget);
            let mut seen: HashSet<usize> = HashSet::new();
            let mut score = 0.0;
            for &(s, _e, w, i) in &occurrences {
                if s >= win_start && s < win_end && seen.insert(i) {
                    score += w;
                }
            }
            // Tie-break: earlier window wins (document order).
            if best.map(|(b, _, _)| score > b).unwrap_or(true) {
                best = Some((score, win_start, win_end));
            }
        }
        let (_, s, e) = best.unwrap();
        (s, e)
    };
    // Sentence-ish start: prefer beginning right after a sentence/line
    // boundary shortly before the window start, without losing the term.
    if start > 0 {
        let floor = start.saturating_sub(80);
        let mut boundary = None;
        for i in floor..start {
            if matches!(chars[i], '.' | '!' | '?' | '\n') {
                boundary = Some(i + 1);
            }
        }
        if let Some(b) = boundary {
            if end - b <= budget + 80 {
                start = b;
                end = (start + budget).min(len);
            }
        }
        // Never start mid-word.
        while start < end && !chars[start].is_whitespace() && start > 0 && !chars[start - 1].is_whitespace() {
            start += 1;
        }
    }
    // Sentence-ish end: cut at the last sentence end in the back half of
    // the window when one exists, else at a word boundary.
    if end < len {
        let mut sentence_end = None;
        for i in (start + (end - start) / 2)..end {
            if matches!(chars[i], '.' | '!' | '?') {
                sentence_end = Some(i + 1);
            }
        }
        if let Some(se) = sentence_end {
            end = se;
        } else {
            while end > start && !chars[end - 1].is_whitespace() {
                end -= 1;
            }
            if end == start {
                end = (start + budget).min(len);
            }
        }
    }
    while start < end && chars[start].is_whitespace() {
        start += 1;
    }
    while end > start && chars[end - 1].is_whitespace() {
        end -= 1;
    }
    if start >= end {
        return None;
    }
    let raw: String = chars[start..end].iter().collect();
    let body = if collapse {
        raw.split_whitespace().collect::<Vec<_>>().join(" ")
    } else {
        raw
    };
    let body = if collapse {
        let prefix = if start > 0 { "…" } else { "" };
        let suffix = if end < len { "…" } else { "" };
        format!("{prefix}{body}{suffix}")
    } else {
        body
    };
    Some((body, start, end))
}

/// Fetch chunk text for a bounded candidate pool in one query.
fn load_hit_texts(conn: &Connection, hits: &mut [Hit]) {
    let ids: Vec<&str> = hits
        .iter()
        .filter(|h| h.text.is_none())
        .map(|h| h.chunk_id.as_str())
        .collect();
    if ids.is_empty() {
        return;
    }
    let placeholders = ids.iter().map(|_| "?").collect::<Vec<_>>().join(",");
    let sql = format!("SELECT chunk_id, text FROM chunks WHERE chunk_id IN ({placeholders})");
    let mut texts: HashMap<String, String> = HashMap::new();
    if let Ok(mut stmt) = conn.prepare(&sql) {
        let params: Vec<&dyn rusqlite::ToSql> =
            ids.iter().map(|id| id as &dyn rusqlite::ToSql).collect();
        if let Ok(rows) = stmt.query_map(params.as_slice(), |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        }) {
            for (chunk_id, text) in rows.flatten() {
                texts.entry(chunk_id).or_insert(text);
            }
        }
    }
    for hit in hits.iter_mut() {
        if hit.text.is_none() {
            hit.text = texts.remove(&hit.chunk_id);
        }
    }
}

fn ambiguous_handle(id: &str, matches: usize) -> IndexError {
    IndexError::new(
        -32602,
        "ambiguous_handle",
        format!("handle {id} matches {matches} chunks; pass more prefix characters or the full chunk_id"),
        json!({"id": id, "matches": matches, "ambiguous": true}),
    )
}

/// Resolve an id to a chunk_id: exact chunk_id, short handle
/// (`<content-prefix>:<ordinal>`), or a unique chunk_id prefix. Returns
/// None when nothing matches; ambiguity is a typed error.
fn resolve_chunk_id(conn: &Connection, id: &str) -> R<Option<String>> {
    let exact: Option<String> = conn
        .query_row(
            "SELECT chunk_id FROM chunks WHERE chunk_id = ?1 LIMIT 1",
            rusqlite::params![id],
            |row| row.get(0),
        )
        .ok();
    if exact.is_some() {
        return Ok(exact);
    }
    // Short handle: hex-ish prefix + ':' + ordinal.
    if let Some((prefix, ordinal)) = id.rsplit_once(':') {
        let prefix_ok = (6..=24).contains(&prefix.len())
            && prefix.chars().all(|c| c.is_ascii_alphanumeric());
        if prefix_ok {
            if let Ok(ordinal) = ordinal.parse::<i64>() {
                let mut stmt = conn
                    .prepare(
                        "SELECT DISTINCT chunk_id FROM chunks WHERE ordinal = ?1 \
                         AND (substr(content_id, 1, ?2) = ?3 \
                              OR substr(content_id, instr(content_id, ':') + 1, ?2) = ?3) \
                         LIMIT 52",
                    )
                    .map_err(|e| IndexError::io(format!("prepare handle resolve: {e}"), json!({})))?;
                let rows = stmt
                    .query_map(
                        rusqlite::params![ordinal, prefix.len() as i64, prefix],
                        |row| row.get::<_, String>(0),
                    )
                    .map_err(|e| IndexError::io(format!("handle resolve: {e}"), json!({})))?;
                let matches: Vec<String> = rows.flatten().collect();
                return match matches.len() {
                    0 => Ok(None),
                    1 => Ok(Some(matches[0].clone())),
                    n => Err(ambiguous_handle(id, n)),
                };
            }
        }
    }
    // Unique chunk_id prefix (instr, not LIKE: no wildcard surprises).
    if id.len() >= 6
        && id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, ':' | '-' | '_'))
    {
        let mut stmt = conn
            .prepare(
                "SELECT DISTINCT chunk_id FROM chunks WHERE instr(chunk_id, ?1) = 1 LIMIT 52",
            )
            .map_err(|e| IndexError::io(format!("prepare prefix resolve: {e}"), json!({})))?;
        let rows = stmt
            .query_map(rusqlite::params![id], |row| row.get::<_, String>(0))
            .map_err(|e| IndexError::io(format!("prefix resolve: {e}"), json!({})))?;
        let matches: Vec<String> = rows.flatten().collect();
        return match matches.len() {
            0 => Ok(None),
            1 => Ok(Some(matches[0].clone())),
            n => Err(ambiguous_handle(id, n)),
        };
    }
    Ok(None)
}

/// Attach `mcp_content` carrying the compact JSON text once. The gateway's
/// `tool_value_response` seam then emits that text as the MCP content and
/// the same value (minus `mcp_content`) as structuredContent, instead of
/// pretty-printing a second copy. Other tools never set this key and are
/// unaffected.
fn with_mcp_content(mut value: Value) -> Value {
    if value.is_object() {
        let text = value.to_string();
        value["mcp_content"] = json!([{"type": "text", "text": text}]);
    }
    value
}

/// Compact hit: {p,h,s,o,sc,e?,es?} plus any extras named in `fields`
/// (cid, chunk_id, tags, title, kind, media_type, updated_at_ms,
/// components, cosine, bm25, term_frac, snippet, desktop, vfs_ref).
fn compact_hit_value(
    hit: &Hit,
    desktop: &str,
    fields: &[String],
    evidence: Option<&(String, usize, usize)>,
) -> Value {
    let mut value = json!({
        "p": hit.path,
        "h": handle_of(&hit.content_id, hit.ordinal),
        "s": [hit.start, hit.end],
        "o": hit.ordinal,
        "sc": round4(hit.score),
    });
    if hit.offsets_estimated {
        value["est"] = json!(true);
    }
    if let Some((text, start, end)) = evidence {
        value["e"] = json!(text);
        value["es"] = json!([start, end]);
    }
    for field in fields {
        match field.as_str() {
            "cid" | "content_id" => value["cid"] = json!(hit.content_id),
            "chunk_id" | "id" => value["chunk_id"] = json!(hit.chunk_id),
            "tags" => value["tags"] = json!(hit.tags),
            "title" => value["title"] = json!(hit.title),
            "kind" => value["kind"] = json!(hit.kind),
            "media_type" | "media" => value["media_type"] = json!(hit.media_type),
            "updated_at_ms" | "updated" => value["updated_at_ms"] = json!(hit.updated_at_ms),
            "components" | "score_components" => {
                value["components"] = json!({
                    "bm25": hit.bm25.map(round4),
                    "lexical_rank": hit.lexical_rank,
                    "cosine": hit.cosine.map(round4),
                    "semantic_rank": hit.semantic_rank,
                    "term_frac": round4(hit.term_frac),
                })
            }
            "cosine" => value["cosine"] = json!(hit.cosine.map(round4)),
            "bm25" => value["bm25"] = json!(hit.bm25.map(round4)),
            "term_frac" => value["term_frac"] = json!(round4(hit.term_frac)),
            "snippet" => {
                if let Some(snippet) = &hit.snippet {
                    value["snippet"] = json!(snippet);
                }
            }
            "desktop" => value["desktop"] = json!(desktop),
            "vfs_ref" => value["vfs_ref"] = json!(format!("vfs://{desktop}/{}", hit.path)),
            _ => {}
        }
    }
    value
}


fn hit_value(
    hit: &Hit,
    desktop: &str,
    fields: &[String],
    evidence: Option<&(String, usize, usize)>,
) -> Value {
    let age_days = ((now_ms() - hit.updated_at_ms).max(0) as f64) / 86_400_000.0;
    let freshness = (-age_days / 180.0).exp();
    let mut value = json!({
        "id": hit.chunk_id,
        "chunk_id": hit.chunk_id,
        "desktop": desktop,
        "path": hit.path,
        "vfs_ref": format!("vfs://{desktop}/{}", hit.path),
        "content_id": hit.content_id,
        "title": hit.title,
        "span": {"path": hit.path, "content_id": hit.content_id,
                 "start": hit.start, "end": hit.end, "ordinal": hit.ordinal,
                 "offsets_estimated": hit.offsets_estimated},
        "tags": hit.tags,
        "kind": hit.kind,
        "media_type": hit.media_type,
        "updated_at_ms": hit.updated_at_ms,
        "score": hit.score,
        "score_components": {
            "bm25": hit.bm25,
            "lexical_rank": hit.lexical_rank,
            "cosine": hit.cosine,
            "semantic_rank": hit.semantic_rank,
            "freshness": freshness,
        },
    });
    if let Some(snippet) = &hit.snippet {
        value["snippet"] = json!(snippet);
    }
    // Only present when evidence was explicitly requested in full format;
    // the legacy shape is otherwise verbatim.
    if let Some((text, start, end)) = evidence {
        value["evidence"] = json!(text);
        value["evidence_span"] = json!([start, end]);
    }
    if fields.iter().any(|f| f == "term_frac") {
        value["term_frac"] = json!(round4(hit.term_frac));
    }
    if !fields.is_empty() {
        if let Value::Object(map) = value {
            let keep: HashSet<&str> = fields.iter().map(String::as_str).collect();
            value = Value::Object(
                map.into_iter()
                    .filter(|(k, _)| keep.contains(k.as_str()) || k == "id")
                    .collect(),
            );
        }
    }
    value
}

fn index_search(args: &Value, desktop: &Desktop) -> R<Value> {
    let q = arg_str(args, "q")
        .or_else(|| arg_str(args, "query"))
        .ok_or_else(|| IndexError::invalid("q is required", json!({})))?;
    if q.chars().count() > 512 {
        return Err(IndexError::invalid("q is bounded to 512 characters", json!({})));
    }
    let compact = compact_format(args)?;
    // Default mode: compact routes via auto (entity->lexical+boost,
    // paraphrase->hybrid); full keeps the legacy hybrid default verbatim.
    let mode_requested = arg_str(args, "mode").unwrap_or(if compact { "auto" } else { "hybrid" });
    if !matches!(mode_requested, "auto" | "hybrid" | "lexical" | "knn") {
        return Err(IndexError::invalid(
            "mode must be auto, hybrid, lexical, or knn",
            json!({"mode": mode_requested}),
        ));
    }
    let terms = parse_query_terms(q);
    let mode = if mode_requested == "auto" {
        auto_mode(q, &terms)
    } else {
        mode_requested
    };
    // Defaults: compact limit 5 / max_tokens 600 / evidence 240 chars;
    // full keeps legacy limit 10 / max_tokens 2000 / no evidence.
    let limit = arg_i64(args, "limit", if compact { 5 } else { 10 }, 1, 50) as usize;
    let offset = arg_str(args, "cursor")
        .and_then(|c| c.parse::<usize>().ok())
        .unwrap_or(0);
    let snippet_chars = arg_i64(args, "snippet_chars", 0, 0, 1000);
    let evidence_chars =
        arg_i64(args, "evidence_chars", if compact { 240 } else { 0 }, 0, 2000) as usize;
    let max_tokens =
        arg_i64(args, "max_tokens", if compact { 600 } else { 2000 }, 128, 16000) as usize;
    let kinds = arg_str_list(args, "kinds", 8);
    let fields = arg_str_list(args, "fields", 24);
    let since_ms = args.get("since_ms").and_then(Value::as_i64);
    let mut query_vector: Vec<f64> = args
        .get("query_vector")
        .and_then(Value::as_array)
        .map(|items| items.iter().filter_map(Value::as_f64).collect())
        .unwrap_or_default();
    let mut semantic_source: Option<&str> = if query_vector.is_empty() {
        None
    } else {
        Some("query_vector")
    };
    let mut embedder_model_id: Option<String> = None;
    let mut embedder_dimension: Option<usize> = None;
    let mut semantic_reason: Option<String> = None;

    let (conn, _path) = open_index(desktop)?;
    let schema = schema(&conn);
    let pool = ((offset + limit) * 8).clamp(64, 4096);
    let vectors_total = count(&conn, "SELECT count(*) FROM vectors");
    let model = pick_model(&conn, arg_str(args, "model"))?;

    // No caller vector: embed the query locally with the gateway Model2Vec
    // embedder (same model/space as the indexer). Failure degrades hybrid
    // to lexical with a typed reason; knn stays unsupported, never faked.
    if query_vector.is_empty() && mode != "lexical" {
        match &model {
            Some(indexed_model) => match embed_query(q, indexed_model) {
                Ok((vector, model_id, dimension)) => {
                    query_vector = vector;
                    semantic_source = Some("gateway_model2vec");
                    embedder_model_id = Some(model_id);
                    embedder_dimension = Some(dimension);
                }
                Err(reason) => semantic_reason = Some(reason),
            },
            None => {
                semantic_reason = Some(
                    "vectors table is empty for this desktop; lexical ranking only".to_string(),
                )
            }
        }
    }

    let semantic_available = !query_vector.is_empty() && model.is_some();
    if mode == "knn" && !semantic_available {
        return Err(IndexError::unsupported(
            semantic_reason.clone().unwrap_or_else(|| {
                "mode knn needs populated vectors: this desktop index has none yet".to_string()
            }),
            json!({
                "desktop": desktop.id,
                "vectors": vectors_total,
                "model": model,
                "query_vector_dims": query_vector.len(),
                "gateway_embedder": embedder_status(),
            }),
        ));
    }

    let mut by_chunk: HashMap<String, Hit> = HashMap::new();
    if mode != "knn" {
        for hit in lexical_hits(&conn, &schema, q, &kinds, since_ms, snippet_chars, pool as i64)? {
            by_chunk.insert(hit.chunk_id.clone(), hit);
        }
    }
    if semantic_available && mode != "lexical" {
        let model = model.clone().unwrap_or_default();
        for hit in semantic_hits(
            &conn, &schema, &model, &query_vector, &kinds, since_ms, pool,
        )? {
            match by_chunk.get_mut(&hit.chunk_id) {
                Some(existing) => {
                    existing.cosine = hit.cosine;
                    existing.semantic_rank = hit.semantic_rank;
                }
                None => {
                    by_chunk.insert(hit.chunk_id.clone(), hit);
                }
            }
        }
    }

    // Reciprocal-rank fusion (k=60) over whichever rankings ran, scaled by
    // a mild freshness factor. Components stay visible per hit; no
    // authority/confidence is invented.
    let mut hits: Vec<Hit> = by_chunk.into_values().collect();
    for hit in &mut hits {
        let mut rrf = 0.0;
        if let Some(rank) = hit.lexical_rank {
            rrf += 1.0 / (60.0 + rank as f64);
        }
        if let Some(rank) = hit.semantic_rank {
            rrf += 1.0 / (60.0 + rank as f64);
        }
        let age_days = ((now_ms() - hit.updated_at_ms).max(0) as f64) / 86_400_000.0;
        hit.score = rrf * (0.85 + 0.15 * (-age_days / 180.0).exp());
    }
    let by_score = |a: &Hit, b: &Hit| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.chunk_id.cmp(&b.chunk_id))
    };
    hits.sort_by(by_score);

    // Exact-term boost + near-dupe keys need chunk text; fetch it for the
    // top candidate pool only (page hits beyond the pool fetch on demand
    // for evidence below). Boost: score *= 1 + 2.5 * weighted term
    // fraction, and a chunk containing none of the query's entity terms
    // is penalized 0.45x — measured live, 1.5x alone left a semantic
    // rank-0 robbery HTML chunk (term_frac 0.17, no Merrill) on top of
    // the F7 entity query. Pure knn is exempt: the caller asked for
    // cosine order explicitly.
    let enrich = hits.len().min(256);
    load_hit_texts(&conn, &mut hits[..enrich]);
    if mode != "knn" && !terms.is_empty() {
        for hit in hits[..enrich].iter_mut() {
            if let Some(text) = &hit.text {
                let (frac, entity_frac) = term_frac(&terms, text, &hit.path);
                hit.term_frac = frac;
                hit.score *= 1.0 + 2.5 * frac;
                if entity_frac == 0.0 {
                    hit.score *= 0.45;
                }
            }
        }
        hits.sort_by(by_score);
    }

    // Dedupe by content_id, then near-duplicates by normalized-text hash
    // prefix: best chunk wins, copies counted.
    let mut seen_content: HashSet<String> = HashSet::new();
    let mut seen_near_dupe: HashSet<u64> = HashSet::new();
    let mut deduped: Vec<Hit> = Vec::new();
    let mut duplicates = 0usize;
    for hit in hits {
        if !hit.content_id.is_empty() && !seen_content.insert(hit.content_id.clone()) {
            duplicates += 1;
            continue;
        }
        if let Some(key) = hit.text.as_deref().and_then(near_dupe_key) {
            if !seen_near_dupe.insert(key) {
                duplicates += 1;
                continue;
            }
        }
        deduped.push(hit);
    }
    let total = deduped.len();
    let mut page: Vec<Hit> = deduped.into_iter().skip(offset).take(limit).collect();
    let next_cursor = if offset + page.len() < total {
        Some((offset + page.len()).to_string())
    } else {
        None
    };
    if evidence_chars > 0 {
        load_hit_texts(&conn, &mut page);
    }
    // Evidence: top hit gets the full budget, the rest half, so the
    // answer usually arrives without a fetch.
    let evidence_for = |hit: &Hit, rank: usize| -> Option<(String, usize, usize)> {
        if evidence_chars == 0 {
            return None;
        }
        let budget = if rank == 0 {
            evidence_chars
        } else {
            (evidence_chars / 2).max(40)
        };
        hit.text
            .as_deref()
            .and_then(|text| evidence_window(text, &terms, budget, true))
    };

    let meta = meta_map(&conn);
    let generation = meta.get("generation").and_then(|v| v.parse::<i64>().ok());
    if compact {
        // Server-enforced token budget by ranked truncation over the
        // actual compact payload (~4 chars/token, envelope included).
        let mut values = Vec::new();
        let mut chars = 160usize; // envelope keys/desktop/mode/gen/total/tok
        let mut truncated = false;
        for (rank, hit) in page.iter().enumerate() {
            let evidence = evidence_for(hit, rank);
            let value = compact_hit_value(hit, &desktop.id, &fields, evidence.as_ref());
            let len = value.to_string().len() + 1;
            if !values.is_empty() && (chars + len) / 4 > max_tokens {
                truncated = true;
                break;
            }
            chars += len;
            values.push(value);
        }
        // Effective mode is reported, never the requested one dressed up:
        // hybrid/auto that degraded to lexical says lexical, sem:false.
        let effective_mode = if mode == "hybrid" && !semantic_available {
            "lexical"
        } else {
            mode
        };
        let mut envelope = json!({
            "desktop": desktop.id,
            "mode": effective_mode,
            "sem": semantic_available,
            "total": total,
            "trunc": truncated,
            "tok": 0,
            "hits": values,
        });
        if let Some(generation) = generation {
            envelope["gen"] = json!(generation);
        }
        if mode_requested == "auto" {
            envelope["req"] = json!("auto");
        }
        if let Some(next) = &next_cursor {
            envelope["next"] = json!(next);
        }
        if fields.iter().any(|f| f == "semantic") {
            envelope["semantic"] = json!({
                "available": semantic_available,
                "model": model,
                "vectors": vectors_total,
                "source": semantic_source,
                "reason": semantic_reason,
            });
        }
        if fields.iter().any(|f| f == "duplicates_suppressed") {
            envelope["duplicates_suppressed"] = json!(duplicates);
        }
        // tok counts the actual compact payload chars/4 (structured value;
        // the mcp_content text is the same bytes once more on the wire).
        let tok = envelope.to_string().len() / 4;
        envelope["tok"] = json!(tok);
        return Ok(envelope);
    }

    // Full format: legacy envelope verbatim (evidence/mode_effective only
    // appear when the caller explicitly asked for the new behavior).
    let mut values = Vec::new();
    let mut chars = 0usize;
    let mut truncated = false;
    for (rank, hit) in page.iter().enumerate() {
        let evidence = evidence_for(hit, rank);
        let value = hit_value(hit, &desktop.id, &fields, evidence.as_ref());
        let len = value.to_string().len();
        if !values.is_empty() && (chars + len) / 4 > max_tokens {
            truncated = true;
            break;
        }
        chars += len;
        values.push(value);
    }
    let mut envelope = json!({
        "provider": "soil:index",
        "desktop": desktop.id,
        "q": q,
        "mode": mode_requested,
        "semantic": {
            "available": semantic_available,
            "model": model,
            "vectors": vectors_total,
            "source": semantic_source,
            "embedder_model_id": embedder_model_id,
            "embedder_dimension": embedder_dimension,
            "reason": if semantic_available {
                Value::Null
            } else if mode == "lexical" && mode_requested == "auto" {
                json!("mode auto routed to lexical (entity/identifier/short query); semantic ranking not requested")
            } else if mode == "lexical" {
                json!("mode lexical: semantic ranking not requested")
            } else {
                json!(semantic_reason.unwrap_or_else(|| "semantic ranking unavailable; lexical ranking only".to_string()))
            },
        },
        "hits": values,
        "total": total,
        "duplicates_suppressed": duplicates,
        "next_cursor": next_cursor,
        "truncated_by_max_tokens": truncated,
        "token_estimate": chars / 4,
        "receipt": {
            "desktop": desktop.id,
            "root": desktop.root.display().to_string(),
            "generation": generation,
            "rebuilt_at_ms": meta.get("rebuilt_at_ms").and_then(|v| v.parse::<i64>().ok()),
        },
    });
    if mode_requested == "auto" {
        envelope["mode_effective"] = json!(mode);
    }
    Ok(envelope)
}

// ---------------------------------------------------------------------------
// index_fetch: the only full-text path, hard-capped.

fn index_fetch(args: &Value, desktop: &Desktop) -> R<Value> {
    let compact = compact_format(args)?;
    let ids = arg_str_list(args, "ids", 50);
    let spans = args
        .get("spans")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if ids.is_empty() && spans.is_empty() {
        return Err(IndexError::invalid(
            "ids or spans is required",
            json!({"desktop": desktop.id}),
        ));
    }
    // Defaults: compact max_chars 600 (window-sized), full keeps the
    // legacy 32768. Explicit values honored up to the 65536 hard cap;
    // max_chars is a total budget across items, as legacy.
    let max_chars = if compact {
        arg_i64(args, "max_chars", 600, 64, 65536)
    } else {
        arg_i64(args, "max_chars", 32768, 256, 65536)
    } as usize;
    let fields = arg_str_list(args, "fields", 24);
    // `around:"terms"` extracts the window around those terms instead of
    // the chunk head, in both formats.
    let around_terms = arg_str(args, "around")
        .map(parse_query_terms)
        .unwrap_or_default();
    let (conn, _path) = open_index(desktop)?;
    let schema = schema(&conn);

    // ids may be full chunk_ids, short handles, or unique prefixes.
    // Ambiguity is a typed error for the whole call, never a guess.
    let mut missing: Vec<String> = Vec::new();
    let mut wanted: Vec<(String, Option<(i64, i64)>)> = Vec::new();
    for id in &ids {
        match resolve_chunk_id(&conn, id)? {
            Some(chunk_id) => wanted.push((chunk_id, None)),
            None => missing.push(id.clone()),
        }
    }
    for span in spans.iter().take(50) {
        let Some(path) = span.get("path").and_then(Value::as_str) else { continue };
        let start = span.get("start").and_then(Value::as_i64).unwrap_or(0);
        let end = span.get("end").and_then(Value::as_i64).unwrap_or(i64::MAX);
        // Resolve a span to its overlapping chunks in ordinal order.
        let mut stmt = conn
            .prepare(&format!(
                "SELECT chunk_id, {start_expr}, {end_expr} FROM chunks \
                 WHERE path = ?1 ORDER BY ordinal",
                start_expr = schema.chunk_start.replace("c.", ""),
                end_expr = schema.chunk_end.replace("c.", ""),
            ))
            .map_err(|e| IndexError::io(format!("prepare span fetch: {e}"), json!({})))?;
        let rows = stmt
            .query_map(rusqlite::params![path], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .map_err(|e| IndexError::io(format!("span fetch: {e}"), json!({})))?;
        for row in rows.flatten() {
            let (chunk_id, chunk_start, chunk_end) = row;
            if chunk_end > start && chunk_start < end {
                wanted.push((chunk_id, Some((start, end))));
            }
        }
    }

    let mut items = Vec::new();
    let mut used = 0usize;
    let mut truncated = false;
    for (chunk_id, span) in wanted.iter().take(100) {
        if used >= max_chars {
            truncated = true;
            break;
        }
        let row = conn.query_row(
            &format!(
                "SELECT c.path, c.content_id, c.ordinal, {start}, {end}, c.text, \
                 e.kind, e.media_type, e.updated_at_ms, {tags} \
                 FROM chunks c JOIN entries e ON e.path = c.path \
                 WHERE c.chunk_id = ?1",
                start = schema.chunk_start,
                end = schema.chunk_end,
                tags = schema.tags,
            ),
            rusqlite::params![chunk_id],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, Option<String>>(6)?.unwrap_or_default(),
                    row.get::<_, Option<String>>(7)?.unwrap_or_default(),
                    row.get::<_, Option<i64>>(8)?.unwrap_or(0),
                    parse_tags(row.get::<_, Option<String>>(9)?),
                ))
            },
        );
        let (path, content_id, ordinal, start, end, text, kind, media_type, updated, tags) =
            match row {
                Ok(values) => values,
                Err(rusqlite::Error::QueryReturnedNoRows) => {
                    missing.push(chunk_id.clone());
                    continue;
                }
                Err(e) => {
                    return Err(IndexError::io(
                        format!("fetch {chunk_id}: {e}"),
                        json!({"desktop": desktop.id}),
                    ))
                }
            };
        // Slice to the requested span when offsets are real; with estimated
        // offsets the whole chunk is returned and labelled, never silently
        // mis-sliced.
        let mut body = text;
        let mut sliced = false;
        let mut body_offset_chars = 0usize;
        if let Some((span_start, span_end)) = span {
            if !schema.estimated {
                let from = (*span_start - start).clamp(0, body.len() as i64) as usize;
                let to = (*span_end - start).clamp(from as i64, body.len() as i64) as usize;
                if let Some(slice) = body.get(from..to) {
                    body_offset_chars = body[..from].chars().count();
                    body = slice.to_string();
                    sliced = true;
                }
            }
        }
        let room = max_chars - used;
        let body_chars = body.chars().count();
        let (returned, win_start, win_end) = if !around_terms.is_empty() {
            match evidence_window(&body, &around_terms, room, false) {
                Some((window, ws, we)) => (window, ws, we),
                None => (String::new(), 0, 0),
            }
        } else if body_chars > room {
            (body.chars().take(room).collect(), 0, room)
        } else {
            (body.clone(), 0, body_chars)
        };
        let item_truncated = win_end - win_start < body_chars;
        if item_truncated {
            truncated = true;
        }
        used += returned.chars().count();
        if compact {
            // s is the span of the returned text (char offsets from the
            // chunk span start); an untouched whole chunk keeps its exact
            // legacy span end.
            let span_value = if !item_truncated && !sliced && around_terms.is_empty() {
                json!([start, end])
            } else {
                json!([
                    start + (body_offset_chars + win_start) as i64,
                    start + (body_offset_chars + win_end) as i64
                ])
            };
            let mut item = json!({
                "h": handle_of(&content_id, ordinal),
                "p": path,
                "s": span_value,
                "t": returned,
                "trunc": item_truncated,
            });
            if schema.estimated {
                item["est"] = json!(true);
            }
            for field in &fields {
                match field.as_str() {
                    "cid" | "content_id" => item["cid"] = json!(content_id),
                    "chunk_id" | "id" => item["chunk_id"] = json!(chunk_id),
                    "tags" => item["tags"] = json!(tags),
                    "title" => item["title"] = json!(title_of(&path)),
                    "kind" => item["kind"] = json!(kind),
                    "media_type" | "media" => item["media_type"] = json!(media_type),
                    "updated_at_ms" | "updated" => item["updated_at_ms"] = json!(updated),
                    "ordinal" | "o" => item["o"] = json!(ordinal),
                    "desktop" => item["desktop"] = json!(desktop.id),
                    "vfs_ref" => {
                        item["vfs_ref"] = json!(format!("vfs://{}/{}", desktop.id, path))
                    }
                    _ => {}
                }
            }
            items.push(item);
        } else {
            let mut item = json!({
                "id": chunk_id,
                "chunk_id": chunk_id,
                "desktop": desktop.id,
                "path": path,
                "vfs_ref": format!("vfs://{}/{}", desktop.id, path),
                "content_id": content_id,
                "title": title_of(&path),
                "span": {"path": path, "content_id": content_id, "start": start,
                         "end": end, "ordinal": ordinal,
                         "offsets_estimated": schema.estimated, "sliced": sliced},
                "tags": tags,
                "kind": kind,
                "media_type": media_type,
                "updated_at_ms": updated,
                "text": returned,
            });
            if !around_terms.is_empty() {
                item["window"] = json!([
                    start + (body_offset_chars + win_start) as i64,
                    start + (body_offset_chars + win_end) as i64
                ]);
            }
            if !fields.is_empty() {
                if let Value::Object(map) = item {
                    let keep: HashSet<&str> = fields.iter().map(String::as_str).collect();
                    item = Value::Object(
                        map.into_iter()
                            .filter(|(k, _)| keep.contains(k.as_str()) || k == "id")
                            .collect(),
                    );
                }
            }
            items.push(item);
        }
    }
    if compact {
        let mut envelope = json!({
            "desktop": desktop.id,
            "items": items,
            "trunc": truncated,
            "tok": 0,
        });
        if !missing.is_empty() {
            envelope["missing"] = json!(missing);
        }
        let tok = envelope.to_string().len() / 4;
        envelope["tok"] = json!(tok);
        return Ok(envelope);
    }
    Ok(json!({
        "provider": "soil:index",
        "desktop": desktop.id,
        "items": items,
        "missing": missing,
        "chars": used,
        "max_chars": max_chars,
        "truncated": truncated,
        "token_estimate": used / 4,
    }))
}

// ---------------------------------------------------------------------------
// index_chain: sibling chunks / content copies / supersession head.

fn index_chain(args: &Value, desktop: &Desktop) -> R<Value> {
    let id = arg_str(args, "id")
        .ok_or_else(|| IndexError::invalid("id is required", json!({})))?;
    let kind = arg_str(args, "kind").unwrap_or("chunk");
    let direction = arg_str(args, "direction").unwrap_or("history");
    let depth = arg_i64(args, "depth", 50, 1, 200);
    let (conn, _path) = open_index(desktop)?;
    let schema = schema(&conn);

    // Resolve id as chunk_id/handle/prefix, then path, then content_id.
    let id_owned;
    let id = match resolve_chunk_id(&conn, id)? {
        Some(chunk_id) => {
            id_owned = chunk_id;
            id_owned.as_str()
        }
        None => id,
    };
    let resolved = conn
        .query_row(
            "SELECT path, content_id FROM chunks WHERE chunk_id = ?1",
            rusqlite::params![id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .or_else(|_| {
            conn.query_row(
                "SELECT path, content_id FROM entries WHERE path = ?1 OR content_id = ?1 LIMIT 1",
                rusqlite::params![id],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
            )
        })
        .map_err(|_| {
            IndexError::new(
                -32004,
                "not_found",
                format!("no indexed chunk, path, or content_id {id} on desktop {}", desktop.id),
                json!({"desktop": desktop.id, "id": id}),
            )
        })?;
    let (path, content_id) = resolved;

    let mut nodes = Vec::new();
    let mut note = Value::Null;
    match kind {
        "chunk" => {
            let mut stmt = conn
                .prepare(&format!(
                    "SELECT chunk_id, ordinal, {start}, {end} FROM chunks \
                     WHERE path = ?1 ORDER BY ordinal LIMIT ?2",
                    start = schema.chunk_start.replace("c.", ""),
                    end = schema.chunk_end.replace("c.", ""),
                ))
                .map_err(|e| IndexError::io(format!("prepare chain: {e}"), json!({})))?;
            let rows = stmt
                .query_map(rusqlite::params![path, depth], |row| {
                    Ok(json!({
                        "chunk_id": row.get::<_, String>(0)?,
                        "ordinal": row.get::<_, i64>(1)?,
                        "start": row.get::<_, i64>(2)?,
                        "end": row.get::<_, i64>(3)?,
                        "offsets_estimated": schema.estimated,
                    }))
                })
                .map_err(|e| IndexError::io(format!("chain: {e}"), json!({})))?;
            nodes = rows.flatten().collect();
            if direction == "head" {
                nodes.reverse();
            }
        }
        "copies" => {
            let mut stmt = conn
                .prepare(
                    "SELECT path, version, updated_at_ms FROM entries \
                     WHERE content_id = ?1 ORDER BY path LIMIT ?2",
                )
                .map_err(|e| IndexError::io(format!("prepare chain: {e}"), json!({})))?;
            let rows = stmt
                .query_map(rusqlite::params![content_id, depth], |row| {
                    Ok(json!({
                        "path": row.get::<_, String>(0)?,
                        "vfs_ref": format!("vfs://{}/{}", desktop.id, row.get::<_, String>(0)?),
                        "version": row.get::<_, i64>(1)?,
                        "updated_at_ms": row.get::<_, i64>(2)?,
                    }))
                })
                .map_err(|e| IndexError::io(format!("chain: {e}"), json!({})))?;
            nodes = rows.flatten().collect();
        }
        "supersession" => {
            let head = conn.query_row(
                "SELECT version, updated_at_ms, size FROM entries WHERE path = ?1",
                rusqlite::params![path],
                |row| {
                    Ok(json!({
                        "path": path,
                        "content_id": content_id,
                        "version": row.get::<_, i64>(0)?,
                        "updated_at_ms": row.get::<_, i64>(1)?,
                        "size": row.get::<_, i64>(2)?,
                        "head": true,
                    }))
                },
            );
            if let Ok(head) = head {
                nodes.push(head);
            }
            note = json!(
                "the index DB holds one version per path; supersession history \
                 lives in the VFS (vfs_history {desktop, path}), not in soil:index"
            );
        }
        other => {
            return Err(IndexError::invalid(
                "kind must be chunk, copies, or supersession",
                json!({"kind": other}),
            ))
        }
    }
    Ok(json!({
        "provider": "soil:index",
        "desktop": desktop.id,
        "id": id,
        "kind": kind,
        "direction": direction,
        "path": path,
        "content_id": content_id,
        "nodes": nodes,
        "note": note,
    }))
}

// ---------------------------------------------------------------------------
// index_cluster: deterministic Lloyd k-means + near-duplicate groups over
// the same vectors KNN uses. Organization layer only, never truth.

struct XorShift(u64);
impl XorShift {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
}

fn normalize(vector: &mut [f64]) {
    let norm = vector.iter().map(|x| x * x).sum::<f64>().sqrt();
    if norm > 0.0 {
        for x in vector.iter_mut() {
            *x /= norm;
        }
    }
}

fn dot(a: &[f64], b: &[f64]) -> f64 {
    a.iter().zip(b.iter()).map(|(x, y)| x * y).sum()
}

fn index_cluster(args: &Value, desktop: &Desktop) -> R<Value> {
    let k = arg_i64(args, "k", 16, 2, 128) as usize;
    let max_vectors = arg_i64(args, "max_vectors", 20000, 100, 20000) as usize;
    let dedupe_threshold = args
        .get("dedupe_threshold")
        .and_then(Value::as_f64)
        .unwrap_or(0.98)
        .clamp(0.5, 1.0);
    let terms_per_cluster = arg_i64(args, "terms_per_cluster", 8, 0, 20) as usize;
    let (conn, _path) = open_index(desktop)?;
    let vectors_total = count(&conn, "SELECT count(*) FROM vectors");
    let model = pick_model(&conn, arg_str(args, "model"))?;
    let Some(model) = model else {
        return Err(IndexError::unsupported(
            "index_cluster needs populated vectors: this desktop index has none yet; \
             no TF-IDF substitute is minted",
            json!({"desktop": desktop.id, "vectors": vectors_total}),
        ));
    };

    let mut stmt = conn
        .prepare(
            "SELECT v.chunk_id, c.path, c.content_id, v.dimension, v.vector, v.norm \
             FROM vectors v JOIN chunks c ON c.chunk_id = v.chunk_id \
             WHERE v.model = ?1 ORDER BY v.chunk_id LIMIT ?2",
        )
        .map_err(|e| IndexError::io(format!("prepare cluster: {e}"), json!({})))?;
    let rows = stmt
        .query_map(rusqlite::params![model, max_vectors as i64], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, i64>(3)?,
                row.get::<_, Vec<u8>>(4)?,
                row.get::<_, f64>(5)?,
            ))
        })
        .map_err(|e| IndexError::io(format!("cluster vectors: {e}"), json!({})))?;
    let mut ids: Vec<(String, String, String)> = Vec::new();
    let mut points: Vec<Vec<f64>> = Vec::new();
    for row in rows {
        let (chunk_id, path, content_id, dimension, blob, _norm) =
            row.map_err(|e| IndexError::io(format!("cluster row: {e}"), json!({})))?;
        let Some(vector) = decode_vector(&blob, dimension) else { continue };
        let mut point: Vec<f64> = vector.iter().map(|x| *x as f64).collect();
        normalize(&mut point);
        ids.push((chunk_id, path, content_id));
        points.push(point);
    }
    let n = points.len();
    if n < k {
        return Err(IndexError::unsupported(
            format!("index_cluster needs at least k={k} vectors, found {n}"),
            json!({"desktop": desktop.id, "vectors": n, "model": model}),
        ));
    }
    let dim = points[0].len();

    // Deterministic k-means++ seeding (seed fixed by n/k/model length so a
    // given index generation clusters identically on every call).
    let mut rng = XorShift(0x9E3779B97F4A7C15 ^ (n as u64) << 7 ^ (k as u64) ^ model.len() as u64);
    let mut centroids: Vec<Vec<f64>> = vec![points[rng.below(n)].clone()];
    while centroids.len() < k {
        let mut weights: Vec<f64> = points
            .iter()
            .map(|p| {
                let best = centroids.iter().map(|c| dot(p, c)).fold(f64::MIN, f64::max);
                (1.0 - best).max(0.0).powi(2)
            })
            .collect();
        let total: f64 = weights.iter().sum();
        if total <= 0.0 {
            centroids.push(points[rng.below(n)].clone());
            continue;
        }
        let mut pick = (rng.next() % 1_000_000) as f64 / 1_000_000.0 * total;
        let mut chosen = n - 1;
        for (i, w) in weights.iter_mut().enumerate() {
            pick -= *w;
            if pick <= 0.0 {
                chosen = i;
                break;
            }
        }
        centroids.push(points[chosen].clone());
    }

    let mut assignments = vec![0usize; n];
    let mut iterations = 0usize;
    for iter in 0..50 {
        iterations = iter + 1;
        let mut changed = false;
        for (i, point) in points.iter().enumerate() {
            let mut best = 0usize;
            let mut best_dot = f64::MIN;
            for (c, centroid) in centroids.iter().enumerate() {
                let d = dot(point, centroid);
                if d > best_dot {
                    best_dot = d;
                    best = c;
                }
            }
            if assignments[i] != best {
                assignments[i] = best;
                changed = true;
            }
        }
        let mut sums = vec![vec![0.0f64; dim]; k];
        let mut sizes = vec![0usize; k];
        for (i, point) in points.iter().enumerate() {
            sizes[assignments[i]] += 1;
            for (j, x) in point.iter().enumerate() {
                sums[assignments[i]][j] += x;
            }
        }
        for c in 0..k {
            if sizes[c] == 0 {
                // Dead-cluster revival: farthest point from its centroid.
                let mut farthest = 0usize;
                let mut farthest_dot = f64::MAX;
                for (i, point) in points.iter().enumerate() {
                    let d = dot(point, &centroids[assignments[i]]);
                    if d < farthest_dot {
                        farthest_dot = d;
                        farthest = i;
                    }
                }
                centroids[c] = points[farthest].clone();
                changed = true;
            } else {
                let mut centroid: Vec<f64> =
                    sums[c].iter().map(|x| x / sizes[c] as f64).collect();
                normalize(&mut centroid);
                centroids[c] = centroid;
            }
        }
        if !changed {
            break;
        }
    }

    // Near-duplicate groups: union-find over a bounded scan (exact copies by
    // content_id are already deduped in search; this catches near copies).
    let scan = n.min(5000);
    let mut parent: Vec<usize> = (0..scan).collect();
    fn find(parent: &mut [usize], mut x: usize) -> usize {
        while parent[x] != x {
            parent[x] = parent[parent[x]];
            x = parent[x];
        }
        x
    }
    for i in 0..scan {
        for j in (i + 1)..scan {
            if dot(&points[i], &points[j]) >= dedupe_threshold {
                let (a, b) = (find(&mut parent, i), find(&mut parent, j));
                if a != b {
                    parent[a] = b;
                }
            }
        }
    }
    let mut groups: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
    for i in 0..scan {
        let root = find(&mut parent, i);
        groups.entry(root).or_default().push(i);
    }
    let dedupe_groups: Vec<Value> = groups
        .into_values()
        .filter(|members| members.len() > 1)
        .take(50)
        .map(|members| {
            json!({
                "size": members.len(),
                "chunk_ids": members.iter().take(20).map(|&i| ids[i].0.clone()).collect::<Vec<_>>(),
                "paths": members.iter().take(20).map(|&i| ids[i].1.clone()).collect::<Vec<_>>(),
            })
        })
        .collect();

    let mut clusters = Vec::new();
    for c in 0..k {
        let members: Vec<usize> = (0..n).filter(|&i| assignments[i] == c).collect();
        if members.is_empty() {
            continue;
        }
        let mut nearest = members.clone();
        nearest.sort_by(|&a, &b| {
            dot(&points[b], &centroids[c])
                .partial_cmp(&dot(&points[a], &centroids[c]))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        let mut terms: Vec<String> = Vec::new();
        if terms_per_cluster > 0 {
            let mut freq: HashMap<String, usize> = HashMap::new();
            for &i in members.iter().take(200) {
                if let Ok(text) = conn.query_row(
                    "SELECT text FROM chunks WHERE chunk_id = ?1",
                    rusqlite::params![ids[i].0],
                    |row| row.get::<_, String>(0),
                ) {
                    for token in text
                        .split(|ch: char| !ch.is_alphanumeric())
                        .filter(|t| t.len() >= 4)
                    {
                        *freq.entry(token.to_lowercase()).or_insert(0) += 1;
                    }
                }
            }
            let mut ranked: Vec<(String, usize)> = freq.into_iter().collect();
            ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            terms = ranked
                .into_iter()
                .take(terms_per_cluster)
                .map(|(term, _)| term)
                .collect();
        }
        clusters.push(json!({
            "cluster": c,
            "size": members.len(),
            "terms": terms,
            "nearest_paths": nearest.iter().take(5).map(|&i| ids[i].1.clone()).collect::<Vec<_>>(),
            "sample_chunk_ids": nearest.iter().take(10).map(|&i| ids[i].0.clone()).collect::<Vec<_>>(),
        }));
    }
    clusters.sort_by_key(|c| std::cmp::Reverse(c["size"].as_u64().unwrap_or(0)));

    Ok(json!({
        "provider": "soil:index",
        "desktop": desktop.id,
        "model": model,
        "k": k,
        "vectors_used": n,
        "vectors_total": vectors_total,
        "sampled": n < vectors_total as usize,
        "iterations": iterations,
        "clusters": clusters,
        "dedupe_threshold": dedupe_threshold,
        "dedupe_scanned": scan,
        "dedupe_groups": dedupe_groups,
        "note": "clusters are a derived organization layer over index vectors, never truth; assignments are recomputed per call and not persisted",
    }))
}

// ---------------------------------------------------------------------------

pub fn call(
    name: &str,
    args: &Value,
    principal: &str,
    principals_json: &str,
    selected_desktops: &[String],
) -> Result<Value, IndexError> {
    if name == "index_state" && arg_str(args, "desktop").is_none() {
        let registry = load_desktops();
        let (allowed, _default) =
            allowed_desktops(principals_json, principal, selected_desktops, &registry);
        if allowed.is_empty() {
            return Err(IndexError::forbidden(
                "principal has no authorized desktops",
                json!({"principal": principal}),
            ));
        }
        let states: Vec<Value> = registry
            .iter()
            .filter(|d| allowed.iter().any(|a| a == &d.id))
            .map(state_value)
            .collect();
        return Ok(with_mcp_content(
            json!({"provider": "soil:index", "desktops": states}),
        ));
    }
    let desktop = resolve_desktop(args, principal, principals_json, selected_desktops)?;
    // Every index result carries mcp_content (compact JSON text once);
    // see with_mcp_content. Errors keep the typed rpc_error shape.
    let result = match name {
        "index_search" => index_search(args, &desktop),
        "index_fetch" => index_fetch(args, &desktop),
        "index_chain" => index_chain(args, &desktop),
        "index_state" => Ok(state_value(&desktop)),
        "index_cluster" => index_cluster(args, &desktop),
        other => Err(IndexError::invalid(
            format!("unknown index tool {other}"),
            json!({}),
        )),
    };
    result.map(with_mcp_content)
}

#[cfg(test)]
mod embedder_tests {
    use super::*;

    #[test]
    fn embedder_config_modes() {
        let p = PathBuf::from("/models/potion-base-8M");
        assert_eq!(embedder_config("none", Some(p.clone()), None), Ok(None));
        assert_eq!(embedder_config("off", None, Some(p.clone())), Ok(None));
        assert_eq!(
            embedder_config("model2vec", Some(p.clone()), None),
            Ok(Some(p.clone()))
        );
        assert_eq!(embedder_config("", None, Some(p.clone())), Ok(Some(p)));
        assert_eq!(embedder_config("", None, None), Ok(None));
        assert!(embedder_config("model2vec", None, None).is_err());
        assert!(embedder_config("remote", None, None).is_err());
    }

    #[test]
    fn embedder_never_mixes_models() {
        assert!(model_matches(
            "model2vec:/home/ajmwagar/.local/share/loam/models/potion-base-8M",
            "model2vec:/home/ajmwagar/.local/share/loam/models/potion-base-8M"
        ));
        assert!(!model_matches(
            "model2vec:/elsewhere/potion-base-8M",
            "model2vec:/home/ajmwagar/.local/share/loam/models/potion-base-8M"
        ));
        assert!(!model_matches("model2vec:/x", "remote:other"));
    }
}

#[cfg(test)]
mod compact_tests {
    use super::*;

    fn hit(path: &str, content_id: &str, ordinal: i64) -> Hit {
        Hit {
            chunk_id: format!("{content_id}:{ordinal}:0123456789abcdef"),
            path: path.to_string(),
            content_id: content_id.to_string(),
            ordinal,
            start: ordinal * 4096,
            end: ordinal * 4096 + 2000,
            offsets_estimated: false,
            title: title_of(path),
            tags: vec!["t".to_string()],
            kind: "file".to_string(),
            media_type: "text/markdown".to_string(),
            updated_at_ms: 0,
            snippet: None,
            bm25: Some(-9.123456),
            lexical_rank: Some(0),
            cosine: Some(0.5),
            semantic_rank: Some(1),
            score: 0.0250539471,
            text: None,
            term_frac: 1.0,
        }
    }

    #[test]
    fn handle_is_short_and_stable() {
        let h = handle_of(
            "blake3:074d28e19dd73d09e8ef179e6dc94261a94c382f879ba29fa3410bd53073f37b",
            943,
        );
        assert_eq!(h, "074d28e19dd7:943");
        assert!(h.len() <= 24);
    }

    #[test]
    fn compact_hit_shape_short_keys_only() {
        let hit = hit(
            "projects/x.md",
            "blake3:074d28e19dd73d09e8ef179e6dc94261a94c382f879ba29fa3410bd53073f37b",
            2,
        );
        let evidence = ("…the answer is here…".to_string(), 10usize, 30usize);
        let value = compact_hit_value(&hit, "fpl", &[], Some(&evidence));
        let keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys, vec!["e", "es", "h", "o", "p", "s", "sc"]);
        assert_eq!(value["sc"], json!(0.0251));
        assert_eq!(value["s"], json!([8192, 10192]));
        // Extras only when named in fields.
        let value = compact_hit_value(
            &hit,
            "fpl",
            &["cid".to_string(), "components".to_string()],
            None,
        );
        assert!(value["cid"].as_str().unwrap().starts_with("blake3:"));
        assert_eq!(value["components"]["term_frac"], json!(1.0));
        assert!(value.get("e").is_none());
        assert!(value.get("tags").is_none());
    }

    #[test]
    fn auto_routing_entity_vs_paraphrase() {
        let q = "James Merrill sharing boundary";
        assert_eq!(auto_mode(q, &parse_query_terms(q)), "lexical");
        let q = "\"Package A\" pilot price";
        assert_eq!(auto_mode(q, &parse_query_terms(q)), "lexical");
        let q = "soil-index.sqlite3 generation";
        assert_eq!(auto_mode(q, &parse_query_terms(q)), "lexical");
        let q = "solar Victron refit";
        assert_eq!(auto_mode(q, &parse_query_terms(q)), "lexical");
        let q = "stop agents burning money when work stalls";
        assert_eq!(auto_mode(q, &parse_query_terms(q)), "hybrid");
        let q = "how do agents find and talk to each other";
        assert_eq!(auto_mode(q, &parse_query_terms(q)), "hybrid");
    }

    #[test]
    fn term_frac_weights_entities_and_phrase() {
        let terms = parse_query_terms("James Merrill sharing boundary");
        let (all, entity) = term_frac(
            &terms,
            "James Merrill sharing boundary is FPL plus Mycelium only.",
            "notes/x.md",
        );
        assert_eq!(all, 1.0);
        assert_eq!(entity, 1.0);
        let (none, entity) = term_frac(&terms, "a robbery report from Auburn", "raw/x.html");
        assert_eq!(none, 0.0);
        assert_eq!(entity, 0.0);
        // Entity terms weigh double: Merrill alone is 2/(2+2+1+1), and
        // half the entity weight.
        let (partial, entity) = term_frac(&terms, "Merrill attended", "notes/y.md");
        assert!((partial - 2.0 / 6.0).abs() < 1e-9);
        assert!((entity - 0.5).abs() < 1e-9);
        // Prefix relation counts (burn ~ burning); no entities, no penalty.
        let terms = parse_query_terms("burning money stalls");
        let (frac, entity) = term_frac(&terms, "agents burn money and stall", "a.md");
        assert!(frac > 0.9);
        assert_eq!(entity, 1.0);
    }

    #[test]
    fn evidence_window_centers_on_terms_within_budget() {
        let filler = "lorem ipsum dolor sit amet ".repeat(40);
        let text = format!(
            "{filler}The sharing boundary for James Merrill is FPL and Mycelium desktops only, never personal. {filler}"
        );
        let terms = parse_query_terms("James Merrill sharing boundary");
        let (evidence, start, end) = evidence_window(&text, &terms, 240, true).unwrap();
        assert!(evidence.contains("Merrill"), "{evidence}");
        assert!(evidence.contains("boundary"), "{evidence}");
        assert!(end - start <= 240 + 80, "{}..{}", start, end);
        assert!(evidence.chars().count() <= 242);
        // No-term hit falls back to the chunk head.
        let (head, start, _) = evidence_window(&text, &parse_query_terms("zzzqqq"), 120, true).unwrap();
        assert_eq!(start, 0);
        assert!(head.starts_with("lorem"));
        // Raw mode preserves text (fetch windows).
        let (raw, _, _) = evidence_window("a  b\n\nMerrill here", &terms, 600, false).unwrap();
        assert!(raw.contains("a  b\n\nMerrill"));
    }

    #[test]
    fn near_dupe_key_ignores_numbers() {
        let a = format!("snapshot taken at 1798169877942 with {} entries {}", 7106, "alpha ".repeat(80));
        let b = format!("snapshot taken at 1798169999999 with {} entries {}", 7200, "alpha ".repeat(80));
        assert_eq!(near_dupe_key(&a), near_dupe_key(&b));
        let c = format!("completely different {}", "omega ".repeat(80));
        assert_ne!(near_dupe_key(&a), near_dupe_key(&c));
        assert_eq!(near_dupe_key("short stub"), None);
    }

    fn test_db() -> (Desktop, PathBuf) {
        let root = std::env::temp_dir().join(format!(
            "soil-index-compact-test-{}-{}",
            std::process::id(),
            now_ms()
        ));
        let db_dir = root.join(".fungos");
        std::fs::create_dir_all(&db_dir).unwrap();
        let conn = Connection::open(db_dir.join("soil-index.sqlite3")).unwrap();
        conn.execute_batch(
            "CREATE TABLE meta (key TEXT, value TEXT);
             INSERT INTO meta VALUES ('ready','1'),('generation','7');
             CREATE TABLE entries (path TEXT, content_id TEXT, kind TEXT,
               media_type TEXT, updated_at_ms INTEGER, version INTEGER, size INTEGER);
             CREATE TABLE chunks (chunk_id TEXT, path TEXT, content_id TEXT,
               ordinal INTEGER, span_start INTEGER, span_end INTEGER, text TEXT);
             CREATE VIRTUAL TABLE chunks_fts USING fts5(chunk_id, path, text);
             CREATE TABLE vectors (chunk_id TEXT, model TEXT, dimension INTEGER,
               vector BLOB, norm REAL);",
        )
        .unwrap();
        let docs = [
            (
                "notes/merrill.md",
                "blake3:aaaa1111bbbb2222cccc3333dddd4444eeee5555ffff66660000111122223333",
                "The sharing boundary for James Merrill is FPL and Mycelium desktops only, never personal data. ".repeat(6),
            ),
            (
                "raw/robbery.html",
                "blake3:bbbb1111bbbb2222cccc3333dddd4444eeee5555ffff66660000111122223333",
                "A robbery report mentioning sharing a boundary line between counties. ".repeat(6),
            ),
            // Same 12-char content prefix as merrill.md at the same ordinal:
            // its handle must resolve ambiguously, never guess.
            (
                "notes/twin.md",
                "blake3:aaaa1111bbbb9999cccc3333dddd4444eeee5555ffff66660000111122223333",
                "Twin document about sailboats and marinas on the sound. ".repeat(6),
            ),
        ];
        for (path, content_id, text) in &docs {
            let chunk_id = format!("{content_id}:0:0123456789abcdef");
            conn.execute(
                "INSERT INTO entries VALUES (?1,?2,'file','text/markdown',0,1,?3)",
                rusqlite::params![path, content_id, text.len() as i64],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO chunks VALUES (?1,?2,?3,0,0,?4,?5)",
                rusqlite::params![chunk_id, path, content_id, text.len() as i64, text],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO chunks_fts VALUES (?1,?2,?3)",
                rusqlite::params![chunk_id, path, text],
            )
            .unwrap();
        }
        (
            Desktop {
                id: "fpl".to_string(),
                root: root.clone(),
            },
            root,
        )
    }

    #[test]
    fn search_compact_default_and_full_legacy() {
        let (desktop, root) = test_db();
        let args = json!({"q": "James Merrill sharing boundary", "desktop": "fpl"});
        let value = index_search(&args, &desktop).unwrap();
        // Compact envelope, auto routed to lexical, evidence present,
        // exact-term hit first despite the robbery doc sharing two terms.
        assert_eq!(value["mode"], json!("lexical"));
        assert_eq!(value["req"], json!("auto"));
        assert_eq!(value["gen"], json!(7));
        assert_eq!(value["sem"], json!(false));
        let hits = value["hits"].as_array().unwrap();
        assert_eq!(hits[0]["p"], json!("notes/merrill.md"));
        assert!(hits[0]["e"].as_str().unwrap().contains("Merrill"));
        assert!(hits[0]["h"].as_str().unwrap().len() <= 24);
        assert!(value.get("provider").is_none());
        assert!(value.get("receipt").is_none());
        // tok counts the actual compact payload chars/4.
        let payload = value.to_string().len();
        assert!((value["tok"].as_u64().unwrap() as usize) * 4 <= payload);
        assert!(payload / 4 - (value["tok"].as_u64().unwrap() as usize) <= 2);

        // evidence_chars:0 disables evidence.
        let args = json!({"q": "James Merrill sharing boundary", "evidence_chars": 0});
        let value = index_search(&args, &desktop).unwrap();
        assert!(value["hits"][0].get("e").is_none());

        // Full format is the legacy shape with legacy defaults.
        let args = json!({"q": "James Merrill sharing boundary", "format": "full"});
        let value = index_search(&args, &desktop).unwrap();
        assert_eq!(value["provider"], json!("soil:index"));
        assert_eq!(value["mode"], json!("hybrid"));
        assert!(value["receipt"]["generation"] == json!(7));
        let hit0 = &value["hits"][0];
        assert_eq!(hit0["path"], json!("notes/merrill.md"));
        assert!(hit0["chunk_id"].as_str().unwrap().len() > 60);
        assert!(hit0["score_components"]["bm25"].is_number());
        assert!(hit0.get("evidence").is_none());
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn fetch_handle_window_and_ambiguity() {
        let (desktop, root) = test_db();
        // Unique handle resolves; compact default caps at 600 chars.
        let args = json!({"ids": ["bbbb1111bbbb:0"]});
        let value = index_fetch(&args, &desktop).unwrap();
        let item = &value["items"][0];
        assert_eq!(item["p"], json!("raw/robbery.html"));
        assert_eq!(item["h"], json!("bbbb1111bbbb:0"));
        assert!(item["t"].as_str().unwrap().chars().count() <= 600);
        assert!(value.get("provider").is_none());

        // around extracts the term window, not the chunk head.
        let args = json!({
            "ids": ["blake3:aaaa1111bbbb2222cccc3333dddd4444eeee5555ffff66660000111122223333:0:0123456789abcdef"],
            "around": "never personal",
            "max_chars": 120,
        });
        let value = index_fetch(&args, &desktop).unwrap();
        let item = &value["items"][0];
        assert!(item["t"].as_str().unwrap().contains("personal"));
        assert_eq!(item["trunc"], json!(true));

        // Ambiguous handle is a typed error, never a guess.
        let args = json!({"ids": ["aaaa1111bbbb:0"]});
        let error = index_fetch(&args, &desktop).unwrap_err();
        assert_eq!(error.kind, "ambiguous_handle");

        // Missing handle is reported, not fatal.
        let args = json!({"ids": ["ffff0000ffff:3"]});
        let value = index_fetch(&args, &desktop).unwrap();
        assert_eq!(value["missing"], json!(["ffff0000ffff:3"]));
        assert_eq!(value["items"].as_array().unwrap().len(), 0);

        // Full fetch keeps the legacy shape/default budget.
        let args = json!({"ids": ["bbbb1111bbbb:0"], "format": "full"});
        let value = index_fetch(&args, &desktop).unwrap();
        assert_eq!(value["provider"], json!("soil:index"));
        assert_eq!(value["max_chars"], json!(32768));
        assert!(value["items"][0]["text"].as_str().unwrap().contains("robbery"));
        std::fs::remove_dir_all(root).ok();
    }

    #[test]
    fn mcp_content_carries_compact_text_once() {
        let value = with_mcp_content(json!({"desktop": "fpl", "hits": []}));
        let text = value["mcp_content"][0]["text"].as_str().unwrap();
        assert_eq!(text, "{\"desktop\":\"fpl\",\"hits\":[]}");
        assert!(!text.contains('\n'));
    }
}

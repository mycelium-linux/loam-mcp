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

fn hit_value(hit: &Hit, desktop: &str, fields: &[String]) -> Value {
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
    let mode = arg_str(args, "mode").unwrap_or("hybrid");
    if !matches!(mode, "hybrid" | "lexical" | "knn") {
        return Err(IndexError::invalid(
            "mode must be hybrid, lexical, or knn",
            json!({"mode": mode}),
        ));
    }
    let limit = arg_i64(args, "limit", 10, 1, 50) as usize;
    let offset = arg_str(args, "cursor")
        .and_then(|c| c.parse::<usize>().ok())
        .unwrap_or(0);
    let snippet_chars = arg_i64(args, "snippet_chars", 0, 0, 1000);
    let max_tokens = arg_i64(args, "max_tokens", 2000, 128, 16000) as usize;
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
    hits.sort_by(|a, b| {
        b.score
            .partial_cmp(&a.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.chunk_id.cmp(&b.chunk_id))
    });

    // Dedupe by content_id: best chunk wins, copies counted.
    let mut seen_content: HashSet<String> = HashSet::new();
    let mut deduped: Vec<Hit> = Vec::new();
    let mut duplicates = 0usize;
    for hit in hits {
        if !hit.content_id.is_empty() && !seen_content.insert(hit.content_id.clone()) {
            duplicates += 1;
            continue;
        }
        deduped.push(hit);
    }
    let total = deduped.len();
    let page: Vec<Hit> = deduped.into_iter().skip(offset).take(limit).collect();
    let next_cursor = if offset + page.len() < total {
        Some((offset + page.len()).to_string())
    } else {
        None
    };

    // Server-enforced token budget by ranked truncation (~4 chars/token).
    let mut values = Vec::new();
    let mut chars = 0usize;
    let mut truncated = false;
    for hit in &page {
        let value = hit_value(hit, &desktop.id, &fields);
        let len = value.to_string().len();
        if !values.is_empty() && (chars + len) / 4 > max_tokens {
            truncated = true;
            break;
        }
        chars += len;
        values.push(value);
    }

    let meta = meta_map(&conn);
    Ok(json!({
        "provider": "soil:index",
        "desktop": desktop.id,
        "q": q,
        "mode": mode,
        "semantic": {
            "available": semantic_available,
            "model": model,
            "vectors": vectors_total,
            "source": semantic_source,
            "embedder_model_id": embedder_model_id,
            "embedder_dimension": embedder_dimension,
            "reason": if semantic_available {
                Value::Null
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
            "generation": meta.get("generation").and_then(|v| v.parse::<i64>().ok()),
            "rebuilt_at_ms": meta.get("rebuilt_at_ms").and_then(|v| v.parse::<i64>().ok()),
        },
    }))
}

// ---------------------------------------------------------------------------
// index_fetch: the only full-text path, hard-capped.

fn index_fetch(args: &Value, desktop: &Desktop) -> R<Value> {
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
    let max_chars = arg_i64(args, "max_chars", 32768, 256, 65536) as usize;
    let fields = arg_str_list(args, "fields", 24);
    let (conn, _path) = open_index(desktop)?;
    let schema = schema(&conn);

    let mut wanted: Vec<(String, Option<(i64, i64)>)> =
        ids.iter().map(|id| (id.clone(), None)).collect();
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
    let mut missing = Vec::new();
    let mut used = 0usize;
    let mut truncated = false;
    for (chunk_id, span) in wanted.iter().take(100) {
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
        if let Some((span_start, span_end)) = span {
            if !schema.estimated {
                let from = (*span_start - start).clamp(0, body.len() as i64) as usize;
                let to = (*span_end - start).clamp(from as i64, body.len() as i64) as usize;
                body = body
                    .get(from..to)
                    .unwrap_or(&body)
                    .to_string();
                sliced = true;
            }
        }
        if used + body.chars().count() > max_chars {
            let room = max_chars.saturating_sub(used);
            body = body.chars().take(room).collect();
            truncated = true;
        }
        used += body.chars().count();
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
            "text": body,
        });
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
        if truncated {
            break;
        }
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

    // Resolve id as chunk_id, then path, then content_id.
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
        return Ok(json!({"provider": "soil:index", "desktops": states}));
    }
    let desktop = resolve_desktop(args, principal, principals_json, selected_desktops)?;
    match name {
        "index_search" => index_search(args, &desktop),
        "index_fetch" => index_fetch(args, &desktop),
        "index_chain" => index_chain(args, &desktop),
        "index_state" => Ok(state_value(&desktop)),
        "index_cluster" => index_cluster(args, &desktop),
        other => Err(IndexError::invalid(
            format!("unknown index tool {other}"),
            json!({}),
        )),
    }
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

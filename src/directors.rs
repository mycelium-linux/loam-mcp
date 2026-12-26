//! Native Director projections over the persistent Loam image.
//!
//! These replace the `theseus director-*` CLI spawns on the hot read path.
//! Writes and inference control stay proxied during shadow so the existing
//! connector keeps its idempotency, scope and consent enforcement.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::loam::{LoamClient, LoamError};
use crate::swr::{Swr, SwrMeta};

const LANES_COLLECTION: &str = "theseus:director-lanes";
const LANE_PAGE: usize = 1000;
const DEFAULT_LIST_LIMIT: usize = 25;
const MAX_LIST_LIMIT: usize = 100;

#[derive(Debug, Clone)]
pub struct ToolError {
    pub code: i64,
    pub message: String,
    pub data: Value,
    pub kind: &'static str,
    pub retryable: bool,
}

impl ToolError {
    pub fn invalid(message: impl Into<String>, data: Value) -> Self {
        Self {
            code: -32602,
            message: message.into(),
            data,
            kind: "invalid",
            retryable: false,
        }
    }

    pub fn denied(message: impl Into<String>, data: Value) -> Self {
        Self {
            code: -32003,
            message: message.into(),
            data,
            kind: "authorization",
            retryable: false,
        }
    }

    pub fn not_found(message: impl Into<String>, data: Value) -> Self {
        Self {
            code: -32005,
            message: message.into(),
            data,
            kind: "not_found",
            retryable: false,
        }
    }

    pub fn dependency(error: LoamError) -> Self {
        let retryable = error.retryable();
        Self {
            code: -32011,
            message: error.to_string(),
            data: json!({"dependency": "loam", "kind": error.kind()}),
            kind: "dependency_unavailable",
            retryable,
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            code: -32004,
            message: message.into(),
            data: Value::Null,
            kind: "internal",
            retryable: false,
        }
    }
}

impl std::fmt::Display for ToolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl From<String> for ToolError {
    fn from(message: String) -> Self {
        Self::internal(message)
    }
}

impl From<LoamError> for ToolError {
    fn from(error: LoamError) -> Self {
        Self::dependency(error)
    }
}

/// Shared per-process cache (SWR singleflight, 2026-12-25 Lane A).
/// Fresh TTL is the existing LOAM_GATEWAY_DIRECTOR_CACHE_MS; past it the
/// stale value is served immediately (labelled in response `cache` meta)
/// while one background eval refreshes. Cold/expired callers share one
/// eval and its failure; failures negative-cache for the backoff window
/// instead of serial 30s retries behind a lock. The image stays authority.
#[derive(Clone)]
pub struct DirectorCache {
    lanes: Swr<Vec<Value>, ToolError>,
    views: Arc<Mutex<HashMap<String, Swr<Option<(Value, Value)>, ToolError>>>>,
    ttl: std::time::Duration,
    stale_window: std::time::Duration,
    backoff: std::time::Duration,
}

fn env_ms(name: &str, default: u64) -> std::time::Duration {
    std::time::Duration::from_millis(
        std::env::var(name)
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(default),
    )
}

impl DirectorCache {
    pub fn new(ttl: std::time::Duration) -> Self {
        let stale_window = env_ms("LOAM_GATEWAY_DIRECTOR_STALE_MS", 300_000);
        let backoff = env_ms("LOAM_GATEWAY_DIRECTOR_BACKOFF_MS", 15_000);
        Self {
            lanes: Swr::new(ttl, stale_window, backoff),
            views: Arc::new(Mutex::new(HashMap::new())),
            ttl,
            stale_window,
            backoff,
        }
    }

    async fn lanes(&self, loam: &LoamClient) -> Result<(Vec<Value>, SwrMeta), ToolError> {
        let loam = loam.clone();
        self.lanes
            .get(false, move || async move {
                let source = format!(
                    "(println (json-encode (page-entries (value (soil:records/scan \"{LANES_COLLECTION}\" nil {LANE_PAGE})))))"
                );
                let raw = loam.raw_eval(&source).await?;
                let entries: Vec<Value> = serde_json::from_str(&raw).map_err(|error| {
                    ToolError::internal(format!("lane scan is not an array: {error}"))
                })?;
                let mut lanes = Vec::with_capacity(entries.len());
                for entry in entries {
                    if let Some(body) = entry_body(&entry) {
                        lanes.push(body);
                    }
                }
                Ok(lanes)
            })
            .await
    }

    pub async fn invalidate(&self) {
        self.lanes.invalidate().await;
        let views: Vec<_> = self.views.lock().await.values().cloned().collect();
        for view in views {
            view.invalidate().await;
        }
    }

    pub async fn lanes_meta(&self) -> SwrMeta {
        self.lanes.meta_now().await
    }

    async fn current_view(
        &self,
        key: &str,
        loam: &LoamClient,
    ) -> Result<(Option<(Value, Value)>, SwrMeta), ToolError> {
        let slot = {
            let mut views = self.views.lock().await;
            views
                .entry(key.to_string())
                .or_insert_with(|| Swr::new(self.ttl, self.stale_window, self.backoff))
                .clone()
        };
        let loam = loam.clone();
        let key = key.to_string();
        slot.get(false, move || async move {
            let source = format!(
                "(let ((r (ds/get-at {}))) (if (nil? r) (println \"null\") (println (json-encode (list (list :view (dm/view-current-at r {})) (list :record r))))))",
                soil_string(&key),
                soil_string(&key)
            );
            let value = loam.eval(&source).await?;
            Ok(if value.is_null() {
                None
            } else {
                Some((
                    value.get("view").cloned().unwrap_or(Value::Null),
                    value.get("record").cloned().unwrap_or(Value::Null),
                ))
            })
        })
        .await
    }
}

fn entry_body(entry: &Value) -> Option<Value> {
    let body = entry.get("body")?;
    if let Some(text) = body.as_str() {
        return serde_json::from_str(text).ok();
    }
    let bytes: Option<Vec<u8>> = body
        .as_array()?
        .iter()
        .map(|item| item.as_u64().and_then(|value| u8::try_from(value).ok()))
        .collect();
    let bytes = bytes?;
    serde_json::from_slice(&bytes).ok()
}

fn soil_string(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            other => out.push(other),
        }
    }
    out.push('"');
    out
}

/// Same acceptance rule as the connector's `directorRef`.
pub fn normalize_director(value: &str) -> Result<(String, String), ToolError> {
    let raw = value.trim();
    if raw.is_empty() {
        return Err(ToolError::invalid("director_id is required", Value::Null));
    }
    let sprint = raw.strip_prefix("director:").unwrap_or(raw).to_string();
    let valid = !sprint.is_empty()
        && sprint.len() <= 200
        && sprint.chars().all(|ch| {
            ch.is_ascii_alphanumeric() || matches!(ch, ':' | '.' | '_' | '@' | '/' | '-')
        });
    if !valid {
        return Err(ToolError::invalid(
            "invalid director_id",
            json!({"director_id": value}),
        ));
    }
    Ok((format!("director:{sprint}"), sprint))
}

fn lane_sprint(lane: &Value) -> String {
    lane.get("sprint")
        .or_else(|| lane.get("lane"))
        .or_else(|| lane.get("records_key"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string()
}

fn lane_director_id(lane: &Value) -> String {
    if let Some(id) = lane.get("director_id").and_then(Value::as_str) {
        if !id.is_empty() {
            return id.to_string();
        }
    }
    let sprint = lane_sprint(lane);
    if sprint.is_empty() {
        String::new()
    } else {
        format!("director:{sprint}")
    }
}

fn lane_records_key(lane: &Value) -> String {
    lane.get("records_key")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| lane_sprint(lane))
}

fn js_or_null(value: Option<&Value>) -> Value {
    match value {
        None | Some(Value::Null) => Value::Null,
        Some(Value::String(text)) if text.is_empty() => Value::Null,
        Some(value) => value.clone(),
    }
}

fn lane_summary(lane: &Value) -> Value {
    let sprint = lane_sprint(lane);
    let status = lane
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("unknown")
        .to_string();
    let queue: Vec<Value> = lane
        .get("queue")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let next_task = queue.first().cloned().unwrap_or(Value::Null);
    let director_id = lane_director_id(lane);
    let lane_name = lane
        .get("lane")
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| sprint.clone());
    json!({
        "kind": "theseus.director.v1",
        "director_id": if director_id.is_empty() { Value::Null } else { Value::String(director_id) },
        "lane": if sprint.is_empty() { Value::Null } else { Value::String(lane_name.clone()) },
        "identity": {
            "sprint": sprint,
            "lane": lane_name,
            "worktree": js_or_null(lane.get("worktree")),
            "context": js_or_null(lane.get("context")),
        },
        "state": {
            "status": status,
            "phase": lane.get("phase").and_then(Value::as_str).unwrap_or(&status),
            "paused": status == "paused",
        },
        "backlog": {
            "queue": queue,
            "count": queue.len(),
            "next_task": next_task,
        },
        "current": {
            "task": js_or_null(lane.get("current_task")),
            "job": Value::Null,
            "worker": js_or_null(lane.get("worker")),
            "lease": Value::Null,
        },
        "capacity": Value::Null,
        "blocked_reason": lane.get("last_error").and_then(Value::as_str).unwrap_or(""),
        "last_action": js_or_null(lane.get("last_action")),
        "next_action": Value::Null,
        "revision": js_or_null(lane.get("updated")),
        "summary_only": true,
        "detail_level": "registry",
    })
}

// ---------------------------------------------------------------------------
// Lifecycle overlay merge (archive/move/rename), 2026-12-25.
//
// The archive/move verbs proxy upstream to the backend, which persists
// lifecycle metadata in STATE_DIR/lifecycle-overlay.json beside its state
// file. directors_list/get/inspect are gateway-native (this file) and used
// to bypass that overlay entirely, so archived lanes stayed visible and
// lifecycle fields/test records were invisible via mcp.fpl.dev. This merge
// mirrors the backend's mergeLifecycle/overlayOnlyRows shape exactly:
// desktop/project/display_name/is_archived/paused/lifecycle_revision
// top-level + lifecycle{} + native_revision + overlay_origin. Native
// `revision` is untouched; lifecycle_revision (0 = no overlay record yet)
// is the only CAS value the lifecycle verbs accept.
//
// Read path is fail-open and log-free: a missing/corrupt overlay means "no
// merge", never a failed list. Writes stay backend-only and fail closed
// there. The file is re-read per call (small; archive must be visible
// immediately, and the lane cache must not freeze lifecycle state).
// agents_list/get are WIT-native, not gateway-native: their overlay seam
// is separate and NOT closed here.
// ---------------------------------------------------------------------------

const OVERLAY_ENV: &str = "LOAM_GATEWAY_LIFECYCLE_OVERLAY";

type Overlay = serde_json::Map<String, Value>;

fn overlay_path_from(env_value: Option<&str>, home: Option<&str>) -> PathBuf {
    if let Some(path) = env_value.filter(|value| !value.trim().is_empty()) {
        return PathBuf::from(path);
    }
    let mut path = home.map(PathBuf::from).unwrap_or_default();
    path.push(".local/share/mycelium/mcp/lifecycle-overlay.json");
    path
}

fn load_overlay_from(path: &Path) -> Overlay {
    let Ok(raw) = std::fs::read_to_string(path) else {
        return Overlay::new();
    };
    let Ok(parsed) = serde_json::from_str::<Value>(&raw) else {
        return Overlay::new();
    };
    parsed
        .get("records")
        .and_then(|records| records.get("directors"))
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default()
}

fn load_overlay() -> Overlay {
    let env_value = std::env::var(OVERLAY_ENV).ok();
    let home = std::env::var("HOME").ok();
    load_overlay_from(&overlay_path_from(
        env_value.as_deref(),
        home.as_deref(),
    ))
}

/// Backend grant rule: overlay-only records are disposable test records,
/// bare lane id prefixed `test-`. Anything else keeps full grant checks.
fn is_overlay_test_record(record: Option<&Value>, sprint: &str) -> bool {
    sprint.starts_with("test-")
        && record
            .and_then(|rec| rec.get("overlay_only"))
            .and_then(Value::as_bool)
            == Some(true)
}

fn overlay_pick(record: Option<&Value>, row: &Value, key: &str) -> Value {
    if let Some(value) = record
        .and_then(|rec| rec.get(key))
        .filter(|value| !value.is_null())
    {
        return value.clone();
    }
    row.get(key)
        .filter(|value| !value.is_null())
        .cloned()
        .unwrap_or(Value::Null)
}

fn merge_lifecycle(row: Value, overlay: &Overlay) -> Value {
    let Some(mut object) = row.as_object().cloned() else {
        return row;
    };
    let director_id = object
        .get("director_id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let record = overlay
        .get(&director_id)
        .filter(|rec| rec.is_object());
    let row = Value::Object(object.clone());
    let lifecycle = json!({
        "desktop": overlay_pick(record, &row, "desktop"),
        "project": overlay_pick(record, &row, "project"),
        "display_name": overlay_pick(record, &row, "display_name"),
        "is_archived": match record {
            Some(rec) => rec.get("is_archived").and_then(Value::as_bool) == Some(true),
            None => row.get("is_archived").and_then(Value::as_bool) == Some(true),
        },
        "paused": match record {
            Some(rec) => rec.get("paused").and_then(Value::as_bool) == Some(true),
            None => row
                .get("state")
                .and_then(|state| state.get("paused"))
                .or_else(|| row.get("paused"))
                .and_then(Value::as_bool)
                == Some(true),
        },
        "lifecycle_revision": record
            .and_then(|rec| rec.get("revision"))
            .filter(|value| !value.is_null())
            .cloned()
            .unwrap_or_else(|| json!(0)),
        "overlay_present": record.is_some(),
        "overlay_only": record
            .and_then(|rec| rec.get("overlay_only"))
            .and_then(Value::as_bool)
            == Some(true),
    });
    if let Some(fields) = lifecycle.as_object() {
        for (key, value) in fields {
            object.insert(key.clone(), value.clone());
        }
    }
    object.insert(
        "native_revision".to_string(),
        row.get("revision").cloned().unwrap_or(Value::Null),
    );
    object.insert(
        "overlay_origin".to_string(),
        json!(match record {
            Some(rec)
                if rec.get("overlay_only").and_then(Value::as_bool) == Some(true) =>
                "overlay-only-test",
            Some(_) => "overlay",
            None => "none",
        }),
    );
    object.insert("lifecycle".to_string(), lifecycle);
    Value::Object(object)
}

/// Backend overlayOnlyRows director shape, pre-merge.
fn overlay_only_row(record: &Value, overlay: &Overlay) -> Value {
    let director_id = record
        .get("id")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let bare = director_id
        .strip_prefix("director:")
        .unwrap_or(&director_id)
        .to_string();
    let lane = record
        .get("lane")
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(str::to_string);
    merge_lifecycle(
        json!({
            "kind": "theseus.director.v1",
            "director_id": director_id,
            "lane": lane.clone().unwrap_or_else(|| bare.clone()),
            "identity": {
                "sprint": lane.clone().unwrap_or_else(|| bare.clone()),
                "lane": lane.map(Value::String).unwrap_or(Value::Null),
            },
            "state": {
                "status": "overlay-only-test",
                "phase": "overlay-only-test",
                "paused": record.get("paused").and_then(Value::as_bool) == Some(true),
            },
            "backlog": {"queue": [], "count": 0, "next_task": Value::Null},
            "current": {"task": Value::Null, "job": Value::Null, "worker": Value::Null, "lease": Value::Null},
            "capacity": Value::Null,
            "revision": Value::Null,
            "summary_only": true,
            "detail_level": "overlay-only-test",
        }),
        overlay,
    )
}

/// Overlay-only test rows for list: `test-` gated (deliberately stricter
/// than the backend list, which shows any overlay_only row; non-test
/// overlay-only records cannot be created by the verbs or the seed), and
/// deduped against native rows already visible, like the backend.
fn overlay_test_rows(overlay: &Overlay, native_ids: &[String]) -> Vec<Value> {
    let mut rows: Vec<Value> = overlay
        .iter()
        .filter(|(director_id, record)| {
            let sprint = director_id.strip_prefix("director:").unwrap_or(director_id);
            is_overlay_test_record(Some(record), sprint)
                && !native_ids.iter().any(|id| id == *director_id)
        })
        .map(|(_, record)| overlay_only_row(record, overlay))
        .collect();
    rows.sort_by(|a, b| {
        a.get("director_id")
            .and_then(Value::as_str)
            .cmp(&b.get("director_id").and_then(Value::as_str))
    });
    rows
}

/// Get/inspect view for an overlay-only test director, or None when the
/// caller must run the normal grant check (real lane, non-test overlay
/// record, or no record at all).
fn overlay_test_view(overlay: &Overlay, director_id: &str, sprint: &str) -> Option<Value> {
    let record = overlay.get(director_id)?;
    if !is_overlay_test_record(Some(record), sprint) {
        return None;
    }
    Some(overlay_only_row(record, overlay))
}

struct LifecycleFilters {
    include_archived: bool,
    desktop: Option<Value>,
    project: Option<Value>,
}

fn lifecycle_filters(args: &Value) -> LifecycleFilters {
    // Backend parity: only literal true includes archived; empty/null
    // desktop/project means no filter; other values compare exactly.
    let filter_value = |name: &str| match args.get(name) {
        None | Some(Value::Null) => None,
        Some(Value::String(text)) if text.is_empty() => None,
        Some(value) => Some(value.clone()),
    };
    LifecycleFilters {
        include_archived: args.get("include_archived").and_then(Value::as_bool) == Some(true),
        desktop: filter_value("desktop"),
        project: filter_value("project"),
    }
}

fn apply_lifecycle_filters(rows: Vec<Value>, filters: &LifecycleFilters) -> Vec<Value> {
    rows.into_iter()
        .filter(|row| {
            if !filters.include_archived
                && row.get("is_archived").and_then(Value::as_bool) == Some(true)
            {
                return false;
            }
            if let Some(desktop) = &filters.desktop {
                if row.get("desktop").unwrap_or(&Value::Null) != desktop {
                    return false;
                }
            }
            if let Some(project) = &filters.project {
                if row.get("project").unwrap_or(&Value::Null) != project {
                    return false;
                }
            }
            true
        })
        .collect()
}

/// Merge native summaries + overlay-only test rows, then filter.
/// Returns (post-filter rows, total before lifecycle filter). The total
/// counts test rows too, matching the backend agents_list semantics
/// (backend directors_list reports native-visible only; this is the
/// honest pre-filter count for the rows actually assembled).
fn assemble_list_rows(
    native_summaries: Vec<Value>,
    overlay: &Overlay,
    filters: &LifecycleFilters,
) -> (Vec<Value>, usize) {
    let native_ids: Vec<String> = native_summaries
        .iter()
        .filter_map(|row| {
            row.get("director_id")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .collect();
    let mut merged: Vec<Value> = native_summaries
        .into_iter()
        .map(|row| merge_lifecycle(row, overlay))
        .collect();
    merged.extend(overlay_test_rows(overlay, &native_ids));
    let total_before = merged.len();
    (apply_lifecycle_filters(merged, filters), total_before)
}

fn list_integer(
    args: &Value,
    name: &str,
    default: usize,
    min: usize,
    max: usize,
) -> Result<usize, ToolError> {
    let Some(value) = args.get(name) else {
        return Ok(default);
    };
    if value.is_null() || value.as_str() == Some("") {
        return Ok(default);
    }
    let Some(number) = value.as_u64().map(|value| value as usize) else {
        return Err(ToolError::invalid(
            format!("{name} must be an integer between {min} and {max}"),
            json!({name: value}),
        ));
    };
    if number < min || number > max {
        return Err(ToolError::invalid(
            format!("{name} must be an integer between {min} and {max}"),
            json!({name: value}),
        ));
    }
    Ok(number)
}

fn list_cursor(args: &Value) -> Result<usize, ToolError> {
    let Some(value) = args.get("cursor") else {
        return Ok(0);
    };
    if value.is_null() || value.as_str() == Some("") {
        return Ok(0);
    }
    let raw = value.as_str().unwrap_or("");
    let Some(offset) = raw.strip_prefix("offset:") else {
        return Err(ToolError::invalid(
            "cursor must be an offset returned by directors_list",
            json!({"cursor": value}),
        ));
    };
    offset.parse::<usize>().map_err(|_| {
        ToolError::invalid(
            "cursor must be an offset returned by directors_list",
            json!({"cursor": value}),
        )
    })
}

pub async fn directors_list(
    args: &Value,
    principal: &str,
    allowed: &[String],
    loam: &LoamClient,
    cache: &DirectorCache,
) -> Result<Value, ToolError> {
    let started = Instant::now();
    let limit = list_integer(args, "limit", DEFAULT_LIST_LIMIT, 1, MAX_LIST_LIMIT)?;
    let offset = list_cursor(args)?;
    let (lanes, lanes_meta) = cache.lanes(loam).await?;
    let summaries: Vec<Value> = lanes
        .iter()
        .filter(|lane| allowed.iter().any(|id| id == &lane_director_id(lane)))
        .map(lane_summary)
        .collect();
    let overlay = load_overlay();
    let (visible, total_before) =
        assemble_list_rows(summaries, &overlay, &lifecycle_filters(args));
    let page: Vec<Value> = visible
        .iter()
        .skip(offset)
        .take(limit)
        .cloned()
        .collect();
    let next = if offset + limit < visible.len() {
        Some(format!("offset:{}", offset + limit))
    } else {
        None
    };
    Ok(json!({
        "provider": "theseus-director",
        "operation": "list",
        "scope": {"principal": principal, "allowed_directors": allowed},
        "directors": page,
        "total_returned": page.len(),
        "total_visible": visible.len(),
        "total_before_lifecycle_filter": total_before,
        "truncated": next.is_some(),
        "next_cursor": next,
        "detail_truncated": !page.is_empty(),
        "deadline_exceeded": false,
        "inspected": 0,
        "deadline_ms": 0,
        "elapsed_ms": started.elapsed().as_millis() as u64,
        "cache": {"lanes": lanes_meta.to_json()},
    }))
}

pub async fn directors_get(
    args: &Value,
    principal: &str,
    allowed: &[String],
    loam: &LoamClient,
    cache: &DirectorCache,
) -> Result<Value, ToolError> {
    let (director_id, sprint) = normalize_director(
        args.get("director_id")
            .or_else(|| args.get("sprint"))
            .and_then(Value::as_str)
            .unwrap_or(""),
    )?;
    let overlay = load_overlay();
    if let Some(view) = overlay_test_view(&overlay, &director_id, &sprint) {
        return Ok(json!({"provider": "theseus-director", "operation": "get", "director": view}));
    }
    if !allowed.iter().any(|id| id == &director_id) {
        return Err(ToolError::denied(
            "Director is outside the authorized scope",
            json!({"director_id": director_id, "principal": principal, "allowed_directors": allowed}),
        ));
    }
    let (lanes, lanes_meta) = cache.lanes(loam).await?;
    let lane = lanes
        .iter()
        .find(|lane| lane_sprint(lane) == sprint || lane_director_id(lane) == director_id);
    let key = lane.map(lane_records_key).unwrap_or_else(|| sprint.clone());
    let (current, view_meta) = cache.current_view(&key, loam).await?;
    let Some((view, _)) = current else {
        return Err(ToolError::not_found(
            "Director not found",
            json!({"director_id": director_id}),
        ));
    };
    let found = view
        .get("director_id")
        .and_then(Value::as_str)
        .unwrap_or("");
    if !found.is_empty() && !allowed.iter().any(|id| id == found) {
        return Err(ToolError::denied(
            "Director is outside the authorized scope",
            json!({"director_id": found, "principal": principal, "allowed_directors": allowed}),
        ));
    }
    Ok(json!({
        "provider": "theseus-director",
        "operation": "get",
        "director": merge_lifecycle(view, &overlay),
        "cache": {"lanes": lanes_meta.to_json(), "view": view_meta.to_json()},
    }))
}

pub async fn directors_inspect(
    args: &Value,
    principal: &str,
    allowed: &[String],
    loam: &LoamClient,
    cache: &DirectorCache,
) -> Result<Value, ToolError> {
    let (director_id, sprint) = normalize_director(
        args.get("director_id")
            .or_else(|| args.get("sprint"))
            .and_then(Value::as_str)
            .unwrap_or(""),
    )?;
    let overlay = load_overlay();
    if let Some(view) = overlay_test_view(&overlay, &director_id, &sprint) {
        return Ok(json!({
            "provider": "theseus-director",
            "operation": "inspect",
            "director": view,
            "record": Value::Null,
        }));
    }
    if !allowed.iter().any(|id| id == &director_id) {
        return Err(ToolError::denied(
            "Director is outside the authorized scope",
            json!({"director_id": director_id, "principal": principal, "allowed_directors": allowed}),
        ));
    }
    let (lanes, lanes_meta) = cache.lanes(loam).await?;
    let lane = lanes
        .iter()
        .find(|lane| lane_sprint(lane) == sprint || lane_director_id(lane) == director_id);
    let key = lane.map(lane_records_key).unwrap_or_else(|| sprint.clone());
    let (current, view_meta) = cache.current_view(&key, loam).await?;
    let Some((view, record)) = current else {
        return Err(ToolError::not_found(
            "Director not found",
            json!({"director_id": director_id}),
        ));
    };
    Ok(json!({
        "provider": "theseus-director",
        "operation": "inspect",
        "director": merge_lifecycle(view, &overlay),
        "record": record,
        "cache": {"lanes": lanes_meta.to_json(), "view": view_meta.to_json()},
    }))
}

pub fn is_native_read(name: &str) -> bool {
    matches!(
        name,
        "directors_list" | "directors_get" | "directors_inspect"
    )
}

pub fn allowed_directors(principals_json: &str, principal: &str) -> Vec<String> {
    let Ok(value) = serde_json::from_str::<Value>(principals_json) else {
        return Vec::new();
    };
    let Some(entry) = value.get(principal) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    if let Some(list) = entry.get("directors").and_then(Value::as_array) {
        for item in list {
            if let Some(id) = item.as_str() {
                if !id.is_empty() && id != "*" && !out.iter().any(|seen| seen == id) {
                    out.push(id.to_string());
                }
            }
        }
    }
    // Explicit grants are honoured only when they name an exact director id.
    // Role/acting-for conditions require signed claims; the gateway does not
    // invent them. Such grants therefore stay proxied until the claim is
    // carried in the image context.
    let _ = HashMap::<String, String>::new();
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn overlay_map(records: Value) -> Overlay {
        records.as_object().cloned().unwrap_or_default()
    }

    fn native_row() -> Value {
        lane_summary(&json!({
            "sprint": "alpha",
            "director_id": "director:alpha",
            "status": "paused",
            "queue": [],
            "updated": 999000,
        }))
    }

    fn archived_overlay() -> Overlay {
        overlay_map(json!({
            "director:alpha": {
                "id": "director:alpha", "kind": "directors", "lane": "alpha",
                "desktop": "mycelium", "project": "lifecycle-test",
                "display_name": "Alpha", "is_archived": true, "paused": true,
                "revision": 1234567, "overlay_only": false, "test": false,
            },
            "director:test-lifecycle-1225": {
                "id": "director:test-lifecycle-1225", "kind": "directors",
                "lane": "test-lifecycle-1225", "desktop": "mycelium",
                "project": "lifecycle-test",
                "display_name": "Lifecycle Test (disposable)",
                "is_archived": false, "paused": false, "revision": 1,
                "overlay_only": true, "test": true,
            },
        }))
    }

    #[test]
    fn overlay_path_env_wins_and_default_is_state_dir() {
        assert_eq!(
            overlay_path_from(Some("/tmp/custom.json"), Some("/home/x")),
            PathBuf::from("/tmp/custom.json")
        );
        assert_eq!(
            overlay_path_from(Some("  "), Some("/home/x")),
            PathBuf::from("/home/x/.local/share/mycelium/mcp/lifecycle-overlay.json")
        );
        assert_eq!(
            overlay_path_from(None, Some("/home/x")),
            PathBuf::from("/home/x/.local/share/mycelium/mcp/lifecycle-overlay.json")
        );
    }

    #[test]
    fn missing_or_corrupt_overlay_fails_open() {
        let dir = std::env::temp_dir().join(format!(
            "loam-gateway-overlay-test-{}",
            std::process::id()
        ));
        let _ = std::fs::create_dir_all(&dir);
        assert!(load_overlay_from(&dir.join("absent.json")).is_empty());
        let corrupt = dir.join("corrupt.json");
        std::fs::write(&corrupt, "{not json").unwrap();
        assert!(load_overlay_from(&corrupt).is_empty());
        let wrong_shape = dir.join("wrong.json");
        std::fs::write(&wrong_shape, "{\"records\":{\"directors\":[]}}").unwrap();
        assert!(load_overlay_from(&wrong_shape).is_empty());
        let valid = dir.join("valid.json");
        std::fs::write(
            &valid,
            "{\"records\":{\"directors\":{\"director:a\":{\"id\":\"director:a\"}}},\"receipts\":{}}",
        )
        .unwrap();
        assert_eq!(load_overlay_from(&valid).len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn merge_without_overlay_record_is_honest_none() {
        let merged = merge_lifecycle(native_row(), &Overlay::new());
        assert_eq!(merged["desktop"], Value::Null);
        assert_eq!(merged["project"], Value::Null);
        assert_eq!(merged["display_name"], Value::Null);
        assert_eq!(merged["is_archived"], json!(false));
        // Native paused state survives when no overlay record exists.
        assert_eq!(merged["paused"], json!(true));
        assert_eq!(merged["lifecycle_revision"], json!(0));
        assert_eq!(merged["lifecycle"]["lifecycle_revision"], json!(0));
        assert_eq!(merged["lifecycle"]["overlay_present"], json!(false));
        assert_eq!(merged["overlay_origin"], json!("none"));
        // Native revision untouched, echoed as native_revision.
        assert_eq!(merged["revision"], json!(999000));
        assert_eq!(merged["native_revision"], json!(999000));
    }

    #[test]
    fn merge_with_overlay_record_keeps_revisions_distinct() {
        let merged = merge_lifecycle(native_row(), &archived_overlay());
        assert_eq!(merged["desktop"], json!("mycelium"));
        assert_eq!(merged["project"], json!("lifecycle-test"));
        assert_eq!(merged["display_name"], json!("Alpha"));
        assert_eq!(merged["is_archived"], json!(true));
        assert_eq!(merged["lifecycle"]["is_archived"], json!(true));
        assert_eq!(merged["lifecycle_revision"], json!(1234567));
        assert_eq!(merged["lifecycle"]["overlay_present"], json!(true));
        assert_eq!(merged["lifecycle"]["overlay_only"], json!(false));
        assert_eq!(merged["overlay_origin"], json!("overlay"));
        assert_eq!(merged["revision"], json!(999000));
        assert_eq!(merged["native_revision"], json!(999000));
    }

    #[test]
    fn list_filters_archived_by_default_and_counts_totals() {
        let overlay = archived_overlay();
        let (rows, total_before) = assemble_list_rows(
            vec![native_row()],
            &overlay,
            &lifecycle_filters(&json!({})),
        );
        // Archived native lane excluded; overlay-only test row visible.
        assert_eq!(total_before, 2);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["director_id"], json!("director:test-lifecycle-1225"));
        assert_eq!(rows[0]["overlay_origin"], json!("overlay-only-test"));
        assert_eq!(rows[0]["lifecycle_revision"], json!(1));
        assert_eq!(rows[0]["native_revision"], Value::Null);
        assert_eq!(rows[0]["state"]["status"], json!("overlay-only-test"));

        let (rows, total_before) = assemble_list_rows(
            vec![native_row()],
            &overlay,
            &lifecycle_filters(&json!({"include_archived": true})),
        );
        assert_eq!(total_before, 2);
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn list_desktop_and_project_filters_read_merged_fields() {
        let overlay = archived_overlay();
        let (rows, _) = assemble_list_rows(
            vec![native_row()],
            &overlay,
            &lifecycle_filters(&json!({"include_archived": true, "desktop": "mycelium"})),
        );
        assert_eq!(rows.len(), 2);
        let (rows, _) = assemble_list_rows(
            vec![native_row()],
            &overlay,
            &lifecycle_filters(&json!({"include_archived": true, "desktop": "personal"})),
        );
        assert_eq!(rows.len(), 0);
        let (rows, _) = assemble_list_rows(
            vec![native_row()],
            &overlay,
            &lifecycle_filters(&json!({"project": "lifecycle-test"})),
        );
        // Archived alpha still excluded; test row matches project.
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["director_id"], json!("director:test-lifecycle-1225"));
        // Empty-string filter means no filter (backend parity).
        let (rows, _) = assemble_list_rows(
            vec![native_row()],
            &overlay,
            &lifecycle_filters(&json!({"desktop": ""})),
        );
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn overlay_only_non_test_records_never_surface() {
        let overlay = overlay_map(json!({
            "director:secret": {
                "id": "director:secret", "lane": "secret",
                "is_archived": false, "paused": false, "revision": 5,
                "overlay_only": true, "test": false,
            },
        }));
        let (rows, total_before) =
            assemble_list_rows(vec![], &overlay, &lifecycle_filters(&json!({})));
        assert_eq!(total_before, 0);
        assert!(rows.is_empty());
        assert!(overlay_test_view(&overlay, "director:secret", "secret").is_none());
    }

    #[test]
    fn test_row_deduped_against_visible_native_lane() {
        let overlay = archived_overlay();
        let native_test = lane_summary(&json!({
            "sprint": "test-lifecycle-1225",
            "director_id": "director:test-lifecycle-1225",
            "status": "idle",
            "queue": [],
            "updated": 42,
        }));
        let (rows, total_before) = assemble_list_rows(
            vec![native_test],
            &overlay,
            &lifecycle_filters(&json!({})),
        );
        assert_eq!(total_before, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["revision"], json!(42));
    }

    #[test]
    fn get_inspect_test_view_vs_real_grant_check() {
        let overlay = archived_overlay();
        // Overlay-only test director: view returned, no grant needed.
        let view = overlay_test_view(&overlay, "director:test-lifecycle-1225", "test-lifecycle-1225")
            .expect("test overlay record must resolve to a view");
        assert_eq!(view["director_id"], json!("director:test-lifecycle-1225"));
        assert_eq!(view["overlay_origin"], json!("overlay-only-test"));
        assert_eq!(view["lifecycle_revision"], json!(1));
        assert_eq!(view["display_name"], json!("Lifecycle Test (disposable)"));
        // Real lane with a normal overlay record: no shortcut, the caller
        // grant-checks and denies ungranted principals as before.
        assert!(overlay_test_view(&overlay, "director:alpha", "alpha").is_none());
        // Unknown director: no shortcut either (denied/not_found as before).
        assert!(overlay_test_view(&overlay, "director:ghost", "ghost").is_none());
        // Test-prefixed id without overlay_only flag: no shortcut.
        let plain = overlay_map(json!({
            "director:test-plain": {
                "id": "director:test-plain", "lane": "test-plain",
                "is_archived": false, "paused": false, "revision": 3,
                "overlay_only": false,
            },
        }));
        assert!(overlay_test_view(&plain, "director:test-plain", "test-plain").is_none());
    }
}

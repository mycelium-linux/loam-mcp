//! Native Director projections over the persistent Loam image.
//!
//! These replace the `theseus director-*` CLI spawns on the hot read path.
//! Writes and inference control stay proxied during shadow so the existing
//! connector keeps its idempotency, scope and consent enforcement.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use serde_json::{json, Value};
use tokio::sync::Mutex;

use crate::loam::{LoamClient, LoamError};

const LANES_COLLECTION: &str = "theseus:director-lanes";
const LANE_PAGE: usize = 1000;
const DEFAULT_LIST_LIMIT: usize = 25;
const MAX_LIST_LIMIT: usize = 100;

#[derive(Debug)]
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

impl From<LoamError> for ToolError {
    fn from(error: LoamError) -> Self {
        Self::dependency(error)
    }
}

/// Shared per-process cache. The image is the authority; the cache only bounds
/// repeated reads within one discovery burst.
#[derive(Clone, Default)]
pub struct DirectorCache {
    lanes: Arc<Mutex<Option<(Instant, Vec<Value>)>>>,
    views: Arc<Mutex<HashMap<String, (Instant, Option<(Value, Value)>)>>>,
    ttl: std::time::Duration,
}

impl DirectorCache {
    pub fn new(ttl: std::time::Duration) -> Self {
        Self {
            lanes: Arc::new(Mutex::new(None)),
            views: Arc::new(Mutex::new(HashMap::new())),
            ttl,
        }
    }

    async fn lanes(&self, loam: &LoamClient) -> Result<Vec<Value>, ToolError> {
        let mut guard = self.lanes.lock().await;
        if let Some((at, lanes)) = guard.as_ref() {
            if at.elapsed() < self.ttl {
                return Ok(lanes.clone());
            }
        }
        let source = format!(
            "(println (json-encode (page-entries (value (soil:records/scan \"{LANES_COLLECTION}\" nil {LANE_PAGE})))))"
        );
        let raw = loam.raw_eval(&source).await?;
        let entries: Vec<Value> = serde_json::from_str(&raw)
            .map_err(|error| ToolError::internal(format!("lane scan is not an array: {error}")))?;
        let mut lanes = Vec::with_capacity(entries.len());
        for entry in entries {
            if let Some(body) = entry_body(&entry) {
                lanes.push(body);
            }
        }
        *guard = Some((Instant::now(), lanes.clone()));
        Ok(lanes)
    }

    pub async fn invalidate(&self) {
        *self.lanes.lock().await = None;
        self.views.lock().await.clear();
    }

    async fn current_view(
        &self,
        key: &str,
        loam: &LoamClient,
    ) -> Result<Option<(Value, Value)>, ToolError> {
        {
            let views = self.views.lock().await;
            if let Some((at, value)) = views.get(key) {
                if at.elapsed() < self.ttl {
                    return Ok(value.clone());
                }
            }
        }
        let source = format!(
            "(let ((r (ds/get-at {}))) (if (nil? r) (println \"null\") (println (json-encode (list (list :view (dm/view-current-at r {})) (list :record r))))))",
            soil_string(key),
            soil_string(key)
        );
        let value = loam.eval(&source).await?;
        let resolved = if value.is_null() {
            None
        } else {
            Some((
                value.get("view").cloned().unwrap_or(Value::Null),
                value.get("record").cloned().unwrap_or(Value::Null),
            ))
        };
        self.views
            .lock()
            .await
            .insert(key.to_string(), (Instant::now(), resolved.clone()));
        Ok(resolved)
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
    let lanes = cache.lanes(loam).await?;
    let visible: Vec<&Value> = lanes
        .iter()
        .filter(|lane| allowed.iter().any(|id| id == &lane_director_id(lane)))
        .collect();
    let page: Vec<Value> = visible
        .iter()
        .skip(offset)
        .take(limit)
        .map(|lane| lane_summary(lane))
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
        "truncated": next.is_some(),
        "next_cursor": next,
        "detail_truncated": !page.is_empty(),
        "deadline_exceeded": false,
        "inspected": 0,
        "deadline_ms": 0,
        "elapsed_ms": started.elapsed().as_millis() as u64,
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
    if !allowed.iter().any(|id| id == &director_id) {
        return Err(ToolError::denied(
            "Director is outside the authorized scope",
            json!({"director_id": director_id, "principal": principal, "allowed_directors": allowed}),
        ));
    }
    let lanes = cache.lanes(loam).await?;
    let lane = lanes
        .iter()
        .find(|lane| lane_sprint(lane) == sprint || lane_director_id(lane) == director_id);
    let key = lane.map(lane_records_key).unwrap_or_else(|| sprint.clone());
    let Some((view, _)) = cache.current_view(&key, loam).await? else {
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
    Ok(json!({"provider": "theseus-director", "operation": "get", "director": view}))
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
    if !allowed.iter().any(|id| id == &director_id) {
        return Err(ToolError::denied(
            "Director is outside the authorized scope",
            json!({"director_id": director_id, "principal": principal, "allowed_directors": allowed}),
        ));
    }
    let lanes = cache.lanes(loam).await?;
    let lane = lanes
        .iter()
        .find(|lane| lane_sprint(lane) == sprint || lane_director_id(lane) == director_id);
    let key = lane.map(lane_records_key).unwrap_or_else(|| sprint.clone());
    let Some((view, record)) = cache.current_view(&key, loam).await? else {
        return Err(ToolError::not_found(
            "Director not found",
            json!({"director_id": director_id}),
        ));
    };
    Ok(json!({
        "provider": "theseus-director",
        "operation": "inspect",
        "director": view,
        "record": record,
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

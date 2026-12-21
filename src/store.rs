//! Native Spore Store tools for loam-mcp.
//!
//! These read the signed local Store service (`soil-store serve`) and expose
//! catalog, inventory, update plan, reviews, install/update and review-posting
//! operations as ordinary MCP tools. Reads are `mcp:read`; install and review
//! writes are `mcp:write`. The Store service remains the authority for package
//! verification and installation; this module never signs or unpacks packages.

use axum::http::HeaderMap;
use axum::response::Response;
use serde_json::{json, Value};

const TOOLS: [&str; 7] = [
    "store_catalog",
    "store_search",
    "store_installed",
    "store_plan",
    "store_reviews",
    "store_review_add",
    "store_install",
];

pub fn is_store_tool(name: &str) -> bool {
    TOOLS.contains(&name)
}

pub fn extra_tool_entries() -> Vec<(&'static str, &'static str, Value)> {
    vec![
        (
            "store_catalog",
            "List Spores in the signed Spore Store catalog, including available, installed and update states. Supports query, category, state and limit filters. Read-only.",
            json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Optional case-insensitive text filter over id, name, summary, description, publisher, categories and keywords."},
                    "category": {"type": "string", "description": "Optional exact category filter."},
                    "state": {"type": "string", "enum": ["any", "available", "installed", "update"], "description": "Filter by Store state; defaults to any."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 200, "description": "Maximum entries to return; defaults to 100."}
                },
                "additionalProperties": false
            }),
        ),
        (
            "store_search",
            "Search the signed Spore Store catalog with the Store service's own ranked search. Returns compact listing rows with state, digest, prose and artwork references. Read-only.",
            json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Search text; empty lists everything."},
                    "category": {"type": "string", "description": "Optional exact category filter."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 200, "description": "Maximum entries to return; defaults to 50."}
                },
                "additionalProperties": false
            }),
        ),
        (
            "store_installed",
            "List Spores currently installed on this host according to the Store inventory, including those with an update waiting. Read-only.",
            json!({
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Optional case-insensitive filter over id, name and summary."},
                    "state": {"type": "string", "enum": ["any", "installed", "update"], "description": "Filter installed inventory by state; defaults to any."},
                    "limit": {"type": "integer", "minimum": 1, "maximum": 200, "description": "Maximum entries to return; defaults to 100."}
                },
                "additionalProperties": false
            }),
        ),
        (
            "store_plan",
            "Show the Store's classified update plan for installed Spores: pending updates with live/restart/consent/system/hold classes and reasons, current Spores, and yanked installed Spores. Read-only.",
            json!({
                "type": "object",
                "properties": {
                    "class": {"type": "string", "enum": ["live", "restart", "consent", "system", "hold"], "description": "Optional update class filter."}
                },
                "additionalProperties": false
            }),
        ),
        (
            "store_reviews",
            "Read ratings and comments bound to one Spore build digest. Pass either an installed/catalog Spore id or an explicit 64-hex digest. Read-only.",
            json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Spore id (resolved to its current catalog digest) when digest is omitted."},
                    "digest": {"type": "string", "description": "Explicit package digest (64 hex characters) to inspect."}
                },
                "additionalProperties": false
            }),
        ),
        (
            "store_review_add",
            "Post or edit a rating/comment for one Spore build. The review is bound to the package digest and attributed to the calling Mycelium principal handle. Requires mcp:write.",
            json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Spore id to review (resolved to its current catalog digest)."},
                    "digest": {"type": "string", "description": "Explicit package digest to review; overrides id resolution."},
                    "rating": {"type": "integer", "minimum": 1, "maximum": 5, "description": "Rating from 1 to 5 stars."},
                    "body": {"type": "string", "maxLength": 4000, "description": "Optional comment body."}
                },
                "required": ["rating"],
                "additionalProperties": false
            }),
        ),
        (
            "store_install",
            "Install or update one Spore by id from the signed Store through the host's soil install authority. The Store verifies the signed index and package tar; this tool does not bypass verification. Requires mcp:write.",
            json!({
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Spore id to install or update from the signed Store catalog."}
                },
                "required": ["id"],
                "additionalProperties": false
            }),
        ),
    ]
}

pub async fn call(
    app: &crate::App,
    headers: &HeaderMap,
    request: &Value,
    request_id: &Value,
    name: &str,
) -> Response {
    if let Err(response) = crate::authorize_local(headers, name) {
        return response;
    }
    let args = request
        .get("params")
        .and_then(|params| params.get("arguments"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let result = match name {
        "store_catalog" => store_catalog(app, &args).await,
        "store_search" => store_search(app, &args).await,
        "store_installed" => store_installed(app, &args).await,
        "store_plan" => store_plan(app, &args).await,
        "store_reviews" => store_reviews(app, &args).await,
        "store_review_add" => store_review_add(app, headers, &args).await,
        "store_install" => store_install(app, &args).await,
        _ => Err(format!("unknown store tool {name}")),
    };
    match result {
        Ok(value) => crate::tool_value_response(request_id, value),
        Err(message) => crate::tool_error_response(request_id, &message),
    }
}

async fn request_json(
    app: &crate::App,
    headers: Option<&HeaderMap>,
    method: &str,
    path: &str,
    body: Option<Value>,
) -> Result<Value, String> {
    let url = format!("{}{}", app.cfg.store_url.trim_end_matches('/'), path);
    let mut request = match method {
        "POST" => app.http.post(&url),
        _ => app.http.get(&url),
    };
    if let Some(headers) = headers {
        if let Some(principal) = headers
            .get("x-mycelium-principal")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            request = request.header("x-mycelium-principal", principal);
        }
    }
    if let Some(body) = body {
        request = request.json(&body);
    }
    let response = request
        .send()
        .await
        .map_err(|error| format!("store request {path} failed: {error}"))?;
    let status = response.status();
    let text = response
        .text()
        .await
        .map_err(|error| format!("store response {path}: {error}"))?;
    if !status.is_success() {
        return Err(format!(
            "store {path} returned {status}: {}",
            text.trim().chars().take(800).collect::<String>()
        ));
    }
    serde_json::from_str(&text)
        .map_err(|error| format!("store {path} returned invalid JSON: {error}"))
}

fn compact_entry(entry: &Value) -> Value {
    let doc = entry.get("document").unwrap_or(&Value::Null);
    let field = |key: &str| {
        doc.get(key)
            .or_else(|| entry.get(key))
            .cloned()
            .unwrap_or(Value::Null)
    };
    json!({
        "id": entry.get("id").cloned().unwrap_or(Value::Null),
        "name": field("name"),
        "version": entry.get("version").cloned().unwrap_or(Value::Null),
        "state": entry.get("state").cloned().unwrap_or(Value::Null),
        "installed_version": entry.get("installed_version").cloned().unwrap_or(Value::Null),
        "digest": entry.get("digest").cloned().unwrap_or(Value::Null),
        "package": entry.get("package").cloned().unwrap_or(Value::Null),
        "listing": entry.get("listing").cloned().unwrap_or(Value::Null),
        "publisher": entry.get("publisher").cloned().unwrap_or(Value::Null),
        "summary": field("summary"),
        "description": field("description"),
        "license": field("license"),
        "homepage": field("homepage"),
        "categories": field("categories"),
        "keywords": field("keywords"),
        "icon": field("icon"),
        "screenshots": field("screenshots"),
        "grants": field("grants"),
        "system": field("system"),
        "devices": field("devices"),
    })
}

fn matches_query(row: &Value, query: &str) -> bool {
    if query.is_empty() {
        return true;
    }
    let mut hay = String::new();
    for key in [
        "id",
        "name",
        "version",
        "summary",
        "description",
        "publisher",
        "license",
        "digest",
    ] {
        if let Some(value) = row.get(key).and_then(Value::as_str) {
            hay.push_str(&value.to_lowercase());
            hay.push(' ');
        }
    }
    for key in ["categories", "keywords", "grants"] {
        if let Some(values) = row.get(key).and_then(Value::as_array) {
            for value in values {
                if let Some(value) = value.as_str() {
                    hay.push_str(&value.to_lowercase());
                    hay.push(' ');
                }
            }
        }
    }
    query
        .split_whitespace()
        .all(|word| hay.contains(&word.to_lowercase()))
}

fn state_rank(row: &Value) -> u8 {
    match row.get("state").and_then(Value::as_str) {
        Some("update") => 0,
        Some("installed") => 1,
        _ => 2,
    }
}

fn limit_of(args: &Value, default: usize) -> usize {
    args.get("limit")
        .and_then(Value::as_u64)
        .map(|value| value as usize)
        .unwrap_or(default)
        .clamp(1, 200)
}

fn encode_query(value: &str) -> String {
    let mut out = String::new();
    for byte in value.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char);
            }
            _ => out.push_str(&format!("%{byte:02X}")),
        }
    }
    out
}

async fn store_catalog(app: &crate::App, args: &Value) -> Result<Value, String> {
    let catalog = request_json(app, None, "GET", "/api/catalog", None).await?;
    let source = catalog.get("source").cloned().unwrap_or(Value::Null);
    let entries = catalog
        .get("entries")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let query = args
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let category = args
        .get("category")
        .and_then(Value::as_str)
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty());
    let state = args
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("any")
        .trim()
        .to_lowercase();
    let limit = limit_of(args, 100);

    let mut rows: Vec<Value> = entries
        .iter()
        .map(compact_entry)
        .filter(|row| {
            if state != "any" && row.get("state").and_then(Value::as_str) != Some(state.as_str()) {
                return false;
            }
            if let Some(category) = category.as_ref() {
                let present =
                    row.get("categories")
                        .and_then(Value::as_array)
                        .is_some_and(|values| {
                            values
                                .iter()
                                .filter_map(Value::as_str)
                                .any(|value| value.eq_ignore_ascii_case(category))
                        });
                if !present {
                    return false;
                }
            }
            matches_query(row, &query)
        })
        .collect();
    let total = rows.len();
    rows.sort_by(|left, right| {
        state_rank(left).cmp(&state_rank(right)).then_with(|| {
            left.get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .cmp(right.get("name").and_then(Value::as_str).unwrap_or(""))
        })
    });
    rows.truncate(limit);
    Ok(json!({
        "store": source,
        "total": total,
        "count": rows.len(),
        "entries": rows,
    }))
}

async fn store_search(app: &crate::App, args: &Value) -> Result<Value, String> {
    let query = args.get("query").and_then(Value::as_str).unwrap_or("");
    let category = args
        .get("category")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let mut path = format!("/api/search?q={}", encode_query(query));
    if let Some(category) = category {
        path.push_str(&format!("&category={}", encode_query(category)));
    }
    let data = request_json(app, None, "GET", &path, None).await?;
    let limit = limit_of(args, 50);
    let mut entries: Vec<Value> = data
        .get("entries")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .iter()
        .map(compact_entry)
        .collect();
    let total = entries.len();
    entries.truncate(limit);
    Ok(json!({
        "query": query,
        "category": category,
        "total": total,
        "count": entries.len(),
        "entries": entries,
    }))
}

async fn store_installed(app: &crate::App, args: &Value) -> Result<Value, String> {
    let data = request_json(app, None, "GET", "/api/apps", None).await?;
    let query = args
        .get("query")
        .and_then(Value::as_str)
        .unwrap_or("")
        .trim()
        .to_lowercase();
    let state = args
        .get("state")
        .and_then(Value::as_str)
        .unwrap_or("any")
        .trim()
        .to_lowercase();
    let limit = limit_of(args, 100);
    let mut rows: Vec<Value> = data
        .get("apps")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter(|row| {
            let row_state = row.get("state").and_then(Value::as_str).unwrap_or("");
            matches!(row_state, "installed" | "update")
                && (state == "any" || row_state == state)
                && matches_query(&compact_entry(row), &query)
        })
        .map(|row| compact_entry(&row))
        .collect();
    let total = rows.len();
    rows.sort_by(|left, right| {
        state_rank(left).cmp(&state_rank(right)).then_with(|| {
            left.get("name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .cmp(right.get("name").and_then(Value::as_str).unwrap_or(""))
        })
    });
    rows.truncate(limit);
    Ok(json!({
        "source": data.get("source").cloned().unwrap_or(Value::Null),
        "total": total,
        "count": rows.len(),
        "apps": rows,
    }))
}

async fn store_plan(app: &crate::App, args: &Value) -> Result<Value, String> {
    let data = request_json(app, None, "GET", "/api/plan", None).await?;
    let class = args
        .get("class")
        .and_then(Value::as_str)
        .map(|value| value.trim().to_lowercase())
        .filter(|value| !value.is_empty());
    let all = data
        .get("updates")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    let updates: Vec<Value> = all
        .iter()
        .filter(|row| {
            class.as_ref().is_none_or(|class| {
                row.get("class").and_then(Value::as_str) == Some(class.as_str())
            })
        })
        .cloned()
        .collect();
    Ok(json!({
        "updates": updates,
        "total_updates": all.len(),
        "displayed_updates": updates.len(),
        "current": data.get("current").cloned().unwrap_or(json!([])),
        "yanked": data.get("yanked").cloned().unwrap_or(json!([])),
    }))
}

async fn resolve_digest(app: &crate::App, args: &Value) -> Result<String, String> {
    if let Some(digest) = args
        .get("digest")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return Ok(digest.to_owned());
    }
    let Some(id) = args
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    else {
        return Err("either id or digest is required".into());
    };
    let catalog = request_json(app, None, "GET", "/api/catalog", None).await?;
    catalog
        .get("entries")
        .and_then(Value::as_array)
        .and_then(|entries| {
            entries
                .iter()
                .find(|entry| entry.get("id").and_then(Value::as_str) == Some(id))
        })
        .and_then(|entry| entry.get("digest").and_then(Value::as_str))
        .map(str::to_owned)
        .ok_or_else(|| format!("{id} is not in the Store catalog"))
}

async fn store_reviews(app: &crate::App, args: &Value) -> Result<Value, String> {
    let digest = resolve_digest(app, args).await?;
    request_json(
        app,
        None,
        "GET",
        &format!("/api/reviews?digest={}", encode_query(&digest)),
        None,
    )
    .await
}

async fn store_review_add(
    app: &crate::App,
    headers: &HeaderMap,
    args: &Value,
) -> Result<Value, String> {
    let digest = resolve_digest(app, args).await?;
    let rating = args
        .get("rating")
        .and_then(Value::as_u64)
        .ok_or_else(|| "rating must be an integer from 1 to 5".to_string())?;
    if !(1..=5).contains(&rating) {
        return Err("rating must be 1..=5".into());
    }
    let body = args.get("body").and_then(Value::as_str).unwrap_or("");
    if body.chars().count() > 4000 {
        return Err("review body is limited to 4000 characters".into());
    }
    let payload = json!({
        "digest": digest,
        "rating": rating,
        "body": body,
    });
    request_json(app, Some(headers), "POST", "/api/reviews", Some(payload)).await
}

async fn store_install(app: &crate::App, args: &Value) -> Result<Value, String> {
    let id = args
        .get("id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "id is required".to_string())?;
    let mut result =
        request_json(app, None, "POST", "/api/install", Some(json!({"id": id}))).await?;
    if let Some(stdout) = result.get("stdout").and_then(Value::as_str) {
        if let Ok(installed) = serde_json::from_str::<Value>(stdout) {
            if let Some(object) = result.as_object_mut() {
                object.insert("installed".into(), installed);
            }
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_rows_are_compact_and_searchable() {
        let row = compact_entry(&json!({
            "id": "dev.fungos.demo",
            "version": "0.1.0",
            "state": "available",
            "digest": "a".repeat(64),
            "document": {
                "name": "demo",
                "summary": "A tiny demo",
                "description": "Longer prose",
                "categories": ["system"],
                "keywords": ["store"],
                "icon": "ipfs://bafy"
            }
        }));
        assert_eq!(row["name"], "demo");
        assert_eq!(row["summary"], "A tiny demo");
        assert!(matches_query(&row, "tiny system"));
        assert!(!matches_query(&row, "metrics"));
    }

    #[test]
    fn query_encoding_is_stable() {
        assert_eq!(encode_query("hello world/1"), "hello%20world%2F1");
    }
}

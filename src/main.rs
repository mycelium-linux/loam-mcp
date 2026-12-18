mod config;
mod directors;
mod loam;
mod wit;

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use serde_json::{json, Value};
use tokio::sync::{Mutex, Semaphore, TryAcquireError};
use tracing::{info, warn};

use config::{Config, NativeMode};
use directors::DirectorCache;
use loam::LoamClient;

#[derive(Clone)]
struct Upstream {
    url: String,
    inflight: Arc<AtomicUsize>,
    failures: Arc<AtomicU64>,
    down_until: Arc<Mutex<Option<Instant>>>,
}

#[derive(Default)]
struct Metrics {
    requests: AtomicU64,
    errors: AtomicU64,
    native_director: AtomicU64,
    busy: AtomicU64,
    upstream_errors: AtomicU64,
    auth_checks: AtomicU64,
}

#[derive(Clone)]
struct AuthEntry {
    at: Instant,
    principal: String,
    tools: Vec<String>,
}

struct App {
    cfg: Config,
    http: reqwest::Client,
    upstreams: Vec<Upstream>,
    loam: LoamClient,
    director_cache: DirectorCache,
    control_sem: Arc<Semaphore>,
    data_sem: Arc<Semaphore>,
    data_permits: usize,
    image_lock: Arc<Mutex<()>>,
    auth_cache: Arc<Mutex<HashMap<u64, AuthEntry>>>,
    metrics: Arc<Metrics>,
    wit: Option<Arc<wit::WitCatalog>>,
    wit_families: std::collections::BTreeSet<String>,
    wit_cache: Arc<Mutex<HashMap<String, (Instant, Value)>>>,
}

type Shared = Arc<App>;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "loam_mcp_gateway=info".into()),
        )
        .init();

    let cfg = Config::from_env();
    let http = reqwest::Client::builder()
        .timeout(cfg.upstream_timeout)
        .pool_max_idle_per_host(64)
        // Retire pooled connections well before the Node connector's 65s
        // keepAliveTimeout so a proxied call never reuses a peer-closed socket.
        .pool_idle_timeout(Duration::from_secs(15))
        .tcp_keepalive(Duration::from_secs(30))
        .build()?;
    let upstreams = cfg
        .upstreams
        .iter()
        .map(|url| Upstream {
            url: url.clone(),
            inflight: Arc::new(AtomicUsize::new(0)),
            failures: Arc::new(AtomicU64::new(0)),
            down_until: Arc::new(Mutex::new(None)),
        })
        .collect::<Vec<_>>();
    let data_permits = cfg
        .max_concurrency
        .saturating_sub(cfg.control_reserve)
        .max(1);
    let wit_families = wit::enabled_families(&cfg.wit_families);
    let wit = if wit_families.is_empty() {
        None
    } else {
        match wit::WitCatalog::load(std::path::Path::new(&cfg.wit_dir)) {
            Ok(catalog) => {
                info!(tools = catalog.len(), dir = %cfg.wit_dir, "loaded WIT MCP projection catalog");
                Some(Arc::new(catalog))
            }
            Err(error) => {
                warn!(dir = %cfg.wit_dir, error = %format!("{error:#}"), "WIT projection catalog unavailable; using proxy only");
                None
            }
        }
    };
    let app = Arc::new(App {
        loam: LoamClient::new(cfg.socket.clone(), cfg.image.clone(), cfg.eval_timeout),
        director_cache: DirectorCache::new(cfg.director_cache),
        control_sem: Arc::new(Semaphore::new(cfg.max_concurrency)),
        data_sem: Arc::new(Semaphore::new(data_permits)),
        data_permits,
        image_lock: Arc::new(Mutex::new(())),
        auth_cache: Arc::new(Mutex::new(HashMap::new())),
        metrics: Arc::new(Metrics::default()),
        http,
        upstreams,
        cfg,
        wit,
        wit_families,
        wit_cache: Arc::new(Mutex::new(HashMap::new())),
    });

    let listen = app.cfg.listen.clone();
    let router = Router::new()
        .route("/mcp", post(mcp))
        .route("/health", get(health))
        .route("/healthz", get(health))
        .route("/metrics", get(metrics))
        .route("/readyz", get(health))
        .layer(DefaultBodyLimit::max(16 * 1024 * 1024))
        .with_state(app.clone());
    let listener = tokio::net::TcpListener::bind(&listen).await?;
    info!(%listen, native=?app.cfg.native, "loam mcp gateway listening");
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            signal.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

async fn mcp(State(app): State<Shared>, headers: HeaderMap, body: Bytes) -> Response {
    app.metrics.requests.fetch_add(1, Ordering::Relaxed);
    let request: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                rpc_error(Value::Null, -32700, "parse error", None, None),
            )
        }
    };
    let request_id = request.get("id").cloned().unwrap_or(Value::Null);
    let method = request.get("method").and_then(Value::as_str).unwrap_or("");
    let tool = request
        .get("params")
        .and_then(|params| params.get("name"))
        .and_then(Value::as_str);
    let control = tool.map(is_control_tool).unwrap_or(false);

    let permit = match acquire(app.clone(), control).await {
        Ok(permit) => permit,
        Err(_) => {
            app.metrics.busy.fetch_add(1, Ordering::Relaxed);
            return json_response(
                StatusCode::TOO_MANY_REQUESTS,
                rpc_error(
                    request_id,
                    -32011,
                    "gateway is at capacity",
                    Some(json!({"kind": "busy", "retryable": true, "control": control})),
                    Some("busy"),
                ),
            );
        }
    };

    let merge_catalog = method == "tools/list" && app.cfg.wit_catalog && app.wit.is_some();
    let replay_safe = method != "tools/call" || tool.map(is_replay_safe_tool).unwrap_or(false);
    let response = if method == "tools/call" {
        match tool {
            Some(name)
                if app.cfg.native == NativeMode::Directors && directors::is_native_read(name) =>
            {
                native_director(&app, &headers, &request, &request_id, name).await
            }
            Some(name) if loam_native_tool(name) => {
                native_loam(&app, &headers, &request, &request_id, name).await
            }
            Some(name) if wit_native_enabled(&app, name) => {
                native_wit(&app, &headers, &request, &request_id, name).await
            }
            _ => {
                let response = proxy(&app, &headers, &body, control, false, replay_safe).await;
                if tool
                    .map(|name| name.starts_with("directors_"))
                    .unwrap_or(false)
                {
                    app.director_cache.invalidate().await;
                }
                app.wit_cache.lock().await.clear();
                response
            }
        }
    } else {
        proxy(&app, &headers, &body, control, merge_catalog, replay_safe).await
    };
    drop(permit);
    response
}

async fn acquire(
    app: Shared,
    control: bool,
) -> Result<tokio::sync::OwnedSemaphorePermit, TryAcquireError> {
    let sem = if control {
        app.control_sem.clone()
    } else {
        app.data_sem.clone()
    };
    sem.try_acquire_owned()
}

fn wit_native_enabled(app: &App, name: &str) -> bool {
    let Some(catalog) = app.wit.as_ref() else {
        return false;
    };
    let Some(tool) = catalog.tool(name) else {
        return false;
    };
    app.wit_families.contains(&tool.family) && wit::soil_supports(name)
}

/// Tools the Rust ingress owns directly. Their catalog entry comes from WIT,
/// their authority is checked locally from the authenticated MCP headers, and
/// they never round-trip through the legacy Node connector.
fn loam_native_tool(name: &str) -> bool {
    matches!(name, "loam_images_list" | "loam_image_eval")
}

fn is_gateway_native_tool(name: &str) -> bool {
    loam_native_tool(name) || name == "tasks_move"
}

fn local_required_scope(name: &str) -> &'static str {
    match name {
        "tasks_move" | "loam_image_eval" => "mcp:tasks:write",
        _ => "mcp:read",
    }
}

fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
}

fn header_scopes_allow(headers: &HeaderMap, scope: &str) -> bool {
    header_str(headers, "x-mycelium-scopes")
        .split_whitespace()
        .any(|value| value == scope)
}

fn consent_operation_allow(consent: &Value, resource: &str, operations: &[&str]) -> bool {
    let Some(entries) = consent.as_array() else {
        return false;
    };
    entries.iter().any(|entry| {
        entry.get("resource").and_then(Value::as_str) == Some(resource)
            && entry
                .get("operations")
                .and_then(Value::as_array)
                .is_some_and(|values| {
                    values
                        .iter()
                        .filter_map(Value::as_str)
                        .any(|operation| operations.contains(&operation))
                })
    })
}

fn header_consent_allows(headers: &HeaderMap, tool: &str) -> bool {
    let raw = header_str(headers, "x-mycelium-consent").trim();
    if raw.is_empty() {
        return true;
    }
    let Ok(consent) = serde_json::from_str::<Value>(raw) else {
        return false;
    };
    match tool {
        // Existing tasks-write consent covered update/bulk before move was
        // projected; accepting that legacy grant avoids forcing re-consent for
        // an operation already inside the same write scope.
        "tasks_move" => consent_operation_allow(&consent, "tasks", &["move", "update", "bulk"]),
        "loam_images_list" => {
            consent_operation_allow(&consent, "vfs", &["list", "read"])
                || consent_operation_allow(&consent, "tasks", &["list"])
        }
        "loam_image_eval" => {
            consent_operation_allow(&consent, "vfs", &["write", "upload"])
                || consent_operation_allow(&consent, "tasks", &["update", "bulk"])
        }
        _ => false,
    }
}

fn local_tool_visible(headers: &HeaderMap, tool: &str) -> bool {
    !header_str(headers, "x-mycelium-principal").trim().is_empty()
        && header_scopes_allow(headers, local_required_scope(tool))
        && header_consent_allows(headers, tool)
}

fn authorize_local(headers: &HeaderMap, tool: &str) -> Result<AuthEntry, Response> {
    let principal = header_str(headers, "x-mycelium-principal").trim().to_string();
    if principal.is_empty() {
        return Err(json_response(
            StatusCode::UNAUTHORIZED,
            rpc_error(
                Value::Null,
                -32001,
                "authenticated principal is required",
                Some(json!({"tool": tool})),
                Some("unauthorized"),
            ),
        ));
    }
    if !header_scopes_allow(headers, local_required_scope(tool)) {
        return Err(json_response(
            StatusCode::OK,
            rpc_error(
                Value::Null,
                -32003,
                "OAuth scope does not cover this operation",
                Some(json!({"tool": tool, "required_scope": local_required_scope(tool)})),
                Some("authorization"),
            ),
        ));
    }
    if !header_consent_allows(headers, tool) {
        return Err(json_response(
            StatusCode::OK,
            rpc_error(
                Value::Null,
                -32003,
                "operation is not covered by the approved consent",
                Some(json!({"tool": tool, "principal": principal})),
                Some("authorization"),
            ),
        ));
    }
    Ok(AuthEntry {
        at: Instant::now(),
        principal,
        tools: vec![tool.to_string()],
    })
}

fn is_replay_safe_tool(name: &str) -> bool {
    matches!(
        name,
        "auth_whoami"
            | "tool_list"
            | "providers_list"
            | "agents_list"
            | "agents_get"
            | "agents_status"
            | "agents_transcript"
            | "agents_batch"
            | "agents_events"
            | "tasks_list"
            | "tasks_get"
            | "tasks_manifest"
            | "tasks_objective"
            | "loam_images_list"
            | "vfs_list"
            | "vfs_stat"
            | "vfs_read"
            | "vfs_search"
            | "vfs_get"
            | "docs_list"
            | "docs_read"
            | "sheets_read"
            | "desktops_list"
            | "sessions_list"
            | "sessions_search"
            | "sessions_transcript"
            | "spores_list"
            | "spores_inspect"
            | "directors_list"
            | "directors_get"
            | "directors_inspect"
            | "directors_capacity_state"
            | "directors_backlog_plan"
            | "directors_events"
    )
}

fn is_control_tool(name: &str) -> bool {
    name.starts_with("directors_")
        || name.starts_with("agents_")
        || name.starts_with("tasks_")
        || name.starts_with("capabilities_")
        || name == "tool_list"
        || name == "tool_call"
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

fn wit_context_env() -> Value {
    let keys = [
        ("principals", "MYCELIUM_MCP_PRINCIPALS"),
        ("desktops_dir", "MYCELIUM_MCP_DESKTOPS_DIR"),
        ("desktop_books", "MYCELIUM_MCP_DESKTOP_BOOKS"),
        ("default_desktop", "MYCELIUM_MCP_DEFAULT_DESKTOP"),
        ("vfs_bin", "MYCELIUM_VFS_BIN"),
        ("mb_bin", "MYCELIUM_MB_BIN"),
        ("mb_policy", "MYCELIUM_MB_POLICY"),
        ("tasks_lineage", "MYCELIUM_TASKS_LINEAGE"),
        ("task_projects", "MYCELIUM_MCP_TASK_PROJECTS"),
        ("projects", "MYCELIUM_MCP_PROJECTS"),
        ("default_principal", "MYCELIUM_MCP_DEFAULT_PRINCIPAL"),
        ("state_dir", "MYCELIUM_MCP_STATE"),
        ("docs_origin", "MYCELIUM_DOCS_ORIGIN"),
        ("docs_desktop", "MYCELIUM_MCP_DOCS_DESKTOP"),
        ("providers_dir", "MYCELIUM_MCP_PROVIDERS_DIR"),
    ];
    let mut env = serde_json::Map::new();
    if let Ok(home) = std::env::var("HOME") {
        env.insert("home".into(), json!(home));
    }
    for (key, name) in keys {
        if let Ok(value) = std::env::var(name) {
            env.insert(key.into(), json!(value));
        }
    }
    Value::Object(env)
}

fn wit_context(headers: &HeaderMap, auth: &AuthEntry, request_id: &Value) -> Value {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string()
    };
    json!({
        "principal": auth.principal,
        "request_id": request_id,
        "tenant": header("x-mycelium-tenant"),
        "headers": {
            "tenant": header("x-mycelium-tenant"),
            "scopes": header("x-mycelium-scopes"),
            "issuer": header("x-mycelium-issuer"),
            "subject": header("x-mycelium-subject"),
            "audience": header("x-mycelium-audience"),
            "client": header("x-mycelium-client"),
            "consent": header("x-mycelium-consent"),
            "roles": header("x-mycelium-roles"),
            "acting_for": header("x-mycelium-acting-for"),
            "has_delegation": !header("x-mycelium-delegation").is_empty(),
        },
        "env": wit_context_env(),
    })
}

fn tool_value_response(request_id: &Value, value: Value) -> Response {
    let content = value
        .get("mcp_content")
        .or_else(|| value.get("__content"))
        .and_then(Value::as_array)
        .cloned();
    if let Some(content) = content {
        let mut structured = value;
        if let Some(object) = structured.as_object_mut() {
            object.remove("mcp_content");
            object.remove("__content");
        }
        return json_response(
            StatusCode::OK,
            json!({
                "jsonrpc": "2.0",
                "id": request_id,
                "result": {
                    "content": content,
                    "structuredContent": structured,
                    "isError": false
                }
            }),
        );
    }
    let text = serde_json::to_string_pretty(&value).unwrap_or_default();
    json_response(
        StatusCode::OK,
        json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "content": [{"type": "text", "text": text}],
                "structuredContent": value,
                "isError": false
            }
        }),
    )
}

fn loam_error_response(request_id: &Value, tool: &str, error: loam::LoamError) -> Response {
    let status = match error {
        loam::LoamError::Timeout => StatusCode::GATEWAY_TIMEOUT,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    json_response(
        status,
        rpc_error(
            request_id.clone(),
            -32011,
            error.to_string(),
            Some(json!({
                "dependency": "loam",
                "kind": error.kind(),
                "retryable": error.retryable(),
                "tool": tool
            })),
            Some("dependency_unavailable"),
        ),
    )
}

async fn native_loam(
    app: &Shared,
    headers: &HeaderMap,
    request: &Value,
    request_id: &Value,
    name: &str,
) -> Response {
    let args = request
        .get("params")
        .and_then(|params| params.get("arguments"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let auth = match authorize(app, headers, name).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    let _image = app.image_lock.lock().await;
    match name {
        "loam_images_list" => match app.loam.list_images().await {
            Ok(data) => {
                let images = data
                    .get("images")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_default();
                let include_stopped = args
                    .get("include_stopped")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let filtered = if include_stopped {
                    images
                } else {
                    images
                        .into_iter()
                        .filter(|image| {
                            image
                                .get("state")
                                .and_then(Value::as_str)
                                .is_none_or(|state| state != "stopped")
                        })
                        .collect()
                };
                let count = filtered.len();
                tool_value_response(
                    request_id,
                    json!({
                        "provider": "loam",
                        "origin": "agora-one",
                        "images": filtered,
                        "count": count,
                        "default_image": app.loam.image(),
                    }),
                )
            }
            Err(error) => loam_error_response(request_id, name, error),
        },
        "loam_image_eval" => {
            let source = args.get("source").and_then(Value::as_str).unwrap_or("").trim();
            if source.is_empty() || source.len() > 32 * 1024 {
                return json_response(
                    StatusCode::OK,
                    rpc_error(
                        request_id.clone(),
                        -32602,
                        "source must be 1..32768 bytes",
                        Some(json!({"tool": name})),
                        Some("invalid"),
                    ),
                );
            }
            let image = args
                .get("image")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| app.loam.image());
            if image.len() > 80 {
                return json_response(
                    StatusCode::OK,
                    rpc_error(
                        request_id.clone(),
                        -32602,
                        "image id is bounded to 80 bytes",
                        Some(json!({"tool": name})),
                        Some("invalid"),
                    ),
                );
            }
            let expected = args.get("expect_generation").and_then(Value::as_u64);
            match app
                .loam
                .eval_image(image, source, Some(&auth.principal), expected)
                .await
            {
                Ok(result) => tool_value_response(
                    request_id,
                    json!({
                        "provider": "loam",
                        "image": image,
                        "actor": auth.principal,
                        "result": result,
                    }),
                ),
                Err(error) => loam_error_response(request_id, name, error),
            }
        }
        _ => unreachable!("native loam tool list is closed"),
    }
}

async fn native_wit(
    app: &Shared,
    headers: &HeaderMap,
    request: &Value,
    request_id: &Value,
    name: &str,
) -> Response {
    let args = request
        .get("params")
        .and_then(|params| params.get("arguments"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let auth = match authorize(app, headers, name).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    let args_json = serde_json::to_string(&args).unwrap_or_else(|_| "{}".into());
    let cache_key = format!(
        "{:x}\0{}\0{}\0{}",
        header_hash(headers),
        auth.principal,
        name,
        args_json
    );
    {
        let cache = app.wit_cache.lock().await;
        if let Some((at, value)) = cache.get(&cache_key) {
            if at.elapsed() < app.cfg.wit_cache {
                app.metrics.native_director.fetch_add(1, Ordering::Relaxed);
                return tool_value_response(request_id, value.clone());
            }
        }
    }
    let ctx_json = serde_json::to_string(&wit_context(headers, &auth, request_id))
        .unwrap_or_else(|_| "{}".into());
    let source = format!(
        "(wit/call {} {} {})",
        soil_string(name),
        soil_string(&args_json),
        soil_string(&ctx_json)
    );
    let _image = app.image_lock.lock().await;
    let result = app.loam.eval(&source).await;
    match result {
        Ok(value) => {
            if let Some(error) = value.get("__mcp_error") {
                app.metrics.errors.fetch_add(1, Ordering::Relaxed);
                let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32004);
                let message = error
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("native WIT tool failed");
                let kind = error.get("kind").and_then(Value::as_str);
                let data = error.get("data").cloned().unwrap_or(Value::Null);
                let status = match kind {
                    Some("busy") => StatusCode::TOO_MANY_REQUESTS,
                    Some("timeout") => StatusCode::GATEWAY_TIMEOUT,
                    Some("dependency_unavailable") => StatusCode::SERVICE_UNAVAILABLE,
                    _ => StatusCode::OK,
                };
                let data = if data.is_null() { None } else { Some(data) };
                let rpc_kind = if matches!(
                    kind,
                    Some("busy" | "timeout" | "dependency_unavailable" | "overloaded")
                ) {
                    kind
                } else {
                    None
                };
                return json_response(
                    status,
                    rpc_error(request_id.clone(), code, message, data, rpc_kind),
                );
            }
            app.metrics.native_director.fetch_add(1, Ordering::Relaxed);
            app.wit_cache
                .lock()
                .await
                .insert(cache_key, (Instant::now(), value.clone()));
            tool_value_response(request_id, value)
        }
        Err(error) => {
            app.metrics.errors.fetch_add(1, Ordering::Relaxed);
            let retryable = error.retryable();
            let status = match error {
                loam::LoamError::Timeout => StatusCode::GATEWAY_TIMEOUT,
                _ => StatusCode::SERVICE_UNAVAILABLE,
            };
            json_response(
                status,
                rpc_error(
                    request_id.clone(),
                    -32011,
                    error.to_string(),
                    Some(json!({
                        "dependency": "loam",
                        "kind": error.kind(),
                        "retryable": retryable,
                        "tool": name
                    })),
                    Some("dependency_unavailable"),
                ),
            )
        }
    }
}

async fn native_director(
    app: &Shared,
    headers: &HeaderMap,
    request: &Value,
    request_id: &Value,
    name: &str,
) -> Response {
    let args = request
        .get("params")
        .and_then(|params| params.get("arguments"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let auth = match authorize(app, headers, name).await {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    let allowed = directors::allowed_directors(&app.cfg.principals_json, &auth.principal);
    // The image protocol serializes one evaluation at a time. Keep that truth
    // explicit instead of letting callers interleave writes on one stdin.
    let _image = app.image_lock.lock().await;
    let result = match name {
        "directors_list" => {
            directors::directors_list(
                &args,
                &auth.principal,
                &allowed,
                &app.loam,
                &app.director_cache,
            )
            .await
        }
        "directors_get" => {
            directors::directors_get(
                &args,
                &auth.principal,
                &allowed,
                &app.loam,
                &app.director_cache,
            )
            .await
        }
        "directors_inspect" => {
            directors::directors_inspect(
                &args,
                &auth.principal,
                &allowed,
                &app.loam,
                &app.director_cache,
            )
            .await
        }
        _ => unreachable!("native read list is closed"),
    };
    match result {
        Ok(value) => {
            app.metrics.native_director.fetch_add(1, Ordering::Relaxed);
            let text = serde_json::to_string_pretty(&value).unwrap_or_default();
            json_response(
                StatusCode::OK,
                json!({
                    "jsonrpc": "2.0",
                    "id": request_id,
                    "result": {
                        "content": [{"type": "text", "text": text}],
                        "structuredContent": value,
                        "isError": false
                    }
                }),
            )
        }
        Err(error) => {
            app.metrics.errors.fetch_add(1, Ordering::Relaxed);
            let status = match error.kind {
                "busy" => StatusCode::TOO_MANY_REQUESTS,
                "timeout" => StatusCode::GATEWAY_TIMEOUT,
                "dependency_unavailable" => StatusCode::SERVICE_UNAVAILABLE,
                _ => StatusCode::OK,
            };
            // The connector only attaches `kind`/`retryable` to capacity and
            // dependency failures. Authorization and validation errors keep
            // their exact data shape so clients see parity.
            let operational = matches!(
                error.kind,
                "busy" | "timeout" | "dependency_unavailable" | "overloaded"
            );
            let data = if operational {
                match error.data {
                    Value::Null => json!({"kind": error.kind, "retryable": error.retryable}),
                    Value::Object(mut map) => {
                        map.insert("kind".into(), json!(error.kind));
                        map.insert("retryable".into(), json!(error.retryable));
                        Value::Object(map)
                    }
                    other => {
                        json!({"kind": error.kind, "retryable": error.retryable, "detail": other})
                    }
                }
            } else {
                error.data
            };
            json_response(
                status,
                rpc_error(
                    request_id.clone(),
                    error.code,
                    error.message,
                    Some(data),
                    Some(error.kind),
                ),
            )
        }
    }
}

async fn authorize(app: &Shared, headers: &HeaderMap, tool: &str) -> Result<AuthEntry, Response> {
    if is_gateway_native_tool(tool) {
        return authorize_local(headers, tool);
    }
    let key = header_hash(headers);
    {
        let cache = app.auth_cache.lock().await;
        if let Some(entry) = cache.get(&key) {
            if entry.at.elapsed() < app.cfg.auth_cache
                && entry.tools.iter().any(|name| name == tool)
            {
                return Ok(entry.clone());
            }
        }
    }
    app.metrics.auth_checks.fetch_add(1, Ordering::Relaxed);
    let body = json!({
        "jsonrpc": "2.0",
        "id": "gateway-auth",
        "method": "tools/call",
        "params": {
            "name": "tool_list",
            "arguments": {"query": "", "limit": 100}
        }
    });
    let upstream = choose_upstream(app);
    let mut builder = app.http.post(format!("{}/mcp", upstream.url)).json(&body);
    builder = forward_headers(builder, headers);
    let response = match builder.send().await {
        Ok(response) => response,
        Err(error) => {
            app.metrics.upstream_errors.fetch_add(1, Ordering::Relaxed);
            return Err(json_response(
                StatusCode::SERVICE_UNAVAILABLE,
                rpc_error(
                    Value::Null,
                    -32011,
                    format!("authorization upstream unavailable: {error}"),
                    Some(json!({"kind": "dependency_unavailable", "retryable": true})),
                    Some("dependency_unavailable"),
                ),
            ));
        }
    };
    let status = response.status();
    let value: Value = match response.json().await {
        Ok(value) => value,
        Err(error) => {
            return Err(json_response(
                StatusCode::BAD_GATEWAY,
                rpc_error(
                    Value::Null,
                    -32002,
                    format!("authorization upstream returned invalid JSON: {error}"),
                    None,
                    Some("bad_gateway"),
                ),
            ))
        }
    };
    if !status.is_success() {
        return Err(json_response(status, value));
    }
    let structured = value
        .get("result")
        .and_then(|result| result.get("structuredContent"))
        .cloned()
        .unwrap_or(Value::Null);
    let principal = structured
        .get("principal")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    if principal.is_empty() {
        return Err(json_response(
            StatusCode::UNAUTHORIZED,
            rpc_error(
                Value::Null,
                -32001,
                "authorization upstream did not return a principal",
                None,
                Some("unauthorized"),
            ),
        ));
    }
    let tools = structured
        .get("tools")
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.get("name").and_then(Value::as_str))
                .map(str::to_string)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    if !tools.iter().any(|name| name == tool) {
        return Err(json_response(
            StatusCode::OK,
            rpc_error(
                Value::Null,
                -32003,
                "operation is not visible to the current principal, consent, Desktop or scope",
                Some(json!({"tool": tool, "principal": principal})),
                Some("authorization"),
            ),
        ));
    }
    let entry = AuthEntry {
        at: Instant::now(),
        principal,
        tools,
    };
    app.auth_cache.lock().await.insert(key, entry.clone());
    Ok(entry)
}

fn header_hash(headers: &HeaderMap) -> u64 {
    let mut hasher = DefaultHasher::new();
    for name in [
        "authorization",
        "x-mycelium-delegation",
        "x-mycelium-principal",
        "x-mycelium-scopes",
        "x-mycelium-consent",
        "x-mycelium-roles",
        "x-mycelium-acting-for",
        "x-mycelium-tenant",
        "x-mycelium-issuer",
        "x-mycelium-subject",
        "x-mycelium-audience",
        "x-mycelium-client",
    ] {
        name.hash(&mut hasher);
        if let Some(value) = headers.get(name) {
            value.as_bytes().hash(&mut hasher);
        }
    }
    hasher.finish()
}

fn forward_headers(
    mut builder: reqwest::RequestBuilder,
    headers: &HeaderMap,
) -> reqwest::RequestBuilder {
    for (name, value) in headers.iter() {
        let name_str = name.as_str();
        let forward = matches!(
            name_str,
            "authorization"
                | "content-type"
                | "accept"
                | "x-request-id"
                | "mcp-session-id"
                | "x-mycelium-delegation"
                | "x-mycelium-principal"
                | "x-mycelium-scopes"
                | "x-mycelium-consent"
                | "x-mycelium-roles"
                | "x-mycelium-acting-for"
                | "x-mycelium-tenant"
                | "x-mycelium-issuer"
                | "x-mycelium-subject"
                | "x-mycelium-audience"
                | "x-mycelium-client"
        );
        if forward {
            if let Ok(value) = HeaderValue::from_bytes(value.as_bytes()) {
                builder = builder.header(name_str, value);
            }
        }
    }
    builder
}

fn choose_upstream(app: &Shared) -> Upstream {
    let now = Instant::now();
    let mut best: Option<(usize, &Upstream)> = None;
    for upstream in &app.upstreams {
        // `try_lock` is enough for a read-only health hint; a contended lock
        // must not turn routing into a queue.
        let down = upstream
            .down_until
            .try_lock()
            .ok()
            .and_then(|guard| *guard)
            .map(|until| until > now)
            .unwrap_or(false);
        let inflight = upstream.inflight.load(Ordering::Relaxed);
        let score = inflight + if down { 10_000 } else { 0 };
        if best.map(|(current, _)| score < current).unwrap_or(true) {
            best = Some((score, upstream));
        }
    }
    best.map(|(_, upstream)| upstream.clone())
        .unwrap_or_else(|| app.upstreams[0].clone())
}

fn merge_wit_catalog(app: &Shared, headers: &HeaderMap, bytes: &Bytes) -> Vec<u8> {
    let Some(catalog) = app.wit.as_ref() else {
        return bytes.to_vec();
    };
    let Ok(mut value) = serde_json::from_slice::<Value>(bytes) else {
        return bytes.to_vec();
    };
    let Some(tools) = value
        .get_mut("result")
        .and_then(|result| result.get_mut("tools"))
        .and_then(Value::as_array_mut)
    else {
        return bytes.to_vec();
    };
    let mut present = HashSet::new();
    for slot in tools.iter_mut() {
        let Some(name) = slot.get("name").and_then(Value::as_str).map(str::to_string) else {
            continue;
        };
        present.insert(name.clone());
        let Some(tool) = catalog.tool(&name) else {
            continue;
        };
        if app.wit_families.contains(&tool.family) {
            *slot = wit::tool_entry(tool);
        }
    }
    // Project gateway-owned WIT tools that the legacy upstream omits (for
    // example tasks_move when an old consent lacks the move operation, and the
    // Loam image list/eval tools which never lived in the Node connector).
    for tool in catalog.tools() {
        if !app.wit_families.contains(&tool.family)
            || present.contains(&tool.name)
            || !is_gateway_native_tool(&tool.name)
            || !local_tool_visible(headers, &tool.name)
        {
            continue;
        }
        tools.push(wit::tool_entry(tool));
        present.insert(tool.name.clone());
    }
    serde_json::to_vec(&value).unwrap_or_else(|_| bytes.to_vec())
}

async fn proxy(
    app: &Shared,
    headers: &HeaderMap,
    body: &Bytes,
    control: bool,
    merge_catalog: bool,
    replay_safe: bool,
) -> Response {
    let upstream = choose_upstream(app);
    upstream.inflight.fetch_add(1, Ordering::Relaxed);
    let mut attempt = 0;
    let result = loop {
        attempt += 1;
        let mut builder = app
            .http
            .post(format!("{}/mcp", upstream.url))
            .header("content-type", "application/json")
            .body(body.clone());
        builder = forward_headers(builder, headers);
        if attempt > 1 {
            builder = builder.header("connection", "close");
        }
        match builder.send().await {
            Ok(response) => break Ok(response),
            Err(error) if attempt == 1 && replay_safe => {
                warn!(upstream = %upstream.url, %error, "upstream proxy send failed; retrying once on a fresh connection");
                continue;
            }
            Err(error) => break Err(error),
        }
    };
    upstream.inflight.fetch_sub(1, Ordering::Relaxed);
    match result {
        Ok(response) => {
            let status = response.status();
            let response_headers = response.headers().clone();
            let bytes = match response.bytes().await {
                Ok(bytes) => {
                    if merge_catalog && status.is_success() {
                        Bytes::from(merge_wit_catalog(app, headers, &bytes))
                    } else {
                        bytes
                    }
                }
                Err(error) => {
                    app.metrics.upstream_errors.fetch_add(1, Ordering::Relaxed);
                    return json_response(
                        StatusCode::BAD_GATEWAY,
                        rpc_error(
                            Value::Null,
                            -32002,
                            format!("upstream body failed: {error}"),
                            Some(json!({"kind": "dependency_unavailable", "retryable": true})),
                            Some("dependency_unavailable"),
                        ),
                    );
                }
            };
            if status.is_server_error() || status == StatusCode::TOO_MANY_REQUESTS {
                app.metrics.upstream_errors.fetch_add(1, Ordering::Relaxed);
                if status.is_server_error() {
                    upstream.failures.fetch_add(1, Ordering::Relaxed);
                    *upstream.down_until.lock().await =
                        Some(Instant::now() + Duration::from_secs(2));
                }
            }
            let mut response = Response::new(axum::body::Body::from(bytes));
            *response.status_mut() = status;
            copy_header(&response_headers, response.headers_mut(), "content-type");
            copy_header(&response_headers, response.headers_mut(), "x-request-id");
            copy_header(&response_headers, response.headers_mut(), "mcp-session-id");
            copy_header(&response_headers, response.headers_mut(), "retry-after");
            response.headers_mut().insert(
                HeaderName::from_static("x-loam-gateway"),
                HeaderValue::from_static(if control { "control" } else { "data" }),
            );
            response
        }
        Err(error) => {
            app.metrics.upstream_errors.fetch_add(1, Ordering::Relaxed);
            upstream.failures.fetch_add(1, Ordering::Relaxed);
            *upstream.down_until.lock().await = Some(Instant::now() + Duration::from_secs(2));
            warn!(upstream = %upstream.url, %error, "upstream proxy failed");
            json_response(
                StatusCode::BAD_GATEWAY,
                rpc_error(
                    Value::Null,
                    -32011,
                    format!("upstream unavailable: {error}"),
                    Some(json!({
                        "kind": "dependency_unavailable",
                        "retryable": true,
                        "upstream": upstream.url
                    })),
                    Some("dependency_unavailable"),
                ),
            )
        }
    }
}

fn copy_header(from: &HeaderMap, to: &mut HeaderMap, name: &'static str) {
    if let Some(value) = from.get(name) {
        if let Ok(value) = HeaderValue::from_bytes(value.as_bytes()) {
            to.insert(HeaderName::from_static(name), value);
        }
    }
}

fn rpc_error(
    id: Value,
    code: i64,
    message: impl Into<String>,
    data: Option<Value>,
    kind: Option<&str>,
) -> Value {
    let mut error = json!({"code": code, "message": message.into()});
    if let Some(data) = data {
        error["data"] = data;
    } else if let Some(kind) = kind {
        error["data"] = json!({"kind": kind});
    }
    json!({"jsonrpc": "2.0", "id": id, "error": error})
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let body = serde_json::to_vec(&value).unwrap_or_else(|_| b"{}".to_vec());
    let mut response = Response::new(axum::body::Body::from(body));
    *response.status_mut() = status;
    response.headers_mut().insert(
        HeaderName::from_static("content-type"),
        HeaderValue::from_static("application/json"),
    );
    response.headers_mut().insert(
        HeaderName::from_static("access-control-allow-origin"),
        HeaderValue::from_static("*"),
    );
    response
}

async fn health(State(app): State<Shared>) -> Response {
    let upstreams = app
        .upstreams
        .iter()
        .map(|upstream| {
            json!({
                "url": upstream.url,
                "inflight": upstream.inflight.load(Ordering::Relaxed),
                "failures": upstream.failures.load(Ordering::Relaxed),
            })
        })
        .collect::<Vec<_>>();
    json_response(
        StatusCode::OK,
        json!({
            "ok": true,
            "ready": true,
            "service": "loam-mcp-gateway",
            "protocol": "2024-11-05",
            "native": match app.cfg.native {
                NativeMode::None => "none",
                NativeMode::Directors => "directors",
            },
            "wit": {
                "loaded": app.wit.is_some(),
                "tools": app.wit.as_ref().map(|catalog| catalog.len()).unwrap_or(0),
                "families": app.wit_families.iter().collect::<Vec<_>>(),
                "catalog": app.cfg.wit_catalog,
            },
            "image": app.cfg.image,
            "socket": app.cfg.socket,
            "capacity": {
                "control_limit": app.cfg.max_concurrency,
                "data_limit": app.data_permits,
                "data_available": app.data_sem.available_permits(),
                "control_available": app.control_sem.available_permits(),
            },
            "upstreams": upstreams,
            "metrics": {
                "requests": app.metrics.requests.load(Ordering::Relaxed),
                "errors": app.metrics.errors.load(Ordering::Relaxed),
                "native_director": app.metrics.native_director.load(Ordering::Relaxed),
                "busy": app.metrics.busy.load(Ordering::Relaxed),
                "upstream_errors": app.metrics.upstream_errors.load(Ordering::Relaxed),
            }
        }),
    )
}

async fn metrics(State(app): State<Shared>) -> Response {
    let body = format!(
        "# HELP loam_mcp_gateway_requests_total MCP HTTP requests seen by the gateway\n\
         # TYPE loam_mcp_gateway_requests_total counter\n\
         loam_mcp_gateway_requests_total {}\n\
         loam_mcp_gateway_errors_total {}\n\
         loam_mcp_gateway_native_director_total {}\n\
         loam_mcp_gateway_busy_total {}\n\
         loam_mcp_gateway_upstream_errors_total {}\n\
         loam_mcp_gateway_auth_checks_total {}\n",
        app.metrics.requests.load(Ordering::Relaxed),
        app.metrics.errors.load(Ordering::Relaxed),
        app.metrics.native_director.load(Ordering::Relaxed),
        app.metrics.busy.load(Ordering::Relaxed),
        app.metrics.upstream_errors.load(Ordering::Relaxed),
        app.metrics.auth_checks.load(Ordering::Relaxed),
    );
    let mut response = Response::new(axum::body::Body::from(body));
    response.headers_mut().insert(
        HeaderName::from_static("content-type"),
        HeaderValue::from_static("text/plain; version=0.0.4"),
    );
    response
}

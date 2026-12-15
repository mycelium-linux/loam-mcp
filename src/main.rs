mod config;
mod directors;
mod loam;

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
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
    let data_permits = cfg.max_concurrency.saturating_sub(cfg.control_reserve).max(1);
    let app = Arc::new(App {
        loam: LoamClient::new(
            cfg.socket.clone(),
            cfg.image.clone(),
            cfg.eval_timeout,
        ),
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
    });

    let listen = app.cfg.listen.clone();
    let router = Router::new()
        .route("/mcp", post(mcp))
        .route("/health", get(health))
        .route("/healthz", get(health))
        .route("/metrics", get(metrics))
        .route("/readyz", get(health))
        .layer(DefaultBodyLimit::max(2 * 1024 * 1024))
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

    let response = if method == "tools/call" {
        match tool {
            Some(name)
                if app.cfg.native == NativeMode::Directors && directors::is_native_read(name) =>
            {
                native_director(&app, &headers, &request, &request_id, name).await
            }
            _ => {
                let response = proxy(&app, &headers, &body, control).await;
                if tool.map(|name| name.starts_with("directors_")).unwrap_or(false) {
                    app.director_cache.invalidate().await;
                }
                response
            }
        }
    } else {
        proxy(&app, &headers, &body, control).await
    };
    drop(permit);
    response
}

async fn acquire(app: Shared, control: bool) -> Result<tokio::sync::OwnedSemaphorePermit, TryAcquireError> {
    let sem = if control {
        app.control_sem.clone()
    } else {
        app.data_sem.clone()
    };
    sem.try_acquire_owned()
}

fn is_control_tool(name: &str) -> bool {
    name.starts_with("directors_")
        || name.starts_with("agents_")
        || name.starts_with("tasks_")
        || name.starts_with("capabilities_")
        || name == "tool_list"
        || name == "tool_call"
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
            directors::directors_list(&args, &auth.principal, &allowed, &app.loam, &app.director_cache)
                .await
        }
        "directors_get" => {
            directors::directors_get(&args, &auth.principal, &allowed, &app.loam, &app.director_cache)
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
                    other => json!({"kind": error.kind, "retryable": error.retryable, "detail": other}),
                }
            } else {
                error.data
            };
            json_response(
                status,
                rpc_error(request_id.clone(), error.code, error.message, Some(data), Some(error.kind)),
            )
        }
    }
}

async fn authorize(app: &Shared, headers: &HeaderMap, tool: &str) -> Result<AuthEntry, Response> {
    let key = header_hash(headers);
    {
        let cache = app.auth_cache.lock().await;
        if let Some(entry) = cache.get(&key) {
            if entry.at.elapsed() < app.cfg.auth_cache && entry.tools.iter().any(|name| name == tool) {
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
            "arguments": {"query": tool_query(tool), "limit": 100}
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

fn tool_query(tool: &str) -> String {
    if let Some((prefix, _)) = tool.split_once('_') {
        prefix.to_string()
    } else {
        tool.to_string()
    }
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

async fn proxy(app: &Shared, headers: &HeaderMap, body: &Bytes, control: bool) -> Response {
    let upstream = choose_upstream(app);
    upstream.inflight.fetch_add(1, Ordering::Relaxed);
    let result = async {
        let mut builder = app
            .http
            .post(format!("{}/mcp", upstream.url))
            .header("content-type", "application/json")
            .body(body.clone());
        builder = forward_headers(builder, headers);
        builder.send().await
    }
    .await;
    upstream.inflight.fetch_sub(1, Ordering::Relaxed);
    match result {
        Ok(response) => {
            let status = response.status();
            let headers = response.headers().clone();
            let bytes = match response.bytes().await {
                Ok(bytes) => bytes,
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
                    *upstream.down_until.lock().await = Some(Instant::now() + Duration::from_secs(2));
                }
            }
            let mut response = Response::new(axum::body::Body::from(bytes));
            *response.status_mut() = status;
            copy_header(&headers, response.headers_mut(), "content-type");
            copy_header(&headers, response.headers_mut(), "x-request-id");
            copy_header(&headers, response.headers_mut(), "mcp-session-id");
            copy_header(&headers, response.headers_mut(), "retry-after");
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

fn copy_header(
    from: &HeaderMap,
    to: &mut HeaderMap,
    name: &'static str,
) {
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

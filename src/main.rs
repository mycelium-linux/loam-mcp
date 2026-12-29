mod config;
mod directors;
mod index;
mod load;
mod loam;
mod peers;
mod project_acl;
mod spores;
mod store;
mod swr;
mod vouch_cache;
mod wit;

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, OriginalUri, State};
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
use swr::{Swr, SwrMeta};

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
    auth_cache_hits: AtomicU64,
    auth_cache_stale: AtomicU64,
    auth_vouch_failures: AtomicU64,
}

#[derive(Clone)]
struct AuthEntry {
    at: Instant,
    principal: String,
    tools: Vec<String>,
}

#[derive(Clone, Default)]
struct ExternalCatalog {
    fetched_at: Option<Instant>,
    tools: Vec<Value>,
    routes: HashMap<String, ExternalRoute>,
}

#[derive(Clone, Debug)]
struct ExternalRoute {
    provider_id: String,
    url: String,
    upstream_name: String,
    allow_principals: Vec<String>,
    bearer_token_env: Option<String>,
    bearer_token_file: Option<String>,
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
    auth_cache: vouch_cache::VouchCache,
    metrics: Arc<Metrics>,
    wit: Option<Arc<wit::WitCatalog>>,
    wit_families: std::collections::BTreeSet<String>,
    wit_cache: Arc<Mutex<HashMap<String, (Instant, Value)>>>,
    // SWR singleflight slots (Lane A 2026-12-25): tools/list must never
    // serially re-aggregate providers / re-scan spores on the hot path.
    external_catalog: Swr<ExternalCatalog, String>,
    installed: Swr<spores::InstalledCatalog, String>,
    peers: Arc<peers::PeerRegistry>,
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
    let installed_catalog = if cfg.installed_wit_enabled {
        let roots: Vec<std::path::PathBuf> = cfg
            .installed_spore_roots
            .iter()
            .map(std::path::PathBuf::from)
            .collect();
        let catalog = spores::scan(&roots);
        info!(
            roots = ?cfg.installed_spore_roots,
            tools = catalog.tools.len(),
            packages = catalog.packages.len(),
            errors = catalog.errors.len(),
            "loaded installed Spore WIT projection catalog"
        );
        catalog
    } else {
        spores::InstalledCatalog::default()
    };
    let peer_registry = Arc::new(peers::PeerRegistry::new());
    let external_mcp_cache = cfg.external_mcp_cache;
    let installed_wit_cache = cfg.installed_wit_cache;
    let app = Arc::new(App {
        loam: LoamClient::new(cfg.socket.clone(), cfg.image.clone(), cfg.eval_timeout),
        director_cache: DirectorCache::new(cfg.director_cache),
        control_sem: Arc::new(Semaphore::new(cfg.max_concurrency)),
        data_sem: Arc::new(Semaphore::new(data_permits)),
        data_permits,
        auth_cache: vouch_cache::VouchCache::new(),
        metrics: Arc::new(Metrics::default()),
        http,
        upstreams,
        cfg,
        wit,
        wit_families,
        wit_cache: Arc::new(Mutex::new(HashMap::new())),
        external_catalog: Swr::new(
            external_mcp_cache,
            Duration::from_secs(300),
            Duration::from_secs(15),
        ),
        installed: Swr::seeded(
            installed_catalog,
            installed_wit_cache,
            Duration::from_secs(300),
            Duration::from_secs(15),
        ),
        peers: peer_registry,
    });
    app.peers.refresh(&app.http, &app.cfg).await;
    {
        let peer_cfg = app.cfg.clone();
        let peer_http = app.http.clone();
        let peer_registry = app.peers.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(peer_cfg.peer_refresh).await;
                peer_registry.refresh(&peer_http, &peer_cfg).await;
            }
        });
    }

    if std::env::var("MYCELIUM_MCP_LOCAL_TOKEN")
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false)
    {
        info!(
            principal = %std::env::var("MYCELIUM_MCP_LOCAL_PRINCIPAL").unwrap_or_default(),
            "static local key authentication enabled"
        );
    }
    let listen = app.cfg.listen.clone();
    let router = Router::new()
        .route("/mcp", post(mcp))
        .route("/health", get(health))
        .route("/healthz", get(health))
        .route("/metrics", get(metrics))
        .route("/readyz", get(health))
        .route(
            "/.well-known/oauth-protected-resource",
            get(oauth_protected_resource),
        )
        .route(
            "/.well-known/oauth-protected-resource/mcp",
            get(oauth_protected_resource),
        )
        .route(
            "/.well-known/oauth-authorization-server",
            get(oauth_authorization_server),
        )
        .route("/authorize", get(compat_authorize))
        .route("/token", post(compat_token))
        .route("/register", post(compat_register))
        .route("/revoke", post(compat_revoke))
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

async fn mcp(State(app): State<Shared>, headers: HeaderMap, mut body: Bytes) -> Response {
    app.metrics.requests.fetch_add(1, Ordering::Relaxed);
    let mut request: Value = match serde_json::from_slice(&body) {
        Ok(value) => value,
        Err(_) => {
            return json_response(
                StatusCode::BAD_REQUEST,
                rpc_error(Value::Null, -32700, "parse error", None, None),
            )
        }
    };
    let request_id = request.get("id").cloned().unwrap_or(Value::Null);
    // Owned so the projects_* pre-check can sanitize arguments in
    // place (and rebuild the forwarded body) below.
    let method_owned = request
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let method = method_owned.as_str();
    let tool_owned = request
        .get("params")
        .and_then(|params| params.get("name"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let tool = tool_owned.as_deref();
    let required_scope = if method == "tools/call" {
        tool.map(required_scope_for_tool).unwrap_or("mcp:read")
    } else {
        "mcp:read"
    };
    let incoming_headers = headers.clone();
    let mut headers = match authenticate_bearer(&app, &headers, &request_id, required_scope).await {
        Ok(headers) => headers,
        Err(response) => return response,
    };
    // Preserve the caller's bearer and internal federation markers for later
    // peer forwarding; local handlers keep using the synthesized identity headers.
    if let Some(value) = incoming_headers.get("authorization") {
        headers.insert(HeaderName::from_static("authorization"), value.clone());
    }
    for name in [
        "x-loam-local-catalog",
        "x-loam-federation-hop",
        "x-request-id",
        // Signed delegation is verified by the backend itself; preserving it
        // keeps backend authority on the signed claims, not synthetic headers.
        "x-mycelium-delegation",
    ] {
        if let Some(value) = incoming_headers.get(name) {
            headers.insert(HeaderName::from_static(name), value.clone());
        }
    }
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

    // Per-project ACL pre-check for VFS tools (governed principals).
    let vfs_args = request
        .get("params")
        .and_then(|params| params.get("arguments"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let (vfs_acl_ctx, vfs_acl_deny) = match (method, tool) {
        ("tools/call", Some(name)) => {
            vfs_acl_precheck(&app, &headers, &request_id, name, &vfs_args)
        }
        _ => (None, None),
    };
    if let Some(deny) = vfs_acl_deny {
        return enrich_error_response(deny, &headers, method, tool, &request_id).await;
    }
    // Per-project ACL pre-check for projects_* spore tools: desktop
    // authorization, role decide, override stripping, agent binding.
    // Runs before every dispatch route (dynamic/peer/external), and
    // the forwarded body is rebuilt from the sanitized request so a
    // peer gateway re-authorizes exactly what will execute.
    let (projects_acl_ctx, projects_acl_deny) = match (method, tool) {
        ("tools/call", Some(name))
            if project_acl::projects_tool_level(name).is_some() =>
        {
            match request
                .get_mut("params")
                .and_then(|params| params.get_mut("arguments"))
            {
                Some(args @ Value::Object(_)) => {
                    projects_acl_precheck(&app, &headers, &request_id, name, args)
                }
                _ => (
                    None,
                    Some(acl_deny_response(
                        &request_id,
                        name,
                        "acl-args-required",
                        "",
                    )),
                ),
            }
        }
        _ => (None, None),
    };
    if let Some(deny) = projects_acl_deny {
        return enrich_error_response(deny, &headers, method, tool, &request_id).await;
    }
    if method == "tools/call"
        && tool
            .map(|name| project_acl::projects_tool_level(name).is_some())
            .unwrap_or(false)
    {
        if let Ok(bytes) = serde_json::to_vec(&request) {
            body = Bytes::from(bytes);
        }
    }
    let response = match method {
        "initialize" => local_initialize(&request_id),
        "notifications/initialized" | "notifications/cancelled" => Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(axum::body::Body::empty())
            .unwrap(),
        "ping" => json_response(
            StatusCode::OK,
            json!({"jsonrpc":"2.0","id":request_id,"result":{}}),
        ),
        "tools/list" => local_tools_list(&app, &headers, &request_id).await,
        "resources/list" => local_resources_list(&headers, &request_id),
        "tools/call" => match tool {
            Some("auth_whoami") => native_whoami(&headers, &request_id),
            Some(name)
                if app.cfg.native == NativeMode::Directors && directors::is_native_read(name) =>
            {
                native_director(&app, &headers, &request, &request_id, name).await
            }
            Some(name) if app.cfg.loam_image_enabled && loam_native_tool(name) => {
                native_loam(&app, &headers, &request, &request_id, name).await
            }
            Some(name) if index_native_enabled(&app, name) => {
                native_index(&app, &headers, &request, &request_id, name).await
            }
            Some(name) if wit_native_enabled(&app, name) => {
                native_wit(&app, &headers, &request, &request_id, name).await
            }
            Some(name) if is_upstream_tool(name) => {
                upstream_tool_call(&app, &headers, &body, control, &request_id, name).await
            }
            Some(name) if store::is_store_tool(name) => {
                store::call(&app, &headers, &request, &request_id, name).await
            }
            Some(name) => {
                if let Some(response) =
                    dynamic_tool_call(&app, &headers, &request, &request_id, name).await
                {
                    response
                } else if local_external_tool_available(&app, name).await {
                    external_tool_call(&app, &headers, &request, &request_id, name).await
                } else if let Some(response) =
                    peer_tool_call(&app, &headers, &request_id, name, &body).await
                {
                    response
                } else {
                    external_tool_call(&app, &headers, &request, &request_id, name).await
                }
            }
            None => json_response(
                StatusCode::OK,
                rpc_error(
                    request_id.clone(),
                    -32602,
                    "tools/call requires params.name",
                    None,
                    Some("invalid"),
                ),
            ),
        },
        _ => json_response(
            StatusCode::OK,
            rpc_error(
                request_id.clone(),
                -32601,
                format!("unknown method: {method}"),
                None,
                Some("not_found"),
            ),
        ),
    };
    drop(permit);
    // VFS pull-through wraps every serving route (wit-native, dynamic,
    // peer, external, upstream Node backend): whichever replica served the
    // local miss, a peer gateway gets a wider lookup before a 404 returns.
    let response = match tool {
        Some(name) if method == "tools/call" && is_vfs_pullthrough_tool(name) => {
            vfs_pull_through(&app, &headers, &request, &request_id, name, &body, response).await
        }
        _ => response,
    };
    let response = match (&vfs_acl_ctx, tool) {
        (Some(ctx), Some(name)) if method == "tools/call" => {
            vfs_acl_postfilter(ctx, &request_id, name, response).await
        }
        _ => response,
    };
    let response = match (&projects_acl_ctx, tool) {
        (Some(ctx), Some(name))
            if method == "tools/call"
                && matches!(name, "projects_list_projects" | "projects_preview") =>
        {
            projects_acl_postfilter(ctx, &request_id, name, response).await
        }
        _ => response,
    };
    enrich_error_response(response, &headers, method, tool, &request_id).await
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

/// Index tools are native (src/index.rs reads the per-Desktop soil:index
/// SQLite read-only); catalog + family gate come from WIT like every other
/// Pattern A family, implementation does not go through the Soil image.
fn index_native_enabled(app: &App, name: &str) -> bool {
    index::is_index_tool(name) && app.wit_families.contains("index")
}

async fn native_index(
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
    let selected_desktops = header_str(headers, "x-mycelium-desktops")
        .split_whitespace()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    // SQLite reads are blocking; keep them off the async workers.
    let principals_json = app.cfg.principals_json.clone();
    let principal = auth.principal.clone();
    let tool = name.to_string();
    let result = tokio::task::spawn_blocking(move || {
        index::call(&tool, &args, &principal, &principals_json, &selected_desktops)
    })
    .await;
    match result {
        Ok(Ok(value)) => tool_value_response(request_id, value),
        Ok(Err(error)) => json_response(
            StatusCode::OK,
            rpc_error(
                request_id.clone(),
                error.code,
                error.message,
                Some(error.data),
                Some(error.kind),
            ),
        ),
        Err(join_error) => json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            rpc_error(
                request_id.clone(),
                -32011,
                format!("index handler failed: {join_error}"),
                None,
                Some("dependency_unavailable"),
            ),
        ),
    }
}

/// Tools implemented by the Node backend behind the gateway
/// (`LOAM_GATEWAY_UPSTREAM`). These must proxy verbatim; routing them to the
/// external/peer catalog made them "unknown or unsupported tool" after the
/// federation cutover even though the backend implements them.
fn is_upstream_tool(name: &str) -> bool {
    matches!(
        name,
        "directors_assign"
            | "directors_pause"
            | "directors_resume"
            | "directors_capacity"
            | "directors_send"
            | "directors_provision"
            | "directors_scale"
            | "agents_archive"
            | "agents_unarchive"
            | "agents_move"
            | "agents_rename"
            | "agents_pause"
            | "agents_resume"
            | "directors_archive"
            | "directors_unarchive"
            | "directors_move"
            | "directors_rename"
            | "directors_capacity_state"
            | "directors_backlog_plan"
            | "directors_events"
            | "directors_inference_get"
            | "directors_inference_plan"
            | "directors_inference_apply"
            | "directors_inference_rollback"
            | "directors_inference_probe"
            | "sessions_list"
            | "sessions_search"
            | "sessions_transcript"
            | "transcript_attachments"
            | "thread_transcript"
            | "marbles_lineage"
            | "capabilities_list"
            | "capabilities_get"
            | "capabilities_inventory"
            | "capabilities_evidence"
            | "spores_list"
            | "spores_inspect"
            | "spores_invoke"
            | "board_post"
            | "board_reply"
            | "board_read"
            | "board_search"
            | "board_projects"
    )
}

async fn upstream_tool_call(
    app: &Shared,
    headers: &HeaderMap,
    body: &Bytes,
    control: bool,
    request_id: &Value,
    name: &str,
) -> Response {
    if let Err(response) = authorize_local(headers, name) {
        return response;
    }
    proxy(
        app,
        headers,
        body,
        control,
        false,
        is_replay_safe_tool(name),
        request_id,
        Some(name),
    )
    .await
}

/// Tools the Rust ingress owns directly. Their catalog entry comes from WIT,
/// their authority is checked locally from the authenticated MCP headers, and
/// they never round-trip through the legacy Node connector.
fn loam_native_tool(name: &str) -> bool {
    matches!(
        name,
        "loam_images_list"
            | "loam_image_attach"
            | "loam_image_read"
            | "loam_image_edit"
            | "loam_image_eval"
            | "loam_image_plan"
            | "loam_image_start"
            | "loam_image_stop"
    )
}

fn is_gateway_native_tool(name: &str) -> bool {
    loam_native_tool(name) || index::is_index_tool(name) || name == "tasks_move"
}

fn tool_consent(name: &str) -> Option<(&'static str, &'static str, &'static str)> {
    match name {
        "auth_whoami" | "tool_list" | "tool_call" => Some(("identity", "whoami", "read")),
        "directors_list" => Some(("directors", "list", "read")),
        "directors_get" => Some(("directors", "get", "read")),
        "directors_inspect" => Some(("directors", "inspect", "read")),
        "directors_assign" => Some(("directors", "assign", "write")),
        "directors_pause" => Some(("directors", "pause", "write")),
        "directors_resume" => Some(("directors", "resume", "write")),
        "directors_capacity" => Some(("directors", "capacity", "write")),
        "directors_send" => Some(("directors", "send", "write")),
        "directors_provision" => Some(("directors", "provision", "write")),
        "directors_archive" => Some(("directors", "archive", "write")),
        "directors_unarchive" => Some(("directors", "unarchive", "write")),
        "directors_move" => Some(("directors", "move", "write")),
        "directors_rename" => Some(("directors", "rename", "write")),
        "agents_archive" => Some(("agents", "archive", "write")),
        "agents_unarchive" => Some(("agents", "unarchive", "write")),
        "agents_move" => Some(("agents", "move", "write")),
        "agents_rename" => Some(("agents", "rename", "write")),
        "agents_pause" => Some(("agents", "pause", "write")),
        "agents_resume" => Some(("agents", "resume", "write")),
        "directors_scale" => Some(("directors", "scale", "write")),
        "sessions_list" => Some(("sessions", "list", "read")),
        "sessions_search" => Some(("sessions", "search", "read")),
        "sessions_transcript" => Some(("sessions", "transcript", "read")),
        "transcript_attachments" => Some(("sessions", "attachments", "read")),
        "thread_transcript" => Some(("sessions", "thread", "read")),
        "marbles_lineage" => Some(("tasks", "lineage", "read")),
        "board_post" => Some(("board", "post", "write")),
        "board_reply" => Some(("board", "reply", "write")),
        "board_read" => Some(("board", "read", "read")),
        "board_search" => Some(("board", "search", "read")),
        "board_projects" => Some(("board", "projects", "read")),
        "capabilities_list" => Some(("capabilities", "list", "read")),
        "capabilities_get" => Some(("capabilities", "get", "read")),
        "capabilities_inventory" => Some(("capabilities", "inventory", "read")),
        "capabilities_evidence" => Some(("capabilities", "evidence", "read")),
        "spores_list" => Some(("spores", "list", "read")),
        "spores_inspect" => Some(("spores", "inspect", "read")),
        "spores_invoke" => Some(("spores", "invoke", "write")),
        "tasks_list" => Some(("tasks", "list", "read")),
        "tasks_get" => Some(("tasks", "get", "read")),
        "tasks_objective" => Some(("tasks", "objective", "read")),
        "tasks_manifest" => Some(("tasks", "manifest", "read")),
        "tasks_stats" => Some(("tasks", "stats", "read")),
        "tasks_create" => Some(("tasks", "create", "write")),
        "tasks_update" => Some(("tasks", "update", "write")),
        "tasks_move" => Some(("tasks", "move", "write")),
        "tasks_dependency" => Some(("tasks", "dependency", "write")),
        "tasks_claim" => Some(("tasks", "claim", "write")),
        "tasks_propose" => Some(("tasks", "propose", "write")),
        "tasks_bulk" => Some(("tasks", "bulk", "write")),
        "tasks_close" => Some(("tasks", "close", "sensitive")),
        "agents_dispatch" => Some(("agents", "dispatch", "read")),
        "agents_list" => Some(("agents", "list", "read")),
        "agents_get" => Some(("agents", "get", "read")),
        "agents_create" | "agents_create_native" => Some(("agents", "create", "write")),
        "agents_status" => Some(("agents", "status", "read")),
        "agents_batch" => Some(("agents", "batch", "read")),
        "agents_send" => Some(("agents", "send", "write")),
        "agents_transcript" => Some(("agents", "transcript", "read")),
        "agents_interrupt" => Some(("agents", "interrupt", "write")),
        "agents_events" => Some(("agents", "events", "read")),
        "vfs_list" => Some(("vfs", "list", "read")),
        "vfs_stat" => Some(("vfs", "stat", "read")),
        "vfs_read" => Some(("vfs", "read", "read")),
        "vfs_get" => Some(("vfs", "get", "read")),
        "vfs_search" => Some(("vfs", "search", "read")),
        "vfs_mkdir" => Some(("vfs", "mkdir", "write")),
        "vfs_write" => Some(("vfs", "write", "write")),
        "vfs_upload"
        | "vfs_upload_begin"
        | "vfs_upload_chunk"
        | "vfs_upload_status"
        | "vfs_upload_finalize"
        | "vfs_upload_abort" => Some(("vfs", "upload", "write")),
        "vfs_history" | "vfs_diff" => Some(("vfs", "read", "read")),
        "vfs_restore" => Some(("vfs", "write", "write")),
        "media_recent" => Some(("media", "recent", "read")),
        "media_stage" => Some(("media", "stage", "write")),
        "media_pin" => Some(("media", "pin", "write")),
        "media_view" => Some(("media", "view", "read")),
        "docs_list" => Some(("docs", "list", "read")),
        "docs_read" => Some(("docs", "read", "read")),
        "docs_create_sample" => Some(("docs", "create", "write")),
        "docs_edit_blocks" => Some(("docs", "edit", "write")),
        "sheets_read" => Some(("sheets", "read", "read")),
        "sheets_edit_cells" => Some(("sheets", "edit", "write")),
        "providers_list" => Some(("providers", "list", "read")),
        "providers_inspect" => Some(("providers", "inspect", "read")),
        "providers_invoke" => Some(("providers", "invoke", "write")),
        "desktops_list" => Some(("desktops", "list", "read")),
        "desktops_select" => Some(("desktops", "select", "read")),
        "journals_list" => Some(("journals", "list", "read")),
        "journals_read" => Some(("journals", "read", "read")),
        "journals_open" => Some(("journals", "open", "read")),
        "journals_callables" => Some(("journals", "callables", "read")),
        "journals_schema" => Some(("journals", "schema", "read")),
        "journals_result" => Some(("journals", "result", "read")),
        "journals_create" => Some(("journals", "create", "write")),
        "journals_edit" => Some(("journals", "edit", "write")),
        "journals_run" => Some(("journals", "run", "write")),
        "journals_cancel" => Some(("journals", "cancel", "write")),
        "loam_images_list" | "loam_image_attach" | "loam_image_plan" => {
            Some(("vfs", "list", "read"))
        }
        "loam_image_read" => Some(("vfs", "read", "read")),
        "loam_image_edit" | "loam_image_eval" | "loam_image_start" | "loam_image_stop" => {
            Some(("vfs", "write", "write"))
        }
        "store_catalog" | "store_search" | "store_installed" | "store_plan" | "store_reviews" => {
            Some(("store", "list", "read"))
        }
        "store_review_add" => Some(("store", "review", "write")),
        "store_install" => Some(("store", "install", "write")),
        // Index is a derived read view over the same Desktop VFS; reuse the
        // vfs/search consent grant exactly like vfs_search so no consent
        // revision bump (which invalidates all consent) is required.
        "index_search" | "index_fetch" | "index_chain" | "index_state"
        | "index_cluster" => Some(("vfs", "search", "read")),
        _ => None,
    }
}

fn required_scope_for_tool(name: &str) -> &'static str {
    if name.contains("__") {
        return "mcp:write";
    }
    match name {
        // Director control ops use the canonical 5-scope catalog the
        // backend enforces (mycelium-mcp.mjs requiredScopeForTool):
        // dispatch for send/control, tasks:write for assign. Requiring
        // mcp:write here made directors_send unreachable for full_admin
        // mycelium keys, whose catalog has no mcp:write (2026-12-22).
        "directors_send"
        | "directors_pause"
        | "directors_resume"
        | "directors_capacity"
        | "directors_scale"
        | "directors_provision"
        | "directors_inference_apply"
        | "directors_inference_rollback"
        | "directors_inference_probe"
        // Lifecycle archive/move/rename/pause/resume mirror directors_pause
        // and agents_send/create, which the backend scopes mcp:dispatch;
        // the consent-write default (mcp:write) would make them unreachable
        // for full_admin mycelium keys (same 2026-12-22 bug). Backend
        // requiredScopeForTool must list these 10 as mcp:dispatch too.
        | "directors_archive"
        | "directors_unarchive"
        | "directors_move"
        | "directors_rename"
        | "agents_archive"
        | "agents_unarchive"
        | "agents_move"
        | "agents_rename"
        | "agents_pause"
        | "agents_resume" => "mcp:dispatch",
        // Board writes mirror backend requiredScopeForTool (mcp:tasks:write);
        // reads fall through to consent-read mcp:read.
        "directors_assign" | "board_post" | "board_reply" => "mcp:tasks:write",
        "agents_create"
        | "agents_create_native"
        | "agents_send"
        | "agents_interrupt"
        | "tasks_close" => "mcp:write",
        _ => match tool_consent(name) {
            Some((_, _, "write" | "sensitive")) => "mcp:write",
            Some(_) => "mcp:read",
            None => {
                if tool_name_is_write(name) {
                    "mcp:write"
                } else {
                    "mcp:read"
                }
            }
        },
    }
}

fn tool_name_is_write(name: &str) -> bool {
    name.split('_').any(|token| {
        matches!(
            token,
            "create"
                | "update"
                | "delete"
                | "remove"
                | "edit"
                | "write"
                | "upload"
                | "mkdir"
                | "move"
                | "claim"
                | "touch"
                | "release"
                | "close"
                | "bulk"
                | "propose"
                | "dependency"
                | "exec"
                | "run"
                | "start"
                | "stop"
                | "attach"
                | "commit"
                | "push"
                | "open"
                | "select"
                | "invoke"
                | "send"
                | "interrupt"
                | "dispatch"
        )
    })
}

fn scope_satisfies(available: &str, required: &str) -> bool {
    available == required
        || (required == "mcp:write"
            && matches!(
                available,
                "mcp:dispatch" | "mcp:interrupt" | "mcp:tasks:write" | "mcp:tasks:sensitive"
            ))
}

fn local_required_scope(name: &str) -> &'static str {
    required_scope_for_tool(name)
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
        .any(|value| scope_satisfies(value, scope))
}

fn consent_operation_allow(consent: &Value, resource: &str, operations: &[&str]) -> bool {
    let Some(entries) = consent.as_array() else {
        return false;
    };
    entries.iter().any(|entry| {
        entry.get("resource").and_then(Value::as_str) == Some(resource)
            && entry.get("revision").and_then(Value::as_u64) == Some(9)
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
        "tasks_move" => consent_operation_allow(&consent, "tasks", &["move", "update", "bulk"]),
        "loam_images_list" | "loam_image_attach" => {
            consent_operation_allow(&consent, "vfs", &["list", "read"])
                || consent_operation_allow(&consent, "tasks", &["list"])
        }
        "loam_image_read" => {
            consent_operation_allow(&consent, "vfs", &["read", "list"])
                || consent_operation_allow(&consent, "tasks", &["get", "list"])
        }
        "loam_image_edit" | "loam_image_eval" => {
            consent_operation_allow(&consent, "vfs", &["write", "upload"])
                || consent_operation_allow(&consent, "tasks", &["update", "bulk"])
        }
        _ => match tool_consent(tool) {
            Some((resource, operation, _)) => {
                consent_operation_allow(&consent, resource, &[operation])
            }
            None => {
                let (resource, operation) = tool.split_once('_').unwrap_or((tool, "call"));
                consent_operation_allow(&consent, resource, &[operation, "*"])
                    || !consent_has_resource(&consent, resource)
            }
        },
    }
}

fn consent_has_resource(consent: &Value, resource: &str) -> bool {
    consent
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .any(|entry| entry.get("resource").and_then(Value::as_str) == Some(resource))
        })
        .unwrap_or(false)
}

fn make_auth_entry(principal: String, tool: &str) -> AuthEntry {
    AuthEntry {
        at: Instant::now(),
        principal,
        tools: vec![tool.to_string()],
    }
}

fn local_tool_visible(headers: &HeaderMap, tool: &str) -> bool {
    !header_str(headers, "x-mycelium-principal")
        .trim()
        .is_empty()
        && header_scopes_allow(headers, required_scope_for_tool(tool))
        && header_consent_allows(headers, tool)
}

fn fpl_auth_vouch_url() -> String {
    std::env::var("MYCELIUM_FPL_AUTH_VOUCH_URL")
        .unwrap_or_else(|_| "https://sso.fpl.dev/vouch".to_string())
}

fn resource_metadata_url() -> String {
    std::env::var("MYCELIUM_MCP_RESOURCE_METADATA_URL")
        .unwrap_or_else(|_| "https://mcp.fpl.dev/.well-known/oauth-protected-resource".to_string())
}

fn audience_url() -> String {
    std::env::var("MYCELIUM_MCP_AUDIENCE").unwrap_or_else(|_| "https://mcp.fpl.dev/mcp".to_string())
}

async fn oauth_protected_resource() -> Response {
    json_response(
        StatusCode::OK,
        json!({
            "resource": audience_url(),
            "authorization_servers": ["https://sso.fpl.dev"],
            "scopes_supported": ["mcp:read", "mcp:write", "mcp:desktop"],
            "bearer_methods_supported": ["header"],
            "resource_name": "Mycelium MCP"
        }),
    )
}

fn fpl_auth_internal_url() -> String {
    std::env::var("MYCELIUM_FPL_AUTH_INTERNAL_URL")
        .unwrap_or_else(|_| "http://100.70.187.127:4000".to_string())
        .trim_end_matches('/')
        .to_string()
}

async fn compat_authorize(OriginalUri(uri): OriginalUri) -> Response {
    let query = uri
        .query()
        .filter(|value| !value.is_empty())
        .map(|value| format!("?{value}"))
        .unwrap_or_default();
    let location = format!("https://sso.fpl.dev/authorize{query}");
    let mut response = Response::new(axum::body::Body::empty());
    *response.status_mut() = StatusCode::FOUND;
    if let Ok(value) = HeaderValue::from_str(&location) {
        response
            .headers_mut()
            .insert(HeaderName::from_static("location"), value);
    }
    response
}

async fn proxy_oauth_endpoint(
    app: Shared,
    headers: HeaderMap,
    body: Bytes,
    path: &str,
) -> Response {
    let url = format!("{}{}", fpl_auth_internal_url(), path);
    let mut request = app.http.post(&url).body(body);
    for name in ["content-type", "authorization"] {
        if let Some(value) = headers.get(name) {
            request = request.header(name, value);
        }
    }
    match request.timeout(Duration::from_secs(15)).send().await {
        Ok(response) => {
            let status =
                StatusCode::from_u16(response.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
            let content_type = response.headers().get("content-type").cloned();
            let bytes = response.bytes().await.unwrap_or_default();
            let mut out = Response::new(axum::body::Body::from(bytes));
            *out.status_mut() = status;
            if let Some(value) = content_type {
                out.headers_mut().insert("content-type", value);
            }
            out.headers_mut().insert(
                HeaderName::from_static("access-control-allow-origin"),
                HeaderValue::from_static("*"),
            );
            out
        }
        Err(error) => {
            warn!(%error, path, "fpl-auth compatibility proxy failed");
            json_response(
                StatusCode::BAD_GATEWAY,
                rpc_error(
                    Value::Null,
                    -32011,
                    "fpl-auth compatibility upstream unavailable",
                    Some(json!({
                        "kind": "dependency_unavailable",
                        "retryable": true,
                        "outcome_unknown": true,
                        "upstream_status": 502,
                        "method": path,
                    })),
                    Some("dependency_unavailable"),
                ),
            )
        }
    }
}

async fn compat_token(State(app): State<Shared>, headers: HeaderMap, body: Bytes) -> Response {
    proxy_oauth_endpoint(app, headers, body, "/token").await
}

async fn compat_register(State(app): State<Shared>, headers: HeaderMap, body: Bytes) -> Response {
    proxy_oauth_endpoint(app, headers, body, "/register").await
}

async fn compat_revoke(State(app): State<Shared>, headers: HeaderMap, body: Bytes) -> Response {
    proxy_oauth_endpoint(app, headers, body, "/revoke").await
}

async fn oauth_authorization_server() -> Response {
    json_response(
        StatusCode::OK,
        json!({
            "issuer": "https://sso.fpl.dev",
            "authorization_endpoint": "https://sso.fpl.dev/authorize",
            "token_endpoint": "https://sso.fpl.dev/token",
            "registration_endpoint": "https://sso.fpl.dev/register",
            "userinfo_endpoint": "https://sso.fpl.dev/userinfo",
            "jwks_uri": "https://sso.fpl.dev/.well-known/jwks.json",
            "response_types_supported": ["code"],
            "grant_types_supported": ["authorization_code", "refresh_token"],
            "code_challenge_methods_supported": ["S256"],
            "token_endpoint_auth_methods_supported": ["client_secret_basic", "client_secret_post"],
            "scopes_supported": [
                "openid",
                "email",
                "profile",
                "mcp:discover",
                "mcp:read",
                "mcp:write",
                "mcp:desktop",
                "mcp:dispatch",
                "mcp:interrupt",
                "mcp:tasks:write",
                "mcp:tasks:sensitive",
                "offline_access"
            ]
        }),
    )
}

fn auth_http_error(
    status: StatusCode,
    request_id: Value,
    code: i64,
    message: &str,
    kind: &str,
) -> Response {
    let mut response = json_response(
        status,
        rpc_error(
            request_id,
            code,
            message,
            Some(json!({"resource_metadata": resource_metadata_url()})),
            Some(kind),
        ),
    );
    let challenge = if status == StatusCode::UNAUTHORIZED {
        format!(
            "Bearer resource_metadata=\"{}\", scope=\"mcp:read mcp:write\"",
            resource_metadata_url()
        )
    } else {
        format!(
            "Bearer error=\"insufficient_scope\", resource_metadata=\"{}\", scope=\"mcp:read mcp:write\"",
            resource_metadata_url()
        )
    };
    if let Ok(value) = HeaderValue::from_str(&challenge) {
        response
            .headers_mut()
            .insert(HeaderName::from_static("www-authenticate"), value);
    }
    response
}

fn scope_list(value: Option<&Value>, only_mcp: bool) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .filter(|scope| !only_mcp || scope.starts_with("mcp:"))
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

/// One uncached vouch attempt against fpl-auth. Transport errors,
/// timeouts, 429/5xx and invalid JSON are dependency-unavailable
/// (stale-if-error eligible); 401/403/other 4xx are deterministic
/// negatives for this token/scope and are never cached or staled.
async fn fetch_vouch(
    app: &Shared,
    token: &str,
    scope: &str,
) -> Result<Value, vouch_cache::VouchFailure> {
    let response = app
        .http
        .get(fpl_auth_vouch_url())
        .query(&[("scope", scope)])
        .bearer_auth(token)
        .timeout(app.cfg.vouch_timeout)
        .send()
        .await
        .map_err(|error| {
            // Never log the token; reqwest errors carry the URL only.
            warn!(%error, scope, timeout_ms = app.cfg.vouch_timeout.as_millis() as u64, "fpl-auth vouch request failed");
            vouch_cache::VouchFailure::dependency(503)
        })?;
    if !response.status().is_success() {
        return Err(vouch_cache::VouchFailure::from_status(
            response.status().as_u16(),
        ));
    }
    response.json::<Value>().await.map_err(|error| {
        warn!(%error, scope, "fpl-auth vouch returned invalid JSON");
        vouch_cache::VouchFailure::dependency(503)
    })
}

/// Vouch with the positive-result cache (see vouch_cache.rs):
/// fresh hits for `LOAM_GATEWAY_AUTH_CACHE_MS`, singleflight per
/// token+scope, bounded stale-if-error on dependency outage only.
async fn vouch_bearer(app: &Shared, token: &str, scope: &str) -> Result<Value, StatusCode> {
    app.metrics.auth_checks.fetch_add(1, Ordering::Relaxed);
    let outcome = app
        .auth_cache
        .get_or_fetch(
            token,
            scope,
            app.cfg.auth_cache,
            app.cfg.auth_cache_stale,
            || fetch_vouch(app, token, scope),
        )
        .await;
    match outcome.source {
        vouch_cache::VouchSource::Fresh => {
            app.metrics.auth_cache_hits.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(
                scope,
                age_ms = outcome.age.map(|age| age.as_millis() as u64),
                "fpl-auth vouch cache hit"
            );
        }
        vouch_cache::VouchSource::Stale => {
            app.metrics.auth_cache_stale.fetch_add(1, Ordering::Relaxed);
            warn!(
                scope,
                age_ms = outcome.age.map(|age| age.as_millis() as u64),
                "fpl-auth vouch unavailable; serving bounded stale cache entry"
            );
        }
        vouch_cache::VouchSource::Fetched | vouch_cache::VouchSource::Shared => {}
    }
    outcome.result.map_err(|failure| {
        if failure.dependency_unavailable {
            app.metrics
                .auth_vouch_failures
                .fetch_add(1, Ordering::Relaxed);
        }
        StatusCode::from_u16(failure.status).unwrap_or(StatusCode::SERVICE_UNAVAILABLE)
    })
}

fn token_scope_strings(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn synthetic_identity_headers(
    vouch: &Value,
    client_id: &str,
    scopes: &[String],
    desktops: &[String],
) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let email = vouch.get("email").and_then(Value::as_str).unwrap_or("");
    let subject = vouch.get("subject").and_then(Value::as_str).unwrap_or("");
    let tenant = std::env::var("MYCELIUM_MCP_DEFAULT_TENANT").unwrap_or_else(|_| "fpl".to_string());
    let audience = audience_url();
    let values = [
        ("x-mycelium-principal", email.to_string()),
        ("x-mycelium-issuer", "https://sso.fpl.dev".to_string()),
        ("x-mycelium-subject", subject.to_string()),
        (
            "x-mycelium-client",
            if client_id.is_empty() {
                "fpl-auth".to_string()
            } else {
                client_id.to_string()
            },
        ),
        ("x-mycelium-audience", audience),
        ("x-mycelium-tenant", tenant),
        ("x-mycelium-scopes", scopes.join(" ")),
    ];
    for (name, value) in values {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(&value),
        ) {
            headers.insert(name, value);
        }
    }
    if !desktops.is_empty() {
        if let Ok(value) = HeaderValue::from_str(&desktops.join(" ")) {
            headers.insert(HeaderName::from_static("x-mycelium-desktops"), value);
        }
    }
    headers
}

fn constant_time_token_eq(provided: &str, expected: &str) -> bool {
    let provided = provided.as_bytes();
    let expected = expected.as_bytes();
    if provided.len() != expected.len() {
        return false;
    }
    let mut diff = 0u8;
    for (left, right) in provided.iter().zip(expected.iter()) {
        diff |= left ^ right;
    }
    diff == 0
}

/// Static local/operator key authentication for trusted first-party clients
/// such as pi on `mcp.myc`. OAuth remains the public path; a matching key is
/// synthesized into the same internal identity headers fpl-auth vouch emits.
fn local_key_auth(
    token: &str,
    request_id: &Value,
    required_scope: &str,
) -> Option<Result<HeaderMap, Response>> {
    let expected = std::env::var("MYCELIUM_MCP_LOCAL_TOKEN").ok()?;
    let expected = expected.trim();
    if expected.is_empty() {
        return None;
    }
    if !constant_time_token_eq(token, expected) {
        return None;
    }
    let principal = std::env::var("MYCELIUM_MCP_LOCAL_PRINCIPAL")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())?;
    let identities: Option<Value> = std::env::var("MYCELIUM_MCP_IDENTITIES")
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok());
    let identity = identities.as_ref().and_then(|value| value.get(&principal));
    let issuer = std::env::var("MYCELIUM_MCP_LOCAL_ISSUER")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .or_else(|| {
            identity
                .and_then(|entry| entry.get("issuer"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| "https://sso.fpl.dev".to_string());
    let subject = std::env::var("MYCELIUM_MCP_LOCAL_SUBJECT")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .or_else(|| {
            identity
                .and_then(|entry| entry.get("subject"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
    let Some(subject) = subject else {
        return Some(Err(auth_http_error(
            StatusCode::SERVICE_UNAVAILABLE,
            request_id.clone(),
            -32002,
            "local key authentication is not configured with a subject",
            "dependency_unavailable",
        )));
    };
    let tenant = std::env::var("MYCELIUM_MCP_LOCAL_TENANT")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .or_else(|| {
            identity
                .and_then(|entry| entry.get("tenant"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .or_else(|| {
            std::env::var("MYCELIUM_MCP_DEFAULT_TENANT")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        })
        .unwrap_or_else(|| "fpl".to_string());
    let scopes = std::env::var("MYCELIUM_MCP_LOCAL_SCOPES")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            "mcp:read mcp:write mcp:desktop mcp:dispatch mcp:interrupt mcp:tasks:write mcp:tasks:sensitive"
                .to_string()
        });
    if !scopes
        .split_whitespace()
        .any(|scope| scope_satisfies(scope, required_scope))
    {
        return Some(Err(auth_http_error(
            StatusCode::FORBIDDEN,
            request_id.clone(),
            -32003,
            "local key scope does not cover this operation",
            "authorization",
        )));
    }
    let client = std::env::var("MYCELIUM_MCP_LOCAL_CLIENT")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "local-key".to_string());
    let mut headers = HeaderMap::new();
    let values = [
        ("x-mycelium-principal", principal),
        ("x-mycelium-issuer", issuer),
        ("x-mycelium-subject", subject),
        ("x-mycelium-client", client),
        ("x-mycelium-audience", audience_url()),
        ("x-mycelium-tenant", tenant),
        ("x-mycelium-scopes", scopes),
    ];
    for (name, value) in values {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(&value),
        ) {
            headers.insert(name, value);
        }
    }
    Some(Ok(headers))
}

async fn authenticate_bearer(
    app: &Shared,
    incoming: &HeaderMap,
    request_id: &Value,
    required_scope: &str,
) -> Result<HeaderMap, Response> {
    let header = header_str(incoming, "authorization").trim();
    let token = header
        .strip_prefix("Bearer ")
        .or_else(|| header.strip_prefix("bearer "))
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let Some(token) = token else {
        return Err(auth_http_error(
            StatusCode::UNAUTHORIZED,
            request_id.clone(),
            -32001,
            "OAuth bearer token is required",
            "unauthorized",
        ));
    };
    if let Some(local) = local_key_auth(token, request_id, required_scope) {
        return local;
    }
    let effective_scopes;
    let client_id;
    match vouch_bearer(app, token, required_scope).await {
        Ok(vouch) => {
            client_id = vouch
                .get("client_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let raw_token_scopes = token_scope_strings(vouch.get("token_scopes"));
            effective_scopes = if raw_token_scopes.is_empty() {
                scope_list(vouch.get("scopes"), true)
            } else {
                raw_token_scopes
                    .iter()
                    .filter(|scope| scope.starts_with("mcp:"))
                    .cloned()
                    .collect()
            };
            let desktops = raw_token_scopes
                .iter()
                .filter_map(|scope| scope.strip_prefix("desktop:").map(str::to_owned))
                .collect::<Vec<_>>();
            if !effective_scopes
                .iter()
                .any(|scope| scope_satisfies(scope, required_scope))
            {
                return Err(auth_http_error(
                    StatusCode::FORBIDDEN,
                    request_id.clone(),
                    -32003,
                    "OAuth scope does not cover this operation",
                    "authorization",
                ));
            }
            Ok(synthetic_identity_headers(
                &vouch,
                &client_id,
                &effective_scopes,
                &desktops,
            ))
        }
        Err(StatusCode::FORBIDDEN) => {
            // First-party chat still presents its existing OIDC access token.
            // Authenticate that token as a librechat client and use the user's
            // current fpl-auth Mycelium grants; public OAuth clients must carry
            // the MCP scope on the access token itself.
            if let Ok(vouch) = vouch_bearer(app, token, "oidc:librechat").await {
                client_id = vouch
                    .get("client_id")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                if client_id == "librechat" {
                    effective_scopes = scope_list(vouch.get("scopes"), true);
                    if effective_scopes
                        .iter()
                        .any(|scope| scope_satisfies(scope, required_scope))
                    {
                        return Ok(synthetic_identity_headers(
                            &vouch,
                            &client_id,
                            &effective_scopes,
                            &[],
                        ));
                    }
                }
            }
            Err(auth_http_error(
                StatusCode::FORBIDDEN,
                request_id.clone(),
                -32003,
                "OAuth scope does not cover this operation",
                "authorization",
            ))
        }
        Err(StatusCode::UNAUTHORIZED) => Err(auth_http_error(
            StatusCode::UNAUTHORIZED,
            request_id.clone(),
            -32001,
            "OAuth bearer token is invalid or expired",
            "unauthorized",
        )),
        Err(_) => Err(auth_http_error(
            StatusCode::SERVICE_UNAVAILABLE,
            request_id.clone(),
            -32002,
            "fpl-auth vouch is unavailable",
            "dependency_unavailable",
        )),
    }
}

fn identity_gate(headers: &HeaderMap) -> Option<Response> {
    let principal = header_str(headers, "x-mycelium-principal")
        .trim()
        .to_string();
    if principal.is_empty() {
        return Some(json_response(
            StatusCode::UNAUTHORIZED,
            rpc_error(
                Value::Null,
                -32001,
                "authenticated principal is required",
                None,
                Some("unauthorized"),
            ),
        ));
    }
    let identities_raw = std::env::var("MYCELIUM_MCP_IDENTITIES").unwrap_or_default();
    let identities: Value = if identities_raw.trim().is_empty() {
        Value::Object(serde_json::Map::new())
    } else {
        serde_json::from_str(&identities_raw)
            .unwrap_or_else(|_| Value::Object(serde_json::Map::new()))
    };
    let identities_present = identities.as_object().is_some_and(|m| !m.is_empty());
    let require_identity = std::env::var("MYCELIUM_MCP_REQUIRE_IDENTITY")
        .map(|v| v == "1")
        .unwrap_or(false);
    if !require_identity && !identities_present {
        return None;
    }
    let issuer = header_str(headers, "x-mycelium-issuer").trim();
    let subject = header_str(headers, "x-mycelium-subject").trim();
    let client = header_str(headers, "x-mycelium-client").trim();
    let audience = header_str(headers, "x-mycelium-audience").trim();
    let tenant = header_str(headers, "x-mycelium-tenant").trim();
    let expected_audience =
        std::env::var("MYCELIUM_MCP_AUDIENCE").unwrap_or_else(|_| "https://mcp.fpl.dev/mcp".into());
    let require_tenant = std::env::var("MYCELIUM_MCP_REQUIRE_TENANT")
        .map(|v| v == "1")
        .unwrap_or(false);
    let mut missing = Vec::new();
    if issuer.is_empty() || issuer == "local" {
        missing.push("issuer");
    }
    if subject.is_empty() {
        missing.push("subject");
    }
    if client.is_empty() {
        missing.push("client_id");
    }
    if audience != expected_audience {
        missing.push("audience");
    }
    if require_tenant && tenant.is_empty() {
        missing.push("tenant");
    }
    if !missing.is_empty() {
        return Some(json_response(
            StatusCode::UNAUTHORIZED,
            rpc_error(
                Value::Null,
                -32001,
                "authenticated identity is incomplete",
                Some(json!({"missing": missing})),
                Some("unauthorized"),
            ),
        ));
    }
    if let Some(expected) = identities.get(&principal) {
        let exp_issuer = expected.get("issuer").and_then(Value::as_str).unwrap_or("");
        let exp_subject = expected
            .get("subject")
            .and_then(Value::as_str)
            .unwrap_or("");
        let exp_tenant = expected.get("tenant").and_then(Value::as_str).unwrap_or("");
        if issuer != exp_issuer
            || subject != exp_subject
            || (!exp_tenant.is_empty() && tenant != exp_tenant)
        {
            return Some(json_response(
                StatusCode::OK,
                rpc_error(
                    Value::Null,
                    -32003,
                    "issuer/subject/tenant does not match the configured principal",
                    Some(
                        json!({"principal": principal, "issuer": issuer, "subject": subject, "tenant": tenant}),
                    ),
                    Some("authorization"),
                ),
            ));
        }
    } else if identities_present {
        return Some(json_response(
            StatusCode::OK,
            rpc_error(
                Value::Null,
                -32003,
                "principal has no configured issuer/subject binding",
                Some(json!({"principal": principal})),
                Some("authorization"),
            ),
        ));
    }
    None
}

fn authorize_local(headers: &HeaderMap, tool: &str) -> Result<AuthEntry, Response> {
    if let Some(resp) = identity_gate(headers) {
        return Err(resp);
    }
    let principal = header_str(headers, "x-mycelium-principal")
        .trim()
        .to_string();
    let scope = required_scope_for_tool(tool);
    if !header_scopes_allow(headers, scope) {
        return Err(json_response(
            StatusCode::OK,
            rpc_error(
                Value::Null,
                -32003,
                "OAuth scope does not cover this operation",
                Some(json!({"tool": tool, "required_scope": scope})),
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
    Ok(make_auth_entry(principal, tool))
}

fn extra_tool_entries() -> Vec<(&'static str, &'static str, Value)> {
    vec![
        (
            "auth_whoami",
            "Return the authenticated principal, scopes, and enabled desktops.",
            json!({"type":"object","properties":{},"additionalProperties":false}),
        ),
        (
            "directors_list",
            "List authorized durable Director lanes with bounded status. Lifecycle overlay fields (desktop/project/display_name/is_archived/paused/lifecycle_revision) merged; archived excluded unless include_archived:true; desktop/project filter on merged lifecycle fields.",
            json!({"type":"object","properties":{"desktop":{"type":"string"},"project":{"type":"string"},"include_archived":{"type":"boolean"},"limit":{"type":"integer"},"cursor":{"type":"string"}},"additionalProperties":true}),
        ),
        (
            "directors_get",
            "Inspect one durable Director lane.",
            json!({"type":"object","properties":{"desktop":{"type":"string"},"director_id":{"type":"string"},"sprint":{"type":"string"}},"additionalProperties":true}),
        ),
        (
            "directors_inspect",
            "Inspect one Director with detailed lane and model evidence.",
            json!({"type":"object","properties":{"desktop":{"type":"string"},"director_id":{"type":"string"},"sprint":{"type":"string"}},"additionalProperties":true}),
        ),
        (
            "directors_assign",
            "Associate an existing canonical Marbles task id with the Director's existing backlog queue. Validates the task through the native Director path, refuses closed/cancelled tasks, and requires explicit Director write scope. This is not a generic prompt dispatch.",
            json!({"type":"object","additionalProperties":false,"properties":{"director_id":{"type":"string"},"task_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"request_id":{"type":"string"}},"required":["director_id","task_id"]}),
        ),
        (
            "directors_send",
            "Run one scoped native Theseus Director message in the resolved Director identity and persist a hashed completion receipt. Native Theseus only; no Pi/ACP fallback and no generic agent prompt. async:true returns a correlation receipt {correlation_id, director_id, accepted_at, wake_board_cid} immediately, dedupes by persisted request_id, and lands the verbatim reply or typed error as a board_reply (client_nonce <correlation_id>:result) plus a principal-inbox pointer on completion; reply bodies persisted in full. Async also requires mcp:tasks:write.",
            json!({"type":"object","additionalProperties":false,"properties":{"director_id":{"type":"string"},"message":{"type":"string"},"request_id":{"type":"string"},"async":{"type":"boolean"},"correlation_id":{"type":"string"},"board_project":{"type":"string"},"board_desktop":{"type":"string"}},"required":["director_id","message"]}),
        ),
        (
            "directors_pause",
            "Pause new Director dispatch and refill without cancelling an in-flight worker.",
            json!({"type":"object","additionalProperties":false,"properties":{"director_id":{"type":"string"},"reason":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"request_id":{"type":"string"}},"required":["director_id"]}),
        ),
        (
            "directors_resume",
            "Resume Director dispatch after an operator pause.",
            json!({"type":"object","additionalProperties":false,"properties":{"director_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"request_id":{"type":"string"}},"required":["director_id"]}),
        ),
        (
            "directors_capacity",
            "Set the existing Director's bounded native worker capacity from 0 to 3.",
            json!({"type":"object","properties":{"director_id":{"type":"string"},"value":{"type":"integer","minimum":0,"maximum":3},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"}},"required":["director_id","value"]}),
        ),
        (
            "directors_scale",
            "Set the existing Director's bounded native worker capacity from 0 to 3. Alias of the capacity control; no new scheduler.",
            json!({"type":"object","properties":{"director_id":{"type":"string"},"value":{"type":"integer","minimum":0,"maximum":3},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"}},"required":["director_id","value"]}),
        ),
        (
            "directors_provision",
            "Provision one durable Director lane registry entry and pinned worktree through the existing native director-lane-init path. No second scheduler.",
            json!({"type":"object","properties":{"director_id":{"type":"string"},"lane":{"type":"string"},"worktree":{"type":"string"},"context":{"type":"string"},"queue":{"type":"array","items":{"type":"string"}}},"required":["director_id","lane","worktree"]}),
        ),
        (
            "agents_archive",
            "Archive an agent session: sets is_archived flag only, state untouched, nothing deleted or closed. Excluded from default lists, visible with include_archived. CAS expected_revision + idempotency_key, authorized_by required, typed receipt.",
            json!({"type":"object","additionalProperties":false,"properties":{"agent_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"}},"required":["agent_id","authorized_by"]}),
        ),
        (
            "agents_unarchive",
            "Unarchive an agent session: clears is_archived, restores default-list visibility. State untouched.",
            json!({"type":"object","additionalProperties":false,"properties":{"agent_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"}},"required":["agent_id","authorized_by"]}),
        ),
        (
            "agents_move",
            "Move an agent session to a Desktop and/or project by writing canonical desktop/project fields on its record. Target desktop must be within principal desktops.",
            json!({"type":"object","additionalProperties":false,"properties":{"agent_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"},"desktop":{"type":"string"},"project":{"type":["string","null"]}},"required":["agent_id","authorized_by"]}),
        ),
        (
            "agents_rename",
            "Rename an agent session display_name only; agent id and session identity unchanged.",
            json!({"type":"object","additionalProperties":false,"properties":{"agent_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"},"display_name":{"type":"string"}},"required":["agent_id","authorized_by","display_name"]}),
        ),
        (
            "agents_pause",
            "Pause an agent session: stops new turns/refill without cancelling an in-flight turn (that is agents_interrupt).",
            json!({"type":"object","additionalProperties":false,"properties":{"agent_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"}},"required":["agent_id","authorized_by"]}),
        ),
        (
            "agents_resume",
            "Resume a paused agent session.",
            json!({"type":"object","additionalProperties":false,"properties":{"agent_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"}},"required":["agent_id","authorized_by"]}),
        ),
        (
            "directors_archive",
            "Archive a Director lane: sets is_archived flag only, lane state/backlog untouched, nothing deleted. Requires director write grant for the lane.",
            json!({"type":"object","additionalProperties":false,"properties":{"director_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"}},"required":["director_id","authorized_by"]}),
        ),
        (
            "directors_unarchive",
            "Unarchive a Director lane: clears is_archived. Requires director write grant for the lane.",
            json!({"type":"object","additionalProperties":false,"properties":{"director_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"}},"required":["director_id","authorized_by"]}),
        ),
        (
            "directors_move",
            "Move a Director lane to a Desktop and/or project by writing canonical desktop/project fields on its record (record.desktop was null; grouping stops being inferred). Requires director write grant.",
            json!({"type":"object","additionalProperties":false,"properties":{"director_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"},"desktop":{"type":"string"},"project":{"type":["string","null"]}},"required":["director_id","authorized_by"]}),
        ),
        (
            "directors_rename",
            "Rename a Director lane display_name only; lane id unchanged. Requires director write grant.",
            json!({"type":"object","additionalProperties":false,"properties":{"director_id":{"type":"string"},"expected_revision":{"type":"integer","minimum":0},"idempotency_key":{"type":"string"},"authorized_by":{"type":"string"},"reason":{"type":"string"},"dry_run":{"type":"boolean"},"request_id":{"type":"string"},"display_name":{"type":"string"}},"required":["director_id","authorized_by","display_name"]}),
        ),
        (
            "board_post",
            "Post a Marbles board claim node to a desktop/project. Stored in that desktop's VFS (marbles-board/posts/<cid>.json); typed edges with why, marble_ids link Marbles, client_nonce dedupes per principal. Author is host-derived.",
            json!({"type":"object","additionalProperties":false,"properties":{"project":{"type":"string"},"title":{"type":"string"},"body":{"type":"string"},"desktop":{"type":"string"},"status":{"type":"string","enum":["active","contested"]},"attachments":{"type":"array"},"edges":{"type":"array"},"marble_ids":{"type":"array","items":{"type":"string"}},"client_nonce":{"type":"string"},"request_id":{"type":"string"}},"required":["project","title","body"]}),
        ),
        (
            "board_reply",
            "Reply to a visible board claim node; inherits parent desktop/project (no cross-ACL reply), reply-to typed edge.",
            json!({"type":"object","additionalProperties":false,"properties":{"to":{"type":"string"},"body":{"type":"string"},"title":{"type":"string"},"why":{"type":"string"},"attachments":{"type":"array"},"client_nonce":{"type":"string"},"request_id":{"type":"string"}},"required":["to","body"]}),
        ),
        (
            "board_read",
            "Read board claim nodes by CID (1..20), metadata-first; ACL-hidden and missing are indistinguishable. include_body/include_thread optional.",
            json!({"type":"object","additionalProperties":false,"properties":{"ids":{"type":"array","items":{"type":"string"}},"desktops":{"type":"array","items":{"type":"string"}},"fields":{"type":"array","items":{"type":"string"}},"include_body":{"type":"boolean"},"include_thread":{"type":"boolean"},"snippet_chars":{"type":"integer"},"request_id":{"type":"string"}},"required":["ids"]}),
        ),
        (
            "board_search",
            "Search board claim nodes with desktop/project/marble filters; ACL before ranking/counts. Text ranking (board-text-v1), not semantic KNN.",
            json!({"type":"object","additionalProperties":false,"properties":{"q":{"type":"string"},"project":{"type":"string"},"projects":{"type":"array","items":{"type":"string"}},"desktop":{"type":"string"},"desktops":{"type":"array","items":{"type":"string"}},"marble_id":{"type":"string"},"status":{"type":"string"},"fields":{"type":"array","items":{"type":"string"}},"limit":{"type":"integer"},"cursor":{"type":"string"},"snippet_chars":{"type":"integer"},"request_id":{"type":"string"}}}),
        ),
        (
            "board_projects",
            "List board projects with post counts per authorized desktop; personal projects absent (not counted) for principals without that desktop.",
            json!({"type":"object","additionalProperties":false,"properties":{"desktop":{"type":"string"},"desktops":{"type":"array","items":{"type":"string"}},"request_id":{"type":"string"}}}),
        ),
    ]
    .into_iter()
    .chain(store::extra_tool_entries())
    .collect()
}

async fn installed_catalog(app: &Shared) -> (spores::InstalledCatalog, SwrMeta) {
    if !app.cfg.installed_wit_enabled {
        // Seeded empty catalog; never scan.
        return app
            .installed
            .peek()
            .await
            .unwrap_or_else(|| (spores::InstalledCatalog::default(), empty_meta()));
    }
    let roots: Vec<std::path::PathBuf> = app
        .cfg
        .installed_spore_roots
        .iter()
        .map(std::path::PathBuf::from)
        .collect();
    match app
        .installed
        .get(false, move || async move {
            Ok::<_, String>(
                tokio::task::spawn_blocking(move || spores::scan(&roots))
                    .await
                    .unwrap_or_default(),
            )
        })
        .await
    {
        Ok(pair) => pair,
        Err(_) => app
            .installed
            .peek()
            .await
            .unwrap_or_else(|| (spores::InstalledCatalog::default(), empty_meta())),
    }
}

fn empty_meta() -> SwrMeta {
    SwrMeta {
        age_ms: None,
        stale: true,
        refreshing: false,
        last_error: None,
        ttl_ms: 0,
        stale_window_ms: 0,
    }
}

async fn installed_tools(app: &Shared) -> (Vec<spores::InstalledTool>, SwrMeta) {
    let (catalog, meta) = installed_catalog(app).await;
    (catalog.tools().cloned().collect(), meta)
}

async fn installed_tool(app: &Shared, name: &str) -> Option<spores::InstalledTool> {
    let (catalog, _) = installed_catalog(app).await;
    catalog.tool(name).cloned()
}

fn tool_error_response(request_id: &Value, message: &str) -> Response {
    json_response(
        StatusCode::OK,
        json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "content": [{"type": "text", "text": message}],
                "isError": true
            }
        }),
    )
}

fn normalize_provider_result(value: Value) -> Value {
    if let Some(object) = value.as_object() {
        if object.len() == 1 {
            if let Some(Value::String(text)) = object.get("ok") {
                return serde_json::from_str::<Value>(text)
                    .unwrap_or_else(|_| Value::String(text.clone()));
            }
        }
    }
    value
}

fn task_project_scope(principal: &str) -> Option<Vec<String>> {
    if principal.is_empty() {
        return None;
    }
    if let Ok(raw) = std::env::var("MYCELIUM_MCP_PRINCIPALS") {
        if let Ok(value) = serde_json::from_str::<Value>(&raw) {
            if let Some(entry) = value.get(principal) {
                match entry.get("tasks") {
                    Some(Value::String(value)) if value == "*" => return None,
                    Some(Value::Array(items)) => {
                        return Some(
                            items
                                .iter()
                                .filter_map(Value::as_str)
                                .map(str::to_string)
                                .collect(),
                        )
                    }
                    _ => {}
                }
            }
        }
    }
    match std::env::var("MYCELIUM_MCP_TASK_PROJECTS") {
        Ok(value) if value.trim() == "*" || value.trim().is_empty() => None,
        Ok(value) => Some(
            value
                .split(',')
                .map(|item| item.trim().to_string())
                .filter(|item| !item.is_empty())
                .collect(),
        ),
        Err(_) => None,
    }
}

async fn dynamic_tool_call(
    app: &Shared,
    headers: &HeaderMap,
    request: &Value,
    request_id: &Value,
    name: &str,
) -> Option<Response> {
    if !app.cfg.installed_wit_enabled {
        return None;
    }
    let Some(tool) = installed_tool(app, name).await else {
        return None;
    };
    if let Err(response) = authorize_local(headers, name) {
        return Some(response);
    }
    let arguments = request
        .get("params")
        .and_then(|params| params.get("arguments"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let mut command = tokio::process::Command::new(&app.cfg.provider_call_bin);
    for root in &app.cfg.installed_spore_roots {
        command.arg("--root").arg(root);
    }
    if name.starts_with("tasks_") {
        let principal = header_str(headers, "x-mycelium-principal").trim();
        if !principal.is_empty() {
            command
                .arg("--env")
                .arg(format!("TASK_PRINCIPAL={principal}"));
        }
        if let Some(allowed) = task_project_scope(principal) {
            command
                .arg("--env")
                .arg(format!("TASK_PROJECTS={}", allowed.join(",")));
        }
    }
    command
        .arg("--interface")
        .arg(&tool.interface)
        .arg("--function")
        .arg(&tool.function)
        .arg("--args")
        .arg(arguments.to_string())
        .arg("--timeout-ms")
        .arg(app.cfg.eval_timeout.as_millis().min(120_000).to_string())
        .kill_on_drop(true);
    if tool.needs_records {
        if let Some(root) = &app.cfg.records_root {
            command.arg("--records-root").arg(root);
            command.arg("--env").arg(format!("RECORDS_ROOT={root}"));
        }
        if let Some(book) = &app.cfg.records_book {
            command.arg("--book").arg(book);
            command.arg("--env").arg(format!("RECORDS_BOOK={book}"));
        }
        command.arg("--collection").arg(&app.cfg.records_collection);
        command
            .arg("--env")
            .arg(format!("RECORDS_COLLECTION={}", app.cfg.records_collection));
    }
    if tool.needs_vfs {
        if let Some(root) = &app.cfg.vfs_root {
            command.arg("--vfs-root").arg(root);
        }
    }
    let output = match tokio::time::timeout(
        app.cfg.eval_timeout + Duration::from_secs(10),
        command.output(),
    )
    .await
    {
        Ok(Ok(output)) => output,
        Ok(Err(error)) => {
            return Some(tool_error_response(
                request_id,
                &format!("installed Spore provider call failed to start: {error}"),
            ))
        }
        Err(_) => {
            return Some(tool_error_response(
                request_id,
                &format!("installed Spore provider call timed out: {}", tool.name),
            ))
        }
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    let line = stdout
        .lines()
        .rev()
        .find(|line| !line.trim().is_empty())
        .unwrap_or("");
    let mut value: Value = match serde_json::from_str(line) {
        Ok(value) => value,
        Err(_) => {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Some(tool_error_response(
                request_id,
                &format!(
                    "installed Spore provider returned no JSON result: {}",
                    stderr.chars().take(500).collect::<String>()
                ),
            ));
        }
    };
    if value.get("ok").and_then(Value::as_bool) == Some(false) {
        let message = value
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("installed Spore provider refused the call");
        return Some(tool_error_response(request_id, message));
    }
    value = value.get("result").cloned().unwrap_or(Value::Null);
    value = normalize_provider_result(value);
    if let Some(object) = value.as_object() {
        if object.len() == 1 {
            if let Some(Value::String(text)) = object.get("ok") {
                value = serde_json::from_str::<Value>(text)
                    .unwrap_or_else(|_| Value::String(text.clone()));
            }
        }
    }
    Some(tool_value_response(request_id, value))
}

async fn local_tools_list(app: &Shared, headers: &HeaderMap, request_id: &Value) -> Response {
    if let Some(resp) = identity_gate(headers) {
        return resp;
    }
    let mut tools = Vec::new();
    let mut seen = HashSet::new();
    let (installed, installed_meta) = installed_tools(app).await;
    for tool in installed {
        if local_tool_visible(headers, &tool.name) {
            tools.push(json!({
                "name": tool.name,
                "description": tool.description,
                "inputSchema": tool.input_schema,
            }));
            seen.insert(tool.name);
        }
    }
    if let Some(catalog) = app.wit.as_ref() {
        for tool in catalog.tools() {
            if !app.wit_families.contains(&tool.family) {
                continue;
            }
            if seen.contains(&tool.name) {
                continue;
            }
            if local_tool_visible(headers, &tool.name) {
                tools.push(wit::tool_entry(tool));
                seen.insert(tool.name.clone());
            }
        }
    }
    for (name, description, schema) in extra_tool_entries() {
        if local_tool_visible(headers, name) {
            tools.push(json!({"name": name, "description": description, "inputSchema": schema}));
            seen.insert(name.to_string());
        }
    }
    let principal = header_str(headers, "x-mycelium-principal")
        .trim()
        .to_string();
    let mut external_meta: Option<SwrMeta> = None;
    if !principal.is_empty() && header_scopes_allow(headers, "mcp:write") {
        match fetch_external_catalog(app, false).await {
            Ok((catalog, meta)) => {
                external_meta = Some(meta);
                for tool in &catalog.tools {
                    let Some(name) = tool.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    let allowed = catalog
                        .routes
                        .get(name)
                        .is_some_and(|route| {
                            external_principal_allowed(&route.allow_principals, &principal)
                        });
                    if allowed && seen.insert(name.to_string()) {
                        tools.push(tool.clone());
                    }
                }
            }
            Err(error) => {
                warn!(%error, "external MCP catalog unavailable; serving local tools only");
            }
        }
    }
    if header_str(headers, "x-loam-local-catalog") != "1" {
        for tool in app.peers.tools().await {
            let Some(name) = tool.get("name").and_then(Value::as_str) else {
                continue;
            };
            if seen.insert(name.to_string()) {
                tools.push(tool);
            }
        }
    }
    json_response(
        StatusCode::OK,
        json!({"jsonrpc":"2.0","id":request_id,"result":{"tools": tools, "cache": {
            "installed": installed_meta.to_json(),
            "external": external_meta.map(|meta| meta.to_json()),
        }}}),
    )
}

async fn local_external_tool_available(app: &Shared, name: &str) -> bool {
    fetch_external_catalog(app, false)
        .await
        .map(|(catalog, _)| catalog.routes.contains_key(name))
        .unwrap_or(false)
}



// ---------------------------------------------------------------------------
// Per-project ACL for VFS tools (2026-12-28 gateway ACL lane, Avery
// "gateway ACL go"). Governed principals (MYCELIUM_MCP_PROJECT_ACL)
// are default-deny per (desktop, project); ungoverned principals keep
// legacy desktop ACL exactly. Pre-check runs before any dispatch
// route (wit/dynamic/peer/external/upstream); post-filter rewrites
// search/list/read responses so cid-only and name-search paths cannot
// widen scope. Invalid ACL config fails closed for VFS tools.

fn is_vfs_acl_tool(name: &str) -> bool {
    matches!(
        name,
        "vfs_list" | "vfs_stat" | "vfs_read" | "vfs_get" | "vfs_search"
            | "vfs_mkdir" | "vfs_write" | "vfs_upload" | "vfs_upload_begin"
            | "vfs_upload_chunk" | "vfs_upload_status" | "vfs_upload_finalize"
            | "vfs_upload_abort" | "vfs_history" | "vfs_diff" | "vfs_restore"
    )
}

struct VfsAclCtx {
    principal: String,
    entry: Value,
    desktop: String,
}

fn acl_deny_response(request_id: &Value, tool: &str, reason: &str, desktop: &str) -> Response {
    json_response(
        StatusCode::OK,
        rpc_error(
            request_id.clone(),
            -32003,
            "project is outside the authorized scope",
            Some(json!({"tool": tool, "desktop": desktop, "acl_reason": reason})),
            Some("forbidden_scope"),
        ),
    )
}

/// Returns (ctx, deny): ctx present when governed and pre-check passed
/// (post-filter still applies); deny present when the call must stop.
fn vfs_acl_precheck(
    app: &App,
    headers: &HeaderMap,
    request_id: &Value,
    name: &str,
    args: &Value,
) -> (Option<VfsAclCtx>, Option<Response>) {
    if !is_vfs_acl_tool(name) {
        return (None, None);
    }
    let principal = header_str(headers, "x-mycelium-principal").trim().to_string();
    let config = match project_acl::load() {
        project_acl::AclState::Absent => return (None, None),
        project_acl::AclState::Invalid => {
            return (None, Some(acl_deny_response(request_id, name, "acl_config_invalid", "")));
        }
        project_acl::AclState::Config(config) => config,
    };
    let Some(entry) = project_acl::entry_for(&config, &principal).cloned() else {
        return (None, None); // ungoverned: legacy desktop ACL unchanged
    };
    // Resolve desktop: explicit arg, else principal default, else a
    // single selected desktop. No resolution => fail closed.
    let desktop = args
        .get("desktop")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|d| !d.is_empty())
        .map(str::to_string)
        .or_else(|| {
            serde_json::from_str::<Value>(&app.cfg.principals_json)
                .ok()
                .and_then(|policy| {
                    policy.get(&principal)
                        .and_then(|e| e.get("default_desktop"))
                        .and_then(Value::as_str)
                        .map(str::to_string)
                })
        })
        .or_else(|| {
            let selected: Vec<String> = header_str(headers, "x-mycelium-desktops")
                .split_whitespace().map(str::to_string).collect();
            if selected.len() == 1 { selected.into_iter().next() } else { None }
        });
    let Some(desktop) = desktop else {
        project_acl::audit("vfs", &principal, "", "", "read", false,
            "acl-desktop-required", json!({"tool": name}));
        return (None, Some(acl_deny_response(request_id, name, "acl-desktop-required", "")));
    };
    let ctx = VfsAclCtx { principal: principal.clone(), entry, desktop: desktop.clone() };
    let deny = |reason: &'static str, project: &str, action: &str| {
        project_acl::audit("vfs", &principal, &desktop, project, action, false,
            reason, json!({"tool": name}));
        (None, Some(acl_deny_response(request_id, name, reason, &desktop)))
    };
    // Staged-upload continuations carry no path binding at the gateway:
    // governed principals use single-shot vfs_upload (path-checked).
    if matches!(name, "vfs_upload_chunk" | "vfs_upload_status"
        | "vfs_upload_finalize" | "vfs_upload_abort") {
        return deny("acl-upload-unbound", "", "write");
    }
    let action = if matches!(name, "vfs_mkdir" | "vfs_write" | "vfs_upload"
        | "vfs_upload_begin" | "vfs_restore") { "write" } else { "read" };
    if project_acl::decide(&ctx.entry, &principal, &desktop, "", action, None).1
        == "hard-deny-desktop" {
        return deny("hard-deny-desktop", "", action);
    }
    let path = args.get("path").and_then(Value::as_str)
        .or_else(|| args.get("prefix").and_then(Value::as_str));
    let Some(path) = path else {
        // vfs_search (name search) and cid-only vfs_read: dispatch,
        // then post-filter the response before it reaches the caller.
        return (Some(ctx), None);
    };
    if name == "vfs_list" {
        let segs = project_acl::path_segments(path).unwrap_or_default();
        if segs.is_empty()
            || segs == ["projects".to_string()]
            || segs.first().map(|s| s == "marbles-board").unwrap_or(false) {
            return deny("acl-list-enumeration", "", action);
        }
    }
    if project_acl::is_board_post_path(path) {
        // Content-scoped: read/get dispatch + post-filter parse;
        // metadata/history/diff/write on board store deny outright
        // (board_* tools are the scoped surface).
        if matches!(name, "vfs_read" | "vfs_get") {
            return (Some(ctx), None);
        }
        return deny("acl-board-store", "marbles-board", action);
    }
    if project_acl::path_segments(path)
        .map(|segs| segs.first().map(|s| s == "marbles-board").unwrap_or(false))
        .unwrap_or(false)
        && action == "write" {
        return deny("acl-board-store", "marbles-board", action);
    }
    let (allow, reason, project) =
        project_acl::decide_path(&ctx.entry, &principal, &desktop, path, action);
    project_acl::audit("vfs", &principal, &desktop, &project, action, allow,
        reason, json!({"tool": name}));
    if allow {
        (Some(ctx), None)
    } else {
        (None, Some(acl_deny_response(request_id, name, reason, &desktop)))
    }
}

/// Post-filter a governed VFS response: filter search/list entries by
/// path decide; single-object reads must pass path (and, for board
/// posts, content) decide or the whole response becomes a deny.
async fn vfs_acl_postfilter(
    ctx: &VfsAclCtx,
    request_id: &Value,
    name: &str,
    response: Response,
) -> Response {
    let (parts, body) = response.into_parts();
    let bytes = match axum::body::to_bytes(body, 16 * 1024 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => return acl_deny_response(request_id, name, "acl-postfilter", &ctx.desktop),
    };
    let Ok(mut envelope) = serde_json::from_slice::<Value>(&bytes) else {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    };
    if envelope.get("error").is_some() {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    }
    let Some(structured) = envelope
        .get_mut("result")
        .and_then(|r| r.get_mut("structuredContent"))
    else {
        return acl_deny_response(request_id, name, "acl-postfilter", &ctx.desktop);
    };
    let desktop = structured.get("desktop").and_then(Value::as_str)
        .unwrap_or(&ctx.desktop).to_string();
    let path_ok = |path: &str| {
        !project_acl::is_board_post_path(path)
            && project_acl::decide_path(&ctx.entry, &ctx.principal, &desktop, path, "read").0
    };
    match name {
        "vfs_search" | "vfs_list" => {
            let key = if name == "vfs_search" { "matches" } else { "entries" };
            let (mut allowed, mut denied) = (0usize, 0usize);
            if let Some(items) = structured.get_mut(key).and_then(Value::as_array_mut) {
                items.retain(|item| {
                    let ok = item.get("path").and_then(Value::as_str)
                        .map(path_ok).unwrap_or(false);
                    if ok { allowed += 1; } else { denied += 1; }
                    ok
                });
            }
            if let Some(object) = structured.as_object_mut() {
                object.insert("acl_filtered".into(), json!(denied));
                if object.contains_key("total") {
                    object.insert("total".into(), json!(allowed));
                }
            }
            project_acl::audit("vfs", &ctx.principal, &desktop, "", "read",
                denied == 0, if denied == 0 { "grant" } else { "filtered" },
                json!({"tool": name, "allowed": allowed, "denied": denied}));
        }
        "vfs_read" | "vfs_get" | "vfs_stat" | "vfs_history" | "vfs_diff" => {
            let path = structured.get("path").and_then(Value::as_str)
                .map(str::to_string);
            let ok = match path.as_deref() {
                Some(path) if project_acl::is_board_post_path(path) => {
                    structured.get("text").and_then(Value::as_str)
                        .map(|text| project_acl::decide_board_post(
                            &ctx.entry, &ctx.principal, &desktop, text, "read").0)
                        .unwrap_or(false)
                }
                Some(path) => path_ok(path),
                None => false,
            };
            project_acl::audit("vfs", &ctx.principal, &desktop, "", "read", ok,
                if ok { "grant" } else { "acl-postfilter" }, json!({"tool": name}));
            if !ok {
                return acl_deny_response(request_id, name, "acl-postfilter", &desktop);
            }
            return Response::from_parts(parts, axum::body::Body::from(bytes));
        }
        _ => return Response::from_parts(parts, axum::body::Body::from(bytes)),
    }
    // Rewrite both structuredContent and the duplicated content text.
    let text = serde_json::to_string_pretty(
        &envelope["result"]["structuredContent"]).unwrap_or_default();
    if let Some(content) = envelope.get_mut("result")
        .and_then(|r| r.get_mut("content"))
        .and_then(Value::as_array_mut)
    {
        for item in content.iter_mut() {
            if item.get("type").and_then(Value::as_str) == Some("text") {
                item["text"] = json!(text);
            }
        }
    }
    json_response(StatusCode::OK, envelope)
}

// ---------------------------------------------------------------------------
// Per-project ACL for projects_* spore tools (2026-12-28, Avery
// per-project/directors ACL; explicit pick 16:06 PT: JW direct on
// kurts-law only). The spore (dev.mycelium.projects, host.soil)
// receives only caller arguments — no principal/desktops — and
// trusted desktop/root/base/mount overrides, so the gateway is the
// enforcement point: desktop authorization vs principal policy
// desktops (intersected with token-selected desktops, index
// semantics), role decide (read/propose/direct/admin), override
// stripping, agent binding to the principal's nick. Governed
// entries come from MYCELIUM_MCP_PROJECT_ACL (Daniel/JM/daniel-cos,
// hard-deny kurts-*); Avery/JW entries from
// MYCELIUM_MCP_PROJECTS_ROLES so their board/index/VFS access is
// not narrowed. No entry in either config = default deny. Both
// configs absent = legacy role behaviour (desktop authorization
// and sanitization still apply); either invalid = deny all.

struct ProjectsAclCtx {
    principal: String,
    entry: Value,
    desktop: String,
}

/// (allowed desktops, default desktop) for a principal, or None
/// when the principal has no policy entry. "*" = any desktop.
fn principal_desktops(
    app: &App,
    principal: &str,
    selected: &[String],
) -> Option<(Vec<String>, Option<String>)> {
    let policy = serde_json::from_str::<Value>(&app.cfg.principals_json).ok()?;
    let entry = policy.get(principal)?;
    let default = entry
        .get("default_desktop")
        .and_then(Value::as_str)
        .map(str::to_string);
    let allowed: Vec<String> = match entry.get("desktops") {
        Some(Value::String(value)) if value == "*" => {
            if selected.is_empty() {
                vec!["*".to_string()]
            } else {
                selected.to_vec()
            }
        }
        Some(Value::Array(items)) => {
            let mut list: Vec<String> = items
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string)
                .collect();
            if !selected.is_empty() {
                list.retain(|d| selected.iter().any(|s| s == d));
            }
            list
        }
        _ => Vec::new(),
    };
    Some((allowed, default))
}

fn projects_acl_precheck(
    app: &App,
    headers: &HeaderMap,
    request_id: &Value,
    name: &str,
    args: &mut Value,
) -> (Option<ProjectsAclCtx>, Option<Response>) {
    let Some(level) = project_acl::projects_tool_level(name) else {
        return (None, None);
    };
    let principal = header_str(headers, "x-mycelium-principal")
        .trim()
        .to_string();
    let audit_deny = |desktop: &str, project: &str, reason: &'static str| {
        project_acl::audit(
            "projects",
            &principal,
            desktop,
            project,
            level,
            false,
            reason,
            json!({"tool": name}),
        );
        (
            None,
            Some(acl_deny_response(request_id, name, reason, desktop)),
        )
    };
    if principal.is_empty() {
        return audit_deny("", "", "acl-principal-required");
    }
    let governed = project_acl::load();
    let roles = project_acl::load_roles();
    if matches!(governed, project_acl::AclState::Invalid)
        || matches!(roles, project_acl::AclState::Invalid)
    {
        return audit_deny("", "", "acl_config_invalid");
    }
    let legacy = matches!(governed, project_acl::AclState::Absent)
        && matches!(roles, project_acl::AclState::Absent);
    let entry = match (&governed, &roles) {
        (project_acl::AclState::Config(config), _)
            if project_acl::entry_for(config, &principal).is_some() =>
        {
            project_acl::entry_for(config, &principal).cloned()
        }
        (_, project_acl::AclState::Config(config)) => {
            project_acl::entry_for(config, &principal).cloned()
        }
        _ => None,
    };
    if entry.is_none() && !legacy {
        return audit_deny("", "", "acl-no-project-role");
    }
    // Desktop authorization: explicit arg, else principal default,
    // else a single allowed desktop. The arg is never trusted
    // beyond membership in the principal's authorized desktops.
    let selected: Vec<String> = header_str(headers, "x-mycelium-desktops")
        .split_whitespace()
        .map(str::to_string)
        .collect();
    let Some((allowed, default_desktop)) = principal_desktops(app, &principal, &selected) else {
        return audit_deny("", "", "acl-no-principal-desktops");
    };
    let requested = args
        .get("desktop")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|d| !d.is_empty())
        .map(str::to_string);
    let desktop = match requested {
        Some(desktop) => desktop,
        None => match default_desktop.filter(|d| allowed.iter().any(|a| a == d)) {
            Some(desktop) => desktop,
            None if allowed.len() == 1 && allowed[0] != "*" => allowed[0].clone(),
            None => return audit_deny("", "", "acl-desktop-required"),
        },
    };
    if !project_acl::ident_ok(&desktop) || !(allowed.iter().any(|a| a == &desktop || a == "*")) {
        return audit_deny(&desktop, "", "acl-desktop-not-authorized");
    }
    // Sanitize: host-path overrides never reach the spore, and
    // worktree branch/path are canonical (agent/<agent>/<project>,
    // worktrees/<project>-<agent>), never caller-chosen.
    if let Some(object) = args.as_object_mut() {
        for key in ["root", "base", "mount", "vfs_root"] {
            object.remove(key);
        }
        if name == "projects_worktree_open" {
            object.remove("branch");
            object.remove("path");
        }
        object.insert("desktop".into(), json!(desktop));
    }
    let Some(entry) = entry else {
        // Legacy rollback (both configs absent): desktop
        // authorization + sanitization above still applied.
        project_acl::audit(
            "projects",
            &principal,
            &desktop,
            "",
            level,
            true,
            "legacy-no-acl-config",
            json!({"tool": name}),
        );
        return (None, None);
    };
    // Bind the worktree agent to the principal's nick (JW's marker
    // entry is agent "jw"); an admin entry may opt out with
    // bind_agent:false so Avery-seat director worktrees keep their
    // named agent.
    let bind_agent = entry
        .get("bind_agent")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let nick = project_acl::inbox_nick(&entry).to_string();
    if bind_agent
        && !nick.is_empty()
        && !matches!(name, "projects_list_projects" | "projects_preview")
    {
        if let Some(object) = args.as_object_mut() {
            object.insert("agent".into(), json!(nick));
        }
    }
    let ctx = ProjectsAclCtx {
        principal: principal.clone(),
        entry,
        desktop: desktop.clone(),
    };
    if matches!(name, "projects_list_projects" | "projects_preview") {
        // List is filtered per project in the post-filter; the
        // pre-check only stops hard-denied/expired desktops.
        let (allow, reason) = project_acl::projects_decide(&ctx.entry, &desktop, "", "admin");
        if !allow && matches!(reason, "hard-deny-desktop" | "grant-expired") {
            return audit_deny(&desktop, "", reason);
        }
        return (Some(ctx), None);
    }
    let project = args
        .get("project")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(str::to_string);
    let Some(project) = project else {
        return audit_deny(&desktop, "", "acl-project-required");
    };
    if !project_acl::ident_ok(&project) {
        return audit_deny(&desktop, "", "acl-project-invalid");
    }
    let (allow, reason) = project_acl::projects_decide(&ctx.entry, &desktop, &project, level);
    project_acl::audit(
        "projects",
        &principal,
        &desktop,
        &project,
        level,
        allow,
        reason,
        json!({"tool": name}),
    );
    if allow {
        (Some(ctx), None)
    } else {
        (
            None,
            Some(acl_deny_response(request_id, name, reason, &desktop)),
        )
    }
}

/// Post-filter list/preview: only projects the principal may read
/// survive; count is recomputed, never the unfiltered total.
async fn projects_acl_postfilter(
    ctx: &ProjectsAclCtx,
    request_id: &Value,
    name: &str,
    response: Response,
) -> Response {
    let (parts, body) = response.into_parts();
    let bytes = match axum::body::to_bytes(body, 16 * 1024 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => return acl_deny_response(request_id, name, "acl-postfilter", &ctx.desktop),
    };
    let Ok(mut envelope) = serde_json::from_slice::<Value>(&bytes) else {
        return acl_deny_response(request_id, name, "acl-postfilter", &ctx.desktop);
    };
    if envelope.get("error").is_some() {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    }
    let Some(structured) = envelope
        .get_mut("result")
        .and_then(|r| r.get_mut("structuredContent"))
    else {
        return acl_deny_response(request_id, name, "acl-postfilter", &ctx.desktop);
    };
    // The spore echoes the desktop it served; a mismatch means the
    // response is not for the authorized desktop — fail closed.
    if structured.get("desktop").and_then(Value::as_str) != Some(ctx.desktop.as_str()) {
        return acl_deny_response(request_id, name, "acl-postfilter", &ctx.desktop);
    }
    let (mut allowed, mut denied) = (0usize, 0usize);
    if let Some(items) = structured.get_mut("projects").and_then(Value::as_array_mut) {
        items.retain(|item| {
            let ok = item
                .get("name")
                .and_then(Value::as_str)
                .map(|project| {
                    project_acl::ident_ok(project)
                        && project_acl::projects_decide(&ctx.entry, &ctx.desktop, project, "read").0
                })
                .unwrap_or(false);
            if ok {
                allowed += 1;
            } else {
                denied += 1;
            }
            ok
        });
    }
    if let Some(object) = structured.as_object_mut() {
        object.insert("count".into(), json!(allowed));
        object.insert("acl_filtered".into(), json!(denied));
        // Host marker path is not the caller's business.
        object.remove("base");
    }
    project_acl::audit(
        "projects",
        &ctx.principal,
        &ctx.desktop,
        "",
        "read",
        denied == 0,
        if denied == 0 { "grant" } else { "filtered" },
        json!({"tool": name, "allowed": allowed, "denied": denied}),
    );
    let text =
        serde_json::to_string_pretty(&envelope["result"]["structuredContent"]).unwrap_or_default();
    if let Some(content) = envelope
        .get_mut("result")
        .and_then(|r| r.get_mut("content"))
        .and_then(Value::as_array_mut)
    {
        for item in content.iter_mut() {
            if item.get("type").and_then(Value::as_str) == Some("text") {
                item["text"] = json!(text);
            }
        }
    }
    json_response(StatusCode::OK, envelope)
}

// ---------------------------------------------------------------------------
// VFS pull-through on local miss (Avery, 2026-12-22: "it should pull through
// instead of just erroring; hydration should do a wider lookup before a 404").
//
// Desktop VFS roots are per-host replicas. A write lands on the origin that
// served it; a read routed to a lagging replica used to 404 even though a
// peer gateway held the entry (reproduced 2026-12-22: onboarding-key files
// written via agora-one, stat/read/search 404/empty from pris for minutes).
//
// On a local miss for a read-only vfs_* tool, ask peer gateways in parallel
// with the caller's own headers (same principal, same desktop argument), so
// the peer re-authorizes desktop+principal exactly as a direct call would.
// Pull-through can therefore never widen scope across desktops/principals:
// a path that exists only in another desktop still misses everywhere the
// caller is allowed to look. First peer hit wins and carries provenance;
// only after every reachable peer misses do we return the typed not_found,
// now listing peers checked. Unreachable peers degrade the error instead of
// silently looking like a real 404.

fn is_vfs_pullthrough_tool(name: &str) -> bool {
    matches!(
        name,
        "vfs_stat" | "vfs_read" | "vfs_get" | "vfs_list" | "vfs_search"
    )
}

/// True when a local vfs_* response is a miss worth a wider lookup:
/// a not_found error, an empty search, or an empty list under a prefix.
fn vfs_local_miss(name: &str, args: &Value, response: &Value) -> bool {
    if let Some(error) = response.get("error") {
        let code = error.get("code").and_then(Value::as_i64);
        let kind = error
            .get("data")
            .and_then(|data| data.get("kind"))
            .and_then(Value::as_str);
        return code == Some(-32005) || kind == Some("not_found");
    }
    let structured = response
        .get("result")
        .and_then(|result| result.get("structuredContent"));
    let Some(structured) = structured else {
        return false;
    };
    match name {
        "vfs_search" => structured
            .get("matches")
            .and_then(Value::as_array)
            .is_some_and(|matches| matches.is_empty()),
        "vfs_list" => {
            let prefix = args
                .get("prefix")
                .or_else(|| args.get("path"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            !prefix.is_empty()
                && structured
                    .get("entries")
                    .and_then(Value::as_array)
                    .is_some_and(|entries| entries.is_empty())
        }
        _ => false,
    }
}

/// A peer answer counts as a hit only when it is not itself a miss.
fn vfs_peer_hit(name: &str, args: &Value, response: &Value) -> bool {
    response.get("result").is_some() && !vfs_local_miss(name, args, response)
}

fn vfs_pullthrough_timeout() -> Duration {
    let ms = std::env::var("LOAM_GATEWAY_VFS_PULLTHROUGH_TIMEOUT_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(20_000)
        .clamp(1_000, 60_000);
    Duration::from_millis(ms)
}

// Circuit breaker: a flapping peer must not serialize every VFS miss into a
// full deadline wait. Three consecutive failures open the breaker for 60s.
fn vfs_peer_breaker() -> &'static std::sync::Mutex<HashMap<String, (u32, Option<Instant>)>> {
    static BREAKER: std::sync::OnceLock<
        std::sync::Mutex<HashMap<String, (u32, Option<Instant>)>>,
    > = std::sync::OnceLock::new();
    BREAKER.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn vfs_peer_circuit_open(url: &str) -> bool {
    let breaker = vfs_peer_breaker().lock().expect("breaker lock");
    breaker
        .get(url)
        .and_then(|(_, down_until)| *down_until)
        .is_some_and(|until| until > Instant::now())
}

fn vfs_peer_record(url: &str, ok: bool) {
    let mut breaker = vfs_peer_breaker().lock().expect("breaker lock");
    let entry = breaker.entry(url.to_string()).or_insert((0, None));
    if ok {
        *entry = (0, None);
    } else {
        entry.0 += 1;
        if entry.0 >= 3 {
            entry.1 = Some(Instant::now() + Duration::from_secs(60));
            entry.0 = 0;
        }
    }
}

/// Dedupe peer URLs and drop this gateway's own advertised URL: the
/// static `peer_urls` fallback can contain self, and a hop-guarded
/// self-call only wastes a round trip and pollutes `peers_checked`.
fn vfs_pullthrough_peers(peers: Vec<String>, advertise_url: Option<&str>) -> Vec<String> {
    let self_url = advertise_url.map(|url| url.trim_end_matches('/'));
    let mut peers: Vec<String> = peers
        .iter()
        .map(|url| url.trim_end_matches('/').to_string())
        .filter(|url| Some(url.as_str()) != self_url)
        .collect();
    peers.sort();
    peers.dedup();
    peers
}

async fn vfs_pull_through(
    app: &Shared,
    headers: &HeaderMap,
    request: &Value,
    request_id: &Value,
    name: &str,
    body: &Bytes,
    local: Response,
) -> Response {
    if !is_vfs_pullthrough_tool(name) || header_str(headers, "x-loam-federation-hop") == "1" {
        return local;
    }
    let args = request
        .get("params")
        .and_then(|params| params.get("arguments"))
        .cloned()
        .unwrap_or_else(|| json!({}));
    let (parts, local_body) = local.into_parts();
    let bytes = match axum::body::to_bytes(local_body, 16 * 1024 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => return Response::from_parts(parts, axum::body::Body::empty()),
    };
    let Ok(local_json) = serde_json::from_slice::<Value>(&bytes) else {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    };
    if !vfs_local_miss(name, &args, &local_json) {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    }

    let mut peers = app.peers.owners(name).await;
    if peers.is_empty() {
        peers = app.cfg.peer_urls.clone();
    }
    peers = vfs_pullthrough_peers(peers, app.cfg.advertise_url.as_deref());
    if peers.is_empty() {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    }

    let timeout = vfs_pullthrough_timeout();
    let mut handles = Vec::new();
    let mut checked: Vec<String> = Vec::new();
    let mut skipped_open: Vec<String> = Vec::new();
    for url in &peers {
        if vfs_peer_circuit_open(url) {
            skipped_open.push(url.clone());
            continue;
        }
        checked.push(url.clone());
        let http = app.http.clone();
        let url = url.clone();
        let body = body.clone();
        let headers = headers.clone();
        handles.push(tokio::spawn(async move {
            let mut builder = http
                .post(format!("{}/mcp", url.trim_end_matches('/')))
                .header("content-type", "application/json")
                .header("accept", "application/json, text/event-stream")
                .header("x-loam-federation-hop", "1")
                .timeout(timeout)
                .body(body);
            builder = forward_headers(builder, &headers);
            let outcome = match builder.send().await {
                Ok(response) => match response.bytes().await {
                    Ok(bytes) => serde_json::from_slice::<Value>(&bytes)
                        .map_err(|error| format!("invalid peer JSON: {error}")),
                    Err(error) => Err(error.to_string()),
                },
                Err(error) => Err(error.to_string()),
            };
            (url, outcome)
        }));
    }

    let mut unreachable: Vec<String> = Vec::new();
    for handle in handles {
        let Ok((url, outcome)) = handle.await else {
            continue;
        };
        match outcome {
            Ok(mut peer_json) => {
                vfs_peer_record(&url, true);
                if vfs_peer_hit(name, &args, &peer_json) {
                    info!(
                        tool = name,
                        peer = %url,
                        local_origin = %gateway_origin(),
                        "vfs pull-through hit after local miss"
                    );
                    if let Some(structured) = peer_json
                        .get_mut("result")
                        .and_then(|result| result.get_mut("structuredContent"))
                        .and_then(Value::as_object_mut)
                    {
                        structured.insert(
                            "pull_through".into(),
                            json!({
                                "served_from_peer": url,
                                "local_origin": gateway_origin(),
                                "peers_checked": checked,
                                "local_miss": true,
                            }),
                        );
                    }
                    return json_response(StatusCode::OK, peer_json);
                }
            }
            Err(error) => {
                vfs_peer_record(&url, false);
                warn!(tool = name, peer = %url, %error, "vfs pull-through peer unreachable");
                unreachable.push(url);
            }
        }
    }

    // Every reachable peer missed. Return the local typed not_found (or the
    // empty search/list), enriched so lag is distinguishable from a real
    // 404: peers checked, peers unreachable, breaker-skipped peers.
    let mut out = local_json;
    let degraded = !unreachable.is_empty() || !skipped_open.is_empty();
    if let Some(error) = out.get_mut("error").and_then(Value::as_object_mut) {
        let data = error.entry("data".to_string()).or_insert_with(|| json!({}));
        if !data.is_object() {
            *data = json!({});
        }
        if let Some(data) = data.as_object_mut() {
            data.insert("peers_checked".into(), json!(checked));
            data.insert("peers_unreachable".into(), json!(unreachable));
            data.insert("peers_circuit_open".into(), json!(skipped_open));
            data.insert("pull_through".into(), json!(true));
            data.insert("degraded".into(), json!(degraded));
            if degraded {
                data.insert("retryable".into(), json!(true));
            }
        }
    } else if let Some(structured) = out
        .get_mut("result")
        .and_then(|result| result.get_mut("structuredContent"))
        .and_then(Value::as_object_mut)
    {
        structured.insert(
            "pull_through".into(),
            json!({
                "local_miss": true,
                "peers_checked": checked,
                "peers_unreachable": unreachable,
                "peers_circuit_open": skipped_open,
                "degraded": degraded,
            }),
        );
    }
    let _ = request_id;
    json_response(parts.status, out)
}

async fn peer_tool_call(
    app: &Shared,
    headers: &HeaderMap,
    request_id: &Value,
    name: &str,
    body: &Bytes,
) -> Option<Response> {
    if header_str(headers, "x-loam-federation-hop") == "1" {
        return None;
    }
    let owners = app.peers.owners(name).await;
    if owners.is_empty() {
        return None;
    }
    let mut last_error = None;
    for url in owners {
        let mut builder = app
            .http
            .post(format!("{}/mcp", url.trim_end_matches('/')))
            .header("content-type", "application/json")
            .header("accept", "application/json, text/event-stream")
            .header("x-loam-federation-hop", "1")
            .body(body.clone());
        builder = forward_headers(builder, headers);
        match builder.send().await {
            Ok(response) => {
                let status = response.status();
                let content_type = response.headers().get("content-type").cloned();
                let retry_after = response.headers().get("retry-after").cloned();
                let bytes = match response.bytes().await {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        last_error = Some(error.to_string());
                        continue;
                    }
                };
                let mut out = Response::new(axum::body::Body::from(bytes));
                *out.status_mut() =
                    StatusCode::from_u16(status.as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
                if let Some(value) = content_type {
                    out.headers_mut()
                        .insert(HeaderName::from_static("content-type"), value);
                }
                if let Some(value) = retry_after {
                    out.headers_mut()
                        .insert(HeaderName::from_static("retry-after"), value);
                }
                if let Ok(value) = HeaderValue::from_str(&url) {
                    out.headers_mut()
                        .insert(HeaderName::from_static("x-loam-peer"), value);
                }
                return Some(out);
            }
            Err(error) => {
                last_error = Some(error.to_string());
                continue;
            }
        }
    }
    app.metrics.upstream_errors.fetch_add(1, Ordering::Relaxed);
    Some(json_response(
        StatusCode::SERVICE_UNAVAILABLE,
        rpc_error(
            request_id.clone(),
            -32011,
            format!("tool `{name}` is only hosted by unreachable Loam peer(s)"),
            Some(json!({
                "tool": name,
                "dependency": "peer",
                "kind": "dependency_unavailable",
                "retryable": true,
                "outcome_unknown": true,
                "upstream_status": 503,
                "error": last_error,
            })),
            Some("dependency_unavailable"),
        ),
    ))
}

fn local_initialize(request_id: &Value) -> Response {
    json_response(
        StatusCode::OK,
        json!({
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "protocolVersion": "2024-11-05",
                "capabilities": {"tools": {"listChanged": true}, "resources": {"subscribe": false, "listChanged": false}},
                "serverInfo": {"name": "loam-mcp", "version": "0.1.0"},
                "instructions": "Use agents_* for Mycelium sessions, tasks_* for bounded task state, providers_* and journals_* for native capabilities, and tasks_manifest for the exported command contract."
            }
        }),
    )
}

fn local_resources_list(headers: &HeaderMap, request_id: &Value) -> Response {
    if let Some(resp) = identity_gate(headers) {
        return resp;
    }
    json_response(
        StatusCode::OK,
        json!({"jsonrpc":"2.0","id":request_id,"result":{"resources":[]}}),
    )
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
            | "loam_image_attach"
            | "loam_image_read"
            | "loam_image_plan"
            | "vfs_list"
            | "vfs_stat"
            | "vfs_read"
            | "vfs_search"
            | "vfs_get"
            | "vfs_history"
            | "vfs_diff"
            | "docs_list"
            | "docs_read"
            | "sheets_read"
            | "desktops_list"
            | "sessions_list"
            | "sessions_search"
            | "sessions_transcript"
            | "spores_list"
            | "spores_inspect"
            | "store_catalog"
            | "store_search"
            | "store_installed"
            | "store_plan"
            | "store_reviews"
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
        ("allow_write", "MYCELIUM_MCP_ALLOW_WRITE"),
        ("allow_sensitive", "MYCELIUM_MCP_ALLOW_SENSITIVE"),
        ("write_task_projects", "MYCELIUM_MCP_WRITE_TASK_PROJECTS"),
        ("acp_origin", "MYCELIUM_ACP_ORIGIN"),
        ("acp_origins", "MYCELIUM_ACP_ORIGINS"),
        ("acp_transport", "MYCELIUM_ACP_TRANSPORT"),
        ("vfs_root", "MYCELIUM_VFS_ROOT"),
        ("geode_socket", "GEODE_SOCKET"),
        ("thesus_bin", "MYCELIUM_THESEUS_BIN"),
        ("thesus_records", "MYCELIUM_THESEUS_RECORDS"),
        ("thesus_workspace", "MYCELIUM_THESEUS_WORKSPACE"),
        ("librarian", "MYCELIUM_LIBRARIAN"),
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

fn restrict_wit_desktops(env: &mut Value, principal: &str, selected: &[String]) {
    let Some(raw) = env.get("principals").and_then(Value::as_str) else {
        return;
    };
    let Ok(mut principals) = serde_json::from_str::<Value>(raw) else {
        return;
    };
    let Some(entry) = principals.get_mut(principal) else {
        return;
    };
    let allowed: Vec<String> = match entry.get("desktops") {
        Some(Value::Array(items)) => items
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        _ => selected.to_vec(),
    };
    let constrained: Vec<String> = selected
        .iter()
        .filter(|desktop| allowed.iter().any(|item| item == *desktop))
        .cloned()
        .collect();
    entry["desktops"] = json!(constrained);
    let default = entry
        .get("default_desktop")
        .and_then(Value::as_str)
        .unwrap_or("");
    if !constrained.iter().any(|desktop| desktop == default) {
        entry["default_desktop"] = constrained
            .first()
            .map(|desktop| json!(desktop))
            .unwrap_or(Value::Null);
    }
    if let Some(object) = env.as_object_mut() {
        object.insert("principals".into(), json!(principals.to_string()));
    }
}

fn native_whoami(headers: &HeaderMap, request_id: &Value) -> Response {
    let auth = match authorize_local(headers, "auth_whoami") {
        Ok(auth) => auth,
        Err(response) => return response,
    };
    let scopes = header_str(headers, "x-mycelium-scopes")
        .split_whitespace()
        .collect::<Vec<_>>();
    let selected_desktops = header_str(headers, "x-mycelium-desktops")
        .split_whitespace()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let desktop_restricted = !selected_desktops.is_empty();
    let desktops = if desktop_restricted {
        selected_desktops
    } else {
        let env = wit_context_env();
        let mut out = Vec::new();
        if let Some(raw) = env.get("principals").and_then(Value::as_str) {
            if let Ok(principals) = serde_json::from_str::<Value>(raw) {
                if let Some(value) = principals
                    .get(&auth.principal)
                    .and_then(|entry| entry.get("desktops"))
                {
                    match value {
                        Value::Array(items) => {
                            out = items
                                .iter()
                                .filter_map(Value::as_str)
                                .map(str::to_owned)
                                .collect();
                        }
                        Value::String(value) if value == "*" => out.push("*".into()),
                        _ => {}
                    }
                }
            }
        }
        out
    };
    tool_value_response(
        request_id,
        json!({
            "authenticated": true,
            "principal": auth.principal,
            "email": header_str(headers, "x-mycelium-principal"),
            "issuer": header_str(headers, "x-mycelium-issuer"),
            "subject": header_str(headers, "x-mycelium-subject"),
            "client_id": header_str(headers, "x-mycelium-client"),
            "audience": header_str(headers, "x-mycelium-audience"),
            "tenant": header_str(headers, "x-mycelium-tenant"),
            "scopes": scopes,
            "desktops": desktops,
            "desktop_restricted": desktop_restricted,
        }),
    )
}

fn wit_context(headers: &HeaderMap, auth: &AuthEntry, request_id: &Value) -> Value {
    let header = |name: &str| {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string()
    };
    let selected_desktops = header("x-mycelium-desktops")
        .split_whitespace()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let mut env = wit_context_env();
    if !selected_desktops.is_empty() {
        restrict_wit_desktops(&mut env, &auth.principal, &selected_desktops);
    }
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
        "env": env,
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

fn loam_invalid_params(request_id: &Value, tool: &str, message: &str) -> Response {
    json_response(
        StatusCode::OK,
        rpc_error(
            request_id.clone(),
            -32602,
            message,
            Some(json!({"tool": tool})),
            Some("invalid"),
        ),
    )
}

fn loam_image_id<'a>(args: &'a Value, default: &'a str) -> Result<&'a str, &'static str> {
    let image = args
        .get("image")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or(default);
    if image.len() > 80 {
        return Err("image id is bounded to 80 bytes");
    }
    Ok(image)
}

fn validate_loam_image_path(path: &str) -> Result<(), &'static str> {
    if path.trim().is_empty() || path.len() > 512 {
        return Err("path must be 1..512 bytes");
    }
    if path.starts_with('/')
        || path.contains('\0')
        || path.contains('\n')
        || path.contains('\r')
        || path.split('/').any(|segment| segment == "..")
    {
        return Err("path must be relative and must not contain '..' or control characters");
    }
    Ok(())
}
fn validate_loam_spore_path(path: &str) -> Result<(), String> {
    if path.trim().is_empty() || path.len() > 1024 {
        return Err("spore path must be 1..1024 bytes".into());
    }
    if !path.starts_with('/')
        || path.contains('\0')
        || path.contains('\n')
        || path.contains('\r')
        || path.split('/').any(|segment| segment == "..")
    {
        return Err(
            "spore path must be an absolute path without '..' or control characters".into(),
        );
    }
    if let Ok(roots) = std::env::var("LOAM_GATEWAY_SPORE_ROOTS") {
        let allowed: Vec<&str> = roots
            .split(':')
            .map(str::trim)
            .filter(|root| !root.is_empty())
            .collect();
        if !allowed.is_empty()
            && !allowed.iter().any(|root| {
                let root = root.trim_end_matches('/');
                path == root || path.starts_with(&format!("{root}/"))
            })
        {
            return Err(format!(
                "spore path is outside LOAM_GATEWAY_SPORE_ROOTS ({})",
                allowed.join(":")
            ));
        }
    }
    Ok(())
}

fn validate_loam_image_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() || name.len() > 80 {
        return Err("image id must be 1..80 bytes");
    }
    if !name
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-'))
    {
        return Err("image id may only contain ASCII letters, digits, '.', '_' or '-'");
    }
    Ok(())
}

fn default_loam_image_id(spore: &str) -> String {
    let base = std::path::Path::new(spore)
        .file_name()
        .and_then(|value| value.to_str())
        .unwrap_or("image");
    let mut id: String = base
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-') {
                ch
            } else {
                '-'
            }
        })
        .collect();
    while id.starts_with('-') || id.starts_with('.') {
        id.remove(0);
    }
    if id.is_empty() {
        id.push_str("image");
    }
    id.truncate(80);
    id
}

fn validate_loam_context(context: &str) -> Result<(), &'static str> {
    if context.trim().is_empty() || context.len() > 120 {
        return Err("context must be 1..120 bytes");
    }
    if !context
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '_' | '-' | ':'))
    {
        return Err("context may only contain ASCII letters, digits, '.', '_', '-' or ':'");
    }
    Ok(())
}

fn parse_soil_encoded_json(text: &str) -> Result<Value, String> {
    let trimmed = text.trim();
    let decoded = if trimmed.starts_with('"') {
        serde_json::from_str::<String>(trimmed).map_err(|error| error.to_string())?
    } else {
        trimmed.to_string()
    };
    serde_json::from_str::<Value>(&decoded).map_err(|error| error.to_string())
}

fn eval_result_text(value: &Value) -> Option<&str> {
    value.get("result").and_then(Value::as_str)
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
        "loam_image_attach" => {
            let image = match loam_image_id(&args, app.loam.image()) {
                Ok(image) => image,
                Err(message) => return loam_invalid_params(request_id, name, message),
            };
            match app.loam.status_image(image).await {
                Ok(data) => {
                    let view = data.get("view").cloned().unwrap_or(Value::Null);
                    let runtime = data.get("runtime").cloned().unwrap_or(Value::Null);
                    let child_alive = runtime
                        .get("result")
                        .and_then(|result| result.get("child_alive"))
                        .and_then(Value::as_bool);
                    tool_value_response(
                        request_id,
                        json!({
                            "provider": "loam",
                            "origin": "agora-one",
                            "image": image,
                            "attached": true,
                            "persistent": true,
                            "child_alive": child_alive,
                            "view": view,
                            "runtime": runtime,
                            "repl": {
                                "eval_tool": "loam_image_eval",
                                "read_tool": "loam_image_read",
                                "edit_tool": "loam_image_edit",
                                "codemode": [
                                    "codemode/read-file",
                                    "codemode/write-file",
                                    "codemode/exec",
                                    "codemode/reload",
                                    "codemode/list-artifacts",
                                    "codemode/done"
                                ],
                                "note": "Attachment is stateless because the image stays live in loamd. Use this image id with loam_image_eval, loam_image_read, or loam_image_edit."
                            }
                        }),
                    )
                }
                Err(error) => loam_error_response(request_id, name, error),
            }
        }
        "loam_image_read" => {
            let image = match loam_image_id(&args, app.loam.image()) {
                Ok(image) => image,
                Err(message) => return loam_invalid_params(request_id, name, message),
            };
            let path = args.get("path").and_then(Value::as_str).unwrap_or("");
            if let Err(message) = validate_loam_image_path(path) {
                return loam_invalid_params(request_id, name, message);
            }
            let source = format!("(json-encode (codemode/read-file {}))", soil_string(path));
            match app
                .loam
                .eval_image(image, &source, Some(&auth.principal), None)
                .await
            {
                Ok(result) => match eval_result_text(&result)
                    .ok_or_else(|| "image eval returned no result text".to_string())
                    .and_then(parse_soil_encoded_json)
                {
                    Ok(Value::String(content)) => tool_value_response(
                        request_id,
                        json!({
                            "provider": "loam",
                            "image": image,
                            "path": path,
                            "media_type": "text/plain",
                            "content": content,
                            "bytes": content.len(),
                        }),
                    ),
                    Ok(other) => json_response(
                        StatusCode::OK,
                        rpc_error(
                            request_id.clone(),
                            -32004,
                            "image read did not return text content",
                            Some(
                                json!({"tool": name, "image": image, "path": path, "value": other}),
                            ),
                            Some("unavailable"),
                        ),
                    ),
                    Err(error) => json_response(
                        StatusCode::OK,
                        rpc_error(
                            request_id.clone(),
                            -32004,
                            format!("image read result was not valid JSON: {error}"),
                            Some(json!({"tool": name, "image": image, "path": path})),
                            Some("unavailable"),
                        ),
                    ),
                },
                Err(error) => loam_error_response(request_id, name, error),
            }
        }
        "loam_image_edit" => {
            let image = match loam_image_id(&args, app.loam.image()) {
                Ok(image) => image,
                Err(message) => return loam_invalid_params(request_id, name, message),
            };
            let path = args.get("path").and_then(Value::as_str).unwrap_or("");
            if let Err(message) = validate_loam_image_path(path) {
                return loam_invalid_params(request_id, name, message);
            }
            let content = args.get("content").and_then(Value::as_str).unwrap_or("");
            if content.len() > 32768 {
                return loam_invalid_params(request_id, name, "content is bounded to 32768 bytes");
            }
            let source = format!(
                "(let ((r (codemode/write-file {} {}))) (if (ok? r) (json-encode (list (list :ok #t) (list :path {}) (list :bytes {}))) (str \"Error: \" r)))",
                soil_string(path),
                soil_string(content),
                soil_string(path),
                content.len()
            );
            if source.len() > 32 * 1024 {
                return loam_invalid_params(
                    request_id,
                    name,
                    "encoded edit source is bounded to 32768 bytes; split the edit or use loam_image_eval",
                );
            }
            let expected = args.get("expect_generation").and_then(Value::as_u64);
            match app
                .loam
                .eval_image(image, &source, Some(&auth.principal), expected)
                .await
            {
                Ok(result) => match eval_result_text(&result)
                    .ok_or_else(|| "image eval returned no result text".to_string())
                    .and_then(parse_soil_encoded_json)
                {
                    Ok(Value::Object(object)) => tool_value_response(
                        request_id,
                        json!({
                            "provider": "loam",
                            "image": image,
                            "path": path,
                            "bytes": content.len(),
                            "written": true,
                            "actor": auth.principal,
                            "result": object,
                        }),
                    ),
                    Ok(other) => json_response(
                        StatusCode::OK,
                        rpc_error(
                            request_id.clone(),
                            -32004,
                            "image edit returned an unexpected result",
                            Some(
                                json!({"tool": name, "image": image, "path": path, "value": other}),
                            ),
                            Some("unavailable"),
                        ),
                    ),
                    Err(error) => json_response(
                        StatusCode::OK,
                        rpc_error(
                            request_id.clone(),
                            -32004,
                            format!("image edit result was not valid JSON: {error}"),
                            Some(json!({"tool": name, "image": image, "path": path})),
                            Some("unavailable"),
                        ),
                    ),
                },
                Err(error) => loam_error_response(request_id, name, error),
            }
        }
        "loam_image_eval" => {
            let source = args
                .get("source")
                .and_then(Value::as_str)
                .unwrap_or("")
                .trim();
            if source.is_empty() || source.len() > 32 * 1024 {
                return loam_invalid_params(request_id, name, "source must be 1..32768 bytes");
            }
            let image = match loam_image_id(&args, app.loam.image()) {
                Ok(image) => image,
                Err(message) => return loam_invalid_params(request_id, name, message),
            };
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
        "loam_image_plan" => {
            let spore = args
                .get("spore")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if let Err(message) = validate_loam_spore_path(spore) {
                return loam_invalid_params(request_id, name, &message);
            }
            match app.loam.plan_image(spore).await {
                Ok(plan) => tool_value_response(
                    request_id,
                    json!({
                        "provider": "loam",
                        "origin": "agora-one",
                        "spore": spore,
                        "plan": plan,
                    }),
                ),
                Err(error) => loam_error_response(request_id, name, error),
            }
        }
        "loam_image_start" => {
            let spore = args
                .get("spore")
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            if let Err(message) = validate_loam_spore_path(spore) {
                return loam_invalid_params(request_id, name, &message);
            }
            let provided = args
                .get("image")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty());
            let image = provided
                .map(str::to_owned)
                .unwrap_or_else(|| default_loam_image_id(spore));
            if let Err(message) = validate_loam_image_name(&image) {
                return loam_invalid_params(request_id, name, message);
            }
            let context = args
                .get("context")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|value| !value.is_empty());
            if let Some(context) = context {
                if let Err(message) = validate_loam_context(context) {
                    return loam_invalid_params(request_id, name, message);
                }
            }
            match app.loam.start_image(&image, spore, context).await {
                Ok(started) => tool_value_response(
                    request_id,
                    json!({
                        "provider": "loam",
                        "origin": "agora-one",
                        "image": image,
                        "spore": spore,
                        "started": true,
                        "result": started,
                    }),
                ),
                Err(error) => loam_error_response(request_id, name, error),
            }
        }
        "loam_image_stop" => {
            let image = match loam_image_id(&args, app.loam.image()) {
                Ok(image) => image,
                Err(message) => return loam_invalid_params(request_id, name, message),
            };
            if let Err(message) = validate_loam_image_name(image) {
                return loam_invalid_params(request_id, name, message);
            }
            match app.loam.stop_image(image).await {
                Ok(stopped) => tool_value_response(
                    request_id,
                    json!({
                        "provider": "loam",
                        "origin": "agora-one",
                        "image": image,
                        "stopped": true,
                        "result": stopped,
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

async fn authorize(_app: &Shared, headers: &HeaderMap, tool: &str) -> Result<AuthEntry, Response> {
    authorize_local(headers, tool)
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

/// Authorization for the loopback Node backend. The backend gate accepts its
/// static token or a signed delegation, not the caller's OAuth bearer; the
/// gateway has already authenticated the caller (fpl-auth vouch) and checked
/// scope/consent, and identity travels in the x-mycelium-* headers the
/// backend rechecks. Peer/external forwarding keeps the caller bearer and
/// never sees this token.
fn upstream_authorization(caller: Option<&str>, configured: Option<&str>) -> Option<String> {
    match configured.map(str::trim).filter(|value| !value.is_empty()) {
        Some(token) => Some(format!("Bearer {token}")),
        None => caller.map(str::to_string),
    }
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

fn external_principal_allowed(allow: &[String], principal: &str) -> bool {
    allow.is_empty()
        || allow
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(principal.trim()))
}

fn external_bearer_token(
    env_name: Option<&str>,
    file_path: Option<&str>,
) -> Result<Option<String>, String> {
    if let Some(path) = file_path {
        let raw = std::fs::read_to_string(path)
            .map_err(|error| format!("credential file {path}: {error}"))?;
        let token = raw.trim();
        if token.is_empty() {
            return Err(format!("credential file {path} is empty"));
        }
        return Ok(Some(token.to_string()));
    }
    if let Some(name) = env_name {
        let raw = std::env::var(name)
            .map_err(|_| format!("credential env {name} is not set"))?;
        let token = raw.trim();
        if token.is_empty() {
            return Err(format!("credential env {name} is empty"));
        }
        return Ok(Some(token.to_string()));
    }
    Ok(None)
}

async fn post_external_mcp(
    http: &reqwest::Client,
    url: &str,
    bearer_token: Option<&str>,
    payload: &Value,
    timeout: Option<Duration>,
) -> Result<Value, String> {
    let mut request = http
        .post(url)
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream")
        .header("mcp-session-id", "loam-gateway-external")
        .json(payload);
    if let Some(token) = bearer_token {
        request = request.header("authorization", format!("Bearer {token}"));
    }
    if let Some(timeout) = timeout {
        request = request.timeout(timeout);
    }
    let response = request
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status();
    let content_type = response
        .headers()
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let text = response.text().await.map_err(|error| error.to_string())?;
    if !status.is_success() {
        return Err(format!(
            "HTTP {status}: {}",
            text.chars().take(200).collect::<String>()
        ));
    }
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err("empty MCP response".into());
    }
    if let Ok(value) = serde_json::from_str::<Value>(trimmed) {
        return Ok(value);
    }
    let mut last = None;
    for line in trimmed.lines() {
        if let Some(data) = line.trim_start().strip_prefix("data:") {
            let data = data.trim();
            if !data.is_empty() && data != "[DONE]" {
                if let Ok(value) = serde_json::from_str::<Value>(data) {
                    last = Some(value);
                }
            }
        }
    }
    last.ok_or_else(|| format!("MCP response was not JSON/SSE ({content_type})"))
}

/// Per-provider catalog deadline. Catalog aggregation must never inherit
/// the 100s upstream tool-call timeout serially per provider (that was
/// the 60-160s tools/list health failure, 2026-12-25 Lane C).
fn external_catalog_timeout() -> Duration {
    let ms = std::env::var("LOAM_GATEWAY_EXTERNAL_CATALOG_TIMEOUT_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(5_000)
        .clamp(500, 30_000);
    Duration::from_millis(ms)
}

async fn fetch_external_catalog(
    app: &Shared,
    force: bool,
) -> Result<(ExternalCatalog, SwrMeta), String> {
    if app.cfg.external_mcp_providers.is_empty() {
        return Ok((ExternalCatalog::default(), empty_meta()));
    }
    let app = app.clone();
    let slot = app.external_catalog.clone();
    slot.get(force, move || async move {
        fetch_external_providers(&app).await
    })
    .await
}

async fn fetch_external_providers(app: &Shared) -> Result<ExternalCatalog, String> {
    let request = json!({
        "jsonrpc": "2.0",
        "id": "external-catalog",
        "method": "tools/list",
        "params": {}
    });
    let timeout = external_catalog_timeout();
    // Providers in parallel, each with its own short deadline: worst case
    // is one timeout, not providers x upstream_timeout.
    let mut handles = Vec::new();
    for provider in &app.cfg.external_mcp_providers {
        let http = app.http.clone();
        let provider = provider.clone();
        let request = request.clone();
        handles.push(tokio::spawn(async move {
            let token = external_bearer_token(
                provider.bearer_token_env.as_deref(),
                provider.bearer_token_file.as_deref(),
            )
            .map_err(|error| format!("{}: {error}", provider.id))?;
            let value = post_external_mcp(
                &http,
                &provider.url,
                token.as_deref(),
                &request,
                Some(timeout),
            )
            .await
            .map_err(|error| format!("{}: {error}", provider.id))?;
            let tools = value
                .get("result")
                .and_then(|result| result.get("tools"))
                .and_then(Value::as_array)
                .cloned()
                .ok_or_else(|| format!("{}: tools/list returned no tools array", provider.id))?;
            Ok::<_, String>((provider, tools))
        }));
    }
    let mut out = ExternalCatalog {
        fetched_at: Some(Instant::now()),
        tools: Vec::new(),
        routes: HashMap::new(),
    };
    let mut errors = Vec::new();
    let mut failed_providers: Vec<String> = Vec::new();
    for handle in handles {
        match handle.await {
            Ok(Ok((provider, tools))) => {
                for tool in &tools {
                    let Some(upstream_name) = tool.get("name").and_then(Value::as_str) else {
                        continue;
                    };
                    let exposed_name = format!("{}{}", provider.prefix, upstream_name);
                    if out.routes.contains_key(&exposed_name) {
                        continue;
                    }
                    let mut exposed_tool = tool.clone();
                    if let Some(object) = exposed_tool.as_object_mut() {
                        object.insert("name".into(), Value::String(exposed_name.clone()));
                    }
                    out.routes.insert(
                        exposed_name,
                        ExternalRoute {
                            provider_id: provider.id.clone(),
                            url: provider.url.clone(),
                            upstream_name: upstream_name.to_string(),
                            allow_principals: provider.allow_principals.clone(),
                            bearer_token_env: provider.bearer_token_env.clone(),
                            bearer_token_file: provider.bearer_token_file.clone(),
                        },
                    );
                    out.tools.push(exposed_tool);
                }
            }
            Ok(Err(error)) => {
                // Provider id is the prefix before ": " in our error format.
                if let Some((id, _)) = error.split_once(": ") {
                    failed_providers.push(id.to_string());
                }
                errors.push(error);
            }
            Err(join_error) => errors.push(format!("catalog fetch panicked: {join_error}")),
        }
    }
    if out.tools.is_empty() && !errors.is_empty() {
        // Total failure: SWR keeps serving the stale catalog (or the
        // negative-cached error when cold) instead of an empty list.
        return Err(errors.join("; "));
    }
    if !errors.is_empty() {
        warn!(errors = %errors.join("; "), "external catalog partial; retaining failed providers' previous tools");
        // Retain previous tools/routes for providers that just failed, so
        // one slow provider does not flap its tools out of the catalog.
        if let Some((previous, _)) = app.external_catalog.peek().await {
            for (name, route) in previous.routes {
                if failed_providers.iter().any(|id| id == &route.provider_id)
                    && !out.routes.contains_key(&name)
                {
                    if let Some(tool) = previous
                        .tools
                        .iter()
                        .find(|tool| tool.get("name").and_then(Value::as_str) == Some(&name))
                    {
                        out.tools.push(tool.clone());
                    }
                    out.routes.insert(name, route);
                }
            }
        }
    }
    Ok(out)
}

async fn external_tool_call(
    app: &Shared,
    headers: &HeaderMap,
    request: &Value,
    request_id: &Value,
    name: &str,
) -> Response {
    if let Err(response) = authorize_local(headers, name) {
        return response;
    }
    let mut route = app
        .external_catalog
        .peek()
        .await
        .and_then(|(catalog, _)| catalog.routes.get(name).cloned());
    if route.is_none() {
        if let Ok((catalog, _)) = fetch_external_catalog(app, false).await {
            route = catalog.routes.get(name).cloned();
        }
    }
    if route.is_none() {
        if let Ok((catalog, _)) = fetch_external_catalog(app, true).await {
            route = catalog.routes.get(name).cloned();
        }
    }
    let Some(route) = route else {
        return json_response(
            StatusCode::OK,
            rpc_error(
                request_id.clone(),
                -32601,
                format!("unknown or unsupported tool: {name}"),
                Some(json!({"tool": name})),
                Some("not_found"),
            ),
        );
    };
    let principal = header_str(headers, "x-mycelium-principal").trim();
    if !external_principal_allowed(&route.allow_principals, principal) {
        return json_response(
            StatusCode::OK,
            rpc_error(
                request_id.clone(),
                -32003,
                "tool is not authorized for this principal",
                Some(json!({"tool": name, "provider": route.provider_id})),
                Some("authorization"),
            ),
        );
    }
    let token = match external_bearer_token(
        route.bearer_token_env.as_deref(),
        route.bearer_token_file.as_deref(),
    ) {
        Ok(token) => token,
        Err(error) => {
            warn!(%error, tool = name, provider = %route.provider_id, "external MCP credential unavailable");
            return json_response(
                StatusCode::BAD_GATEWAY,
                rpc_error(
                    request_id.clone(),
                    -32011,
                    format!("external MCP credential unavailable: {error}"),
                    Some(json!({
                        "kind": "dependency_unavailable",
                        "retryable": false,
                        "tool": name,
                        "provider": route.provider_id
                    })),
                    Some("dependency_unavailable"),
                ),
            );
        }
    };
    let mut upstream_request = request.clone();
    if let Some(params) = upstream_request
        .get_mut("params")
        .and_then(Value::as_object_mut)
    {
        params.insert("name".into(), Value::String(route.upstream_name.clone()));
    }
    match post_external_mcp(&app.http, &route.url, token.as_deref(), &upstream_request, None).await {
        Ok(value) => {
            let mut response = json_response(StatusCode::OK, value);
            response.headers_mut().insert(
                HeaderName::from_static("x-loam-gateway"),
                HeaderValue::from_static("external"),
            );
            response
        }
        Err(error) => {
            warn!(%error, tool = name, provider = %route.provider_id, upstream = %route.url, "external MCP call failed");
            json_response(
                StatusCode::BAD_GATEWAY,
                rpc_error(
                    request_id.clone(),
                    -32011,
                    format!("external MCP upstream unavailable: {error}"),
                    Some(json!({
                        "kind": "dependency_unavailable",
                        "retryable": true,
                        "outcome_unknown": true,
                        "upstream_status": 502,
                        "tool": name,
                        "provider": route.provider_id,
                        "upstream": route.url
                    })),
                    Some("dependency_unavailable"),
                ),
            )
        }
    }
}

async fn proxy(
    app: &Shared,
    headers: &HeaderMap,
    body: &Bytes,
    control: bool,
    merge_catalog: bool,
    replay_safe: bool,
    request_id: &Value,
    tool: Option<&str>,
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
        let configured_token = std::env::var("LOAM_GATEWAY_UPSTREAM_TOKEN")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .or_else(|| std::env::var("MYCELIUM_MCP_TOKEN").ok());
        // reqwest header() appends: drop the caller bearer before forwarding
        // or the backend sees a duplicated Authorization and rejects it.
        let mut forward = headers.clone();
        if configured_token
            .as_deref()
            .is_some_and(|value| !value.trim().is_empty())
        {
            forward.remove("authorization");
        }
        builder = forward_headers(builder, &forward);
        if let Some(authorization) = upstream_authorization(
            headers.get("authorization").and_then(|value| value.to_str().ok()),
            configured_token.as_deref(),
        ) {
            builder = builder.header("authorization", authorization);
        }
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
                            request_id.clone(),
                            -32011,
                            format!("upstream body failed: {error}"),
                            Some(json!({
                                "kind": "dependency_unavailable",
                                "retryable": true,
                                "outcome_unknown": !replay_safe,
                                "upstream_status": 502,
                                "tool": tool,
                                "upstream": upstream.url
                            })),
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
            let bytes = if matches!(status.as_u16(), 502 | 503 | 504)
                && !is_rpc_error_body(&bytes)
            {
                Bytes::from(
                    serde_json::to_vec(&rpc_error(
                        request_id.clone(),
                        -32011,
                        format!("upstream returned HTTP {}", status.as_u16()),
                        Some(json!({
                            "kind": "dependency_unavailable",
                            "retryable": true,
                            "outcome_unknown": !replay_safe,
                            "upstream_status": status.as_u16(),
                            "tool": tool,
                            "upstream": upstream.url
                        })),
                        Some("dependency_unavailable"),
                    ))
                    .unwrap_or_else(|_| b"{}".to_vec()),
                )
            } else {
                bytes
            };
            let mut response = Response::new(axum::body::Body::from(bytes));
            *response.status_mut() = status;
            copy_header(&response_headers, response.headers_mut(), "content-type");
            copy_header(&response_headers, response.headers_mut(), "x-request-id");
            if !response.headers().contains_key("x-request-id") {
                copy_header(headers, response.headers_mut(), "x-request-id");
            }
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
                    request_id.clone(),
                    -32011,
                    format!("upstream unavailable: {error}"),
                    Some(json!({
                        "kind": "dependency_unavailable",
                        "retryable": true,
                        "outcome_unknown": !replay_safe,
                        "upstream_status": 502,
                        "tool": tool,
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

fn gateway_origin() -> String {
    for name in ["MYCELIUM_MCP_ORIGIN", "HOSTNAME"] {
        if let Ok(value) = std::env::var(name) {
            let value = value.trim();
            if !value.is_empty() {
                return value.to_string();
            }
        }
    }
    std::fs::read_to_string("/etc/hostname")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "gateway".to_string())
}

fn rpc_error_defaults(
    code: i64,
    message: &str,
    kind: Option<&str>,
) -> (String, &'static str, &'static str, bool) {
    let lower = message.to_ascii_lowercase();
    if lower.contains("inference")
        && (lower.contains("fail") || lower.contains("error") || lower.contains("unavailable"))
    {
        return (
            "inference_failed".to_string(),
            "Upstream inference provider/config failed on the serving host; the opaque message alone does not distinguish credential, quota, or provider outage.",
            "Check directors_inference_get, the host Bifrost/Geode reference, and provider quota before retrying; report the sanitized last failure from the server.",
            false,
        );
    }
    let (default_kind, cause, remediation, retryable) = match code {
        -32700 => (
            "parse_error",
            "Request body is not valid JSON.",
            "Fix the request JSON; do not retry unchanged.",
            false,
        ),
        -32600 => (
            "invalid_request",
            "Request is not a valid JSON-RPC/MCP request.",
            "Fix method/params shape per the tool schema; do not retry unchanged.",
            false,
        ),
        -32601 => (
            "unknown_tool",
            "Tool absent from the serving gateway catalog (federation/routing gap); the backend may implement it.",
            "Verify with tools/list; report the gateway catalog/routing gap for this tool. Do not retry.",
            false,
        ),
        -32602 => (
            "invalid_params",
            "Arguments failed server-side validation.",
            "Correct arguments against the tool inputSchema and resend.",
            false,
        ),
        -32001 => (
            "unauthorized",
            "Gateway rejected the credential or authenticated identity is incomplete.",
            "Re-authenticate with a credential for this resource/scope; do not retry unchanged.",
            false,
        ),
        -32003 => (
            "forbidden_scope",
            "Principal lacks the scope/grant/consent/placement needed on this origin.",
            "Read data (allowed_*/required/pinned_projects); an owner must change the grant. Do not retry unchanged.",
            false,
        ),
        -32004 => (
            "not_configured",
            "Required server configuration, origin, or state is missing on the serving host.",
            "Report the missing piece named in message/data to the host owner; do not retry until it is configured.",
            false,
        ),
        -32005 => (
            "not_found",
            "The named object does not exist in the authorized scope.",
            "Verify the id with a list/search call; do not retry the same id.",
            false,
        ),
        -32006 => (
            "conflict",
            "State changed under the call (revision CAS, cycle, or stale catalog).",
            "Re-read current state/revision, then retry with fresh values.",
            true,
        ),
        -32007 => (
            "too_large",
            "Input exceeds a server size/count bound.",
            "Shrink or split the input to the bound named in the message.",
            false,
        ),
        -32008 => (
            "busy",
            "Connector state is busy.",
            "Retry after a short backoff; verify writes before replaying them.",
            true,
        ),
        -32009 => (
            "integrity_mismatch",
            "Digest/media/integrity check failed against the bound artifact.",
            "Re-stage/re-read the artifact and retry with matching digest/media.",
            false,
        ),
        -32010 => (
            "precondition_failed",
            "A precondition (complete upload, current revision) is not met.",
            "Satisfy the precondition named in the message, then retry.",
            false,
        ),
        -32011 => (
            "dependency_unavailable",
            "A dependency/origin/upstream is unavailable or overloaded.",
            "Retry after backoff; verify any write before replaying.",
            true,
        ),
        -32012 => (
            "admission_deferred",
            "Resource admission deferred or saturated the request.",
            "Retry after backoff; reduce concurrency if it persists.",
            true,
        ),
        -32013 => (
            "overloaded",
            "Serving connector is over a resource ceiling.",
            "Retry after backoff; report if it persists across origins.",
            true,
        ),
        _ => (
            "internal",
            "Untyped gateway error; no structured cause was supplied.",
            "Report code/message/correlation_id verbatim; do not invent a root cause.",
            false,
        ),
    };
    (kind.unwrap_or(default_kind).to_string(), cause, remediation, retryable)
}

fn rpc_error(
    id: Value,
    code: i64,
    message: impl Into<String>,
    data: Option<Value>,
    kind: Option<&str>,
) -> Value {
    let message = message.into();
    // Rich envelope: caller/upstream-supplied data wins verbatim; defaults
    // only fill gaps so no error leaves the gateway opaque. Mirrors the
    // backend errorData() defaults and the Muse connector client mapping.
    let (kind, cause, remediation, retryable) = rpc_error_defaults(code, &message, kind);
    let mut merged = json!({
        "kind": kind,
        "cause": cause,
        "remediation": remediation,
        "retryable": retryable,
        "outcome_unknown": false,
        "origin": gateway_origin(),
    });
    match data {
        Some(Value::Object(supplied)) => {
            for (key, value) in supplied {
                merged[key] = value;
            }
        }
        Some(Value::Null) | None => {}
        Some(other) => {
            merged["data"] = other;
        }
    }
    if !id.is_null() {
        merged["request_id"] = id.clone();
    }
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {"code": code, "message": message, "data": merged}
    })
}

fn is_rpc_error_body(bytes: &[u8]) -> bool {
    serde_json::from_slice::<Value>(bytes)
        .ok()
        .is_some_and(|value| value.get("error").is_some_and(Value::is_object))
}

fn correlation_id(headers: &HeaderMap, request_id: &Value) -> Option<String> {
    if let Some(value) = headers.get("x-request-id").and_then(|v| v.to_str().ok()) {
        let value = value.trim();
        if !value.is_empty()
            && value.len() <= 128
            && value.bytes().all(|b| (0x21..=0x7e).contains(&b))
        {
            return Some(value.to_string());
        }
    }
    match request_id {
        Value::String(value) if !value.is_empty() && value.len() <= 128 => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        _ => None,
    }
}

/// Fill tool/method/correlation/request/origin context on JSON-RPC errors
/// without replacing upstream-supplied `error.data`. This is the boundary
/// that keeps backend envelope fields intact end-to-end.
async fn enrich_error_response(
    response: Response,
    headers: &HeaderMap,
    method: &str,
    tool: Option<&str>,
    request_id: &Value,
) -> Response {
    let correlation = correlation_id(headers, request_id);
    let (mut parts, body) = response.into_parts();
    let content_type = parts
        .headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    if !content_type.contains("application/json") {
        if let Some(value) = correlation.as_deref() {
            if let Ok(value) = HeaderValue::from_str(value) {
                parts
                    .headers
                    .entry(HeaderName::from_static("x-request-id"))
                    .or_insert(value);
            }
        }
        return Response::from_parts(parts, body);
    }
    let bytes = match axum::body::to_bytes(body, 16 * 1024 * 1024).await {
        Ok(bytes) => bytes,
        Err(_) => return Response::from_parts(parts, axum::body::Body::empty()),
    };
    let Ok(mut value) = serde_json::from_slice::<Value>(&bytes) else {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    };
    let Some(error) = value.get_mut("error").and_then(Value::as_object_mut) else {
        return Response::from_parts(parts, axum::body::Body::from(bytes));
    };
    let code = error.get("code").and_then(Value::as_i64).unwrap_or(-32000);
    let message = error
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("gateway error")
        .to_string();
    let supplied_kind = error
        .get("data")
        .and_then(|data| data.get("kind"))
        .and_then(Value::as_str)
        .map(str::to_string);
    let (kind, cause, remediation, retryable) =
        rpc_error_defaults(code, &message, supplied_kind.as_deref());
    let data = error
        .entry("data".to_string())
        .or_insert_with(|| json!({}));
    if !data.is_object() {
        let supplied = data.clone();
        *data = json!({"data": supplied});
    }
    let data = data.as_object_mut().expect("data normalized to object");
    data.entry("kind".to_string())
        .or_insert_with(|| json!(kind));
    data.entry("cause".to_string())
        .or_insert_with(|| json!(cause));
    data.entry("remediation".to_string())
        .or_insert_with(|| json!(remediation));
    data.entry("retryable".to_string())
        .or_insert_with(|| json!(retryable));
    let outcome_unknown = matches!(parts.status.as_u16(), 502 | 503 | 504)
        && tool.is_some_and(|name| !is_replay_safe_tool(name));
    data.entry("outcome_unknown".to_string())
        .or_insert_with(|| json!(outcome_unknown));
    data.entry("origin".to_string())
        .or_insert_with(|| json!(gateway_origin()));
    if matches!(parts.status.as_u16(), 502 | 503 | 504) {
        data.entry("upstream_status".to_string())
            .or_insert_with(|| json!(parts.status.as_u16()));
    }
    if let Some(tool) = tool {
        data.entry("tool".to_string())
            .or_insert_with(|| json!(tool));
    }
    if !method.is_empty() {
        data.entry("method".to_string())
            .or_insert_with(|| json!(method));
    }
    if !request_id.is_null() {
        data.entry("request_id".to_string())
            .or_insert_with(|| request_id.clone());
    }
    if let Some(value) = correlation.as_deref() {
        data.entry("correlation_id".to_string())
            .or_insert_with(|| json!(value));
        if let Ok(value) = HeaderValue::from_str(value) {
            parts
                .headers
                .entry(HeaderName::from_static("x-request-id"))
                .or_insert(value);
        }
    }
    let bytes = serde_json::to_vec(&value).unwrap_or_else(|_| bytes.to_vec());
    Response::from_parts(parts, axum::body::Body::from(bytes))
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
    let peers = app.peers.status().await;
    let (installed, installed_meta) = app
        .installed
        .peek()
        .await
        .unwrap_or_else(|| (spores::InstalledCatalog::default(), empty_meta()));
    let spores = installed.packages.clone();
    let installed_tools = installed.tools.len();
    let external_meta = app.external_catalog.meta_now().await;
    let directors_meta = app.director_cache.lanes_meta().await;
    // Load truth for origin selection (2026-12-26 flapping RCE): `ok`/`ready`
    // stay process/stateful readiness so OAuth pinning and existing probes
    // keep working during rollout; saturation is reported as `load.shed`
    // + weight, which the :18005 gate uses to order read-only /mcp origins
    // least-loaded first. No control permits left also sheds: new control
    // work would only earn an instant -32011 busy here.
    let mut signal = load::sample();
    if app.control_sem.available_permits() == 0 {
        signal.shed = true;
    }
    let capable = load::directors_capable(
        app.cfg.native == NativeMode::Directors,
        app.cfg.loam_image_enabled,
    );
    let catalog_names = extra_tool_entries()
        .iter()
        .map(|(name, _, _)| *name)
        .collect::<Vec<_>>();
    json_response(
        StatusCode::OK,
        json!({
            "ok": true,
            "ready": true,
            "stateful_ready": true,
            "service": "loam-mcp-gateway",
            "protocol": load::PROTOCOL,
            "compat": load::compat_json(&catalog_names),
            "load": signal.to_json(capable, directors_meta.age_ms),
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
            "loam_image_enabled": app.cfg.loam_image_enabled,
            "spores": spores,
            "installed_tools": installed_tools,
            "cache": {
                "directors_lanes": directors_meta.to_json(),
                "external_catalog": external_meta.to_json(),
                "installed_catalog": installed_meta.to_json(),
            },
            "peers": peers,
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
                "auth_checks": app.metrics.auth_checks.load(Ordering::Relaxed),
                "auth_cache_hits": app.metrics.auth_cache_hits.load(Ordering::Relaxed),
                "auth_cache_stale": app.metrics.auth_cache_stale.load(Ordering::Relaxed),
                "auth_vouch_failures": app.metrics.auth_vouch_failures.load(Ordering::Relaxed),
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
         loam_mcp_gateway_auth_checks_total {}\n\
         # HELP loam_mcp_gateway_auth_cache_hits_total Vouch cache fresh hits\n\
         # TYPE loam_mcp_gateway_auth_cache_hits_total counter\n\
         loam_mcp_gateway_auth_cache_hits_total {}\n\
         # HELP loam_mcp_gateway_auth_cache_stale_total Vouch stale-if-error serves\n\
         # TYPE loam_mcp_gateway_auth_cache_stale_total counter\n\
         loam_mcp_gateway_auth_cache_stale_total {}\n\
         # HELP loam_mcp_gateway_auth_vouch_failures_total Vouch dependency-unavailable failures\n\
         # TYPE loam_mcp_gateway_auth_vouch_failures_total counter\n\
         loam_mcp_gateway_auth_vouch_failures_total {}\n",
        app.metrics.requests.load(Ordering::Relaxed),
        app.metrics.errors.load(Ordering::Relaxed),
        app.metrics.native_director.load(Ordering::Relaxed),
        app.metrics.busy.load(Ordering::Relaxed),
        app.metrics.upstream_errors.load(Ordering::Relaxed),
        app.metrics.auth_checks.load(Ordering::Relaxed),
        app.metrics.auth_cache_hits.load(Ordering::Relaxed),
        app.metrics.auth_cache_stale.load(Ordering::Relaxed),
        app.metrics.auth_vouch_failures.load(Ordering::Relaxed),
    );
    let mut response = Response::new(axum::body::Body::from(body));
    response.headers_mut().insert(
        HeaderName::from_static("content-type"),
        HeaderValue::from_static("text/plain; version=0.0.4"),
    );
    response
}

#[cfg(test)]
mod upstream_routing_tests {
    use super::*;

    #[test]
    fn external_catalog_timeout_is_short_and_clamped() {
        std::env::remove_var("LOAM_GATEWAY_EXTERNAL_CATALOG_TIMEOUT_MS");
        assert_eq!(external_catalog_timeout(), Duration::from_millis(5_000));
        std::env::set_var("LOAM_GATEWAY_EXTERNAL_CATALOG_TIMEOUT_MS", "999999");
        assert_eq!(external_catalog_timeout(), Duration::from_millis(30_000));
        std::env::set_var("LOAM_GATEWAY_EXTERNAL_CATALOG_TIMEOUT_MS", "1");
        assert_eq!(external_catalog_timeout(), Duration::from_millis(500));
        std::env::remove_var("LOAM_GATEWAY_EXTERNAL_CATALOG_TIMEOUT_MS");
    }

    #[test]
    fn director_write_tools_proxy_to_backend() {
        for name in [
            "directors_assign",
            "directors_send",
            "directors_pause",
            "directors_resume",
            "directors_capacity",
            "directors_scale",
            "directors_provision",
            "sessions_list",
            "capabilities_list",
            "spores_list",
            "agents_archive",
            "agents_unarchive",
            "agents_move",
            "agents_rename",
            "agents_pause",
            "agents_resume",
            "directors_archive",
            "directors_unarchive",
            "directors_move",
            "directors_rename",
            "board_post",
            "board_reply",
            "board_read",
            "board_search",
            "board_projects",
        ] {
            assert!(is_upstream_tool(name), "{name} must proxy to the backend");
            assert!(tool_consent(name).is_some(), "{name} needs a consent entry");
            if name.contains("_archive")
                || name.contains("_unarchive")
                || name.contains("_move")
                || name.contains("_rename")
                || name == "agents_pause"
                || name == "agents_resume"
            {
                assert_eq!(
                    required_scope_for_tool(name),
                    "mcp:dispatch",
                    "{name} must use the backend dispatch scope, not mcp:write"
                );
            }
        }
    }

    #[test]
    fn native_and_external_tools_do_not_proxy() {
        for name in ["directors_list", "directors_get", "tasks_create", "agents_list"] {
            assert!(!is_upstream_tool(name), "{name} is native/WIT, not upstream");
        }
    }

    #[test]
    fn index_tools_are_native_read_scoped_and_consented() {
        for name in ["index_search", "index_fetch", "index_chain",
                     "index_state", "index_cluster"] {
            assert!(!is_upstream_tool(name), "{name} is gateway-native");
            assert_eq!(tool_consent(name), Some(("vfs", "search", "read")));
            assert_eq!(required_scope_for_tool(name), "mcp:read");
            assert!(index::is_index_tool(name));
            assert!(is_gateway_native_tool(name));
        }
    }

    #[test]
    fn director_write_tools_are_in_catalog() {
        let names: Vec<&str> = extra_tool_entries().iter().map(|(n, _, _)| *n).collect();
        assert!(names.contains(&"directors_assign"));
        assert!(names.contains(&"directors_send"));
        for name in [
            "agents_archive", "agents_unarchive", "agents_move",
            "agents_rename", "agents_pause", "agents_resume",
            "directors_archive", "directors_unarchive", "directors_move",
            "directors_rename",
        ] {
            assert!(names.contains(&name), "{name} missing from catalog");
        }
        for name in ["board_post", "board_reply", "board_read", "board_search", "board_projects"] {
            assert!(names.contains(&name), "{name} missing from catalog");
        }
        assert_eq!(names.len(), 33); // 26 gateway + 7 store (integration)
    }

    #[test]
    fn upstream_authorization_prefers_backend_token() {
        assert_eq!(
            upstream_authorization(Some("Bearer caller"), Some("backend")).as_deref(),
            Some("Bearer backend")
        );
        assert_eq!(
            upstream_authorization(Some("Bearer caller"), Some("  ")).as_deref(),
            Some("Bearer caller")
        );
        assert_eq!(
            upstream_authorization(Some("Bearer caller"), None).as_deref(),
            Some("Bearer caller")
        );
        assert_eq!(upstream_authorization(None, None), None);
    }

    #[test]
    fn rpc_error_envelope_preserves_supplied_data() {
        let value = rpc_error(
            json!("req-1"),
            -32003,
            "outside write scope",
            Some(json!({
                "tool": "tasks_create",
                "allowed_write_projects": ["mycelium"],
                "cause": "backend cause wins",
                "retryable": false
            })),
            Some("authorization"),
        );
        let data = &value["error"]["data"];
        assert_eq!(data["kind"], "authorization");
        assert_eq!(data["cause"], "backend cause wins");
        assert_eq!(data["allowed_write_projects"][0], "mycelium");
        assert_eq!(data["request_id"], "req-1");
        assert!(data["remediation"].as_str().is_some_and(|s| !s.is_empty()));
        assert!(data["origin"].as_str().is_some_and(|s| !s.is_empty()));
    }

    #[test]
    fn rpc_error_unknown_tool_is_rich_and_not_retryable() {
        let value = rpc_error(
            json!(7),
            -32601,
            "unknown or unsupported tool: directors_send",
            Some(json!({"tool": "directors_send"})),
            Some("not_found"),
        );
        let data = &value["error"]["data"];
        assert_eq!(data["tool"], "directors_send");
        assert_eq!(data["retryable"], false);
        assert!(data["cause"].as_str().unwrap().contains("federation"));
        assert!(data["remediation"].as_str().unwrap().contains("tools/list"));
    }

    #[test]
    fn vfs_local_miss_detects_not_found_and_empty_search() {
        let args = json!({"desktop": "mycelium", "path": "projects/x/README.md"});
        let not_found = json!({"error": {"code": -32005, "data": {"kind": "not_found"}}});
        assert!(vfs_local_miss("vfs_stat", &args, &not_found));
        let hit = json!({"result": {"structuredContent": {"content_id": "blake3:abc"}}});
        assert!(!vfs_local_miss("vfs_stat", &args, &hit));
        assert!(vfs_peer_hit("vfs_stat", &args, &hit));
        assert!(!vfs_peer_hit("vfs_stat", &args, &not_found));

        let empty_search = json!({"result": {"structuredContent": {"matches": []}}});
        assert!(vfs_local_miss("vfs_search", &args, &empty_search));
        let found_search =
            json!({"result": {"structuredContent": {"matches": [{"path": "a"}]}}});
        assert!(!vfs_local_miss("vfs_search", &args, &found_search));

        // Empty list only pulls through under a named prefix; a legitimately
        // empty desktop root must not fan out to every peer.
        let empty_list = json!({"result": {"structuredContent": {"entries": []}}});
        assert!(vfs_local_miss(
            "vfs_list",
            &json!({"prefix": "projects/x"}),
            &empty_list
        ));
        assert!(!vfs_local_miss("vfs_list", &json!({}), &empty_list));

        // Authorization/validation errors are not misses: no wider lookup,
        // so pull-through can never leak across desktops or principals.
        let denied = json!({"error": {"code": -32003, "data": {"kind": "authorization"}}});
        assert!(!vfs_local_miss("vfs_stat", &args, &denied));
        assert!(is_vfs_pullthrough_tool("vfs_read"));
        assert!(!is_vfs_pullthrough_tool("vfs_write"));
    }

    #[test]
    fn vfs_pullthrough_peers_filters_self_and_dedupes() {
        let peers = vec![
            "http://100.80.85.86:18805".to_string(),
            "http://100.74.130.83:18805/".to_string(),
            "http://100.74.130.83:18805".to_string(),
        ];
        assert_eq!(
            vfs_pullthrough_peers(peers, Some("http://100.80.85.86:18805/")),
            vec!["http://100.74.130.83:18805".to_string()]
        );
    }
}

#[cfg(test)]
mod external_acl_tests {
    use super::external_principal_allowed;

    #[test]
    fn empty_allowlist_allows_any_principal() {
        assert!(external_principal_allowed(&[], "avery@fpl.dev"));
    }

    #[test]
    fn allowlist_is_exact_and_case_insensitive() {
        let allow = vec!["avery@fpl.dev".to_string()];
        assert!(external_principal_allowed(&allow, "avery@fpl.dev"));
        assert!(external_principal_allowed(&allow, "AVERY@FPL.DEV"));
        assert!(!external_principal_allowed(&allow, "other@fpl.dev"));
    }
}

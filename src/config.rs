use std::env;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Config {
    pub listen: String,
    pub upstreams: Vec<String>,
    pub socket: String,
    pub image: String,
    pub max_concurrency: usize,
    pub control_reserve: usize,
    pub upstream_timeout: Duration,
    pub eval_timeout: Duration,
    pub director_cache: Duration,
    pub auth_cache: Duration,
    pub native: NativeMode,
    pub principals_json: String,
    pub wit_dir: String,
    pub wit_families: String,
    pub wit_catalog: bool,
    pub wit_cache: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeMode {
    None,
    Directors,
}

impl Config {
    pub fn from_env() -> Self {
        let upstreams = env::var("LOAM_GATEWAY_UPSTREAMS")
            .or_else(|_| env::var("LOAM_GATEWAY_UPSTREAM"))
            .unwrap_or_else(|_| "http://127.0.0.1:18796".to_string())
            .split(',')
            .map(|value| value.trim().trim_end_matches('/').to_string())
            .filter(|value| !value.is_empty())
            .collect();
        let native = match env::var("LOAM_GATEWAY_NATIVE")
            .unwrap_or_else(|_| "directors".to_string())
            .to_ascii_lowercase()
            .as_str()
        {
            "none" | "off" | "0" => NativeMode::None,
            _ => NativeMode::Directors,
        };
        Self {
            listen: env::var("LOAM_GATEWAY_LISTEN")
                .unwrap_or_else(|_| "127.0.0.1:18797".to_string()),
            upstreams,
            socket: env::var("LOAM_GATEWAY_SOCKET")
                .unwrap_or_else(|_| "/run/user/1000/loam/loamd.sock".to_string()),
            image: env::var("LOAM_GATEWAY_IMAGE").unwrap_or_else(|_| "theseus".to_string()),
            max_concurrency: env::var("LOAM_GATEWAY_MAX_CONCURRENCY")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(32),
            control_reserve: env::var("LOAM_GATEWAY_CONTROL_RESERVE")
                .ok()
                .and_then(|value| value.parse().ok())
                .unwrap_or(4),
            upstream_timeout: Duration::from_millis(
                env::var("LOAM_GATEWAY_UPSTREAM_TIMEOUT_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(100_000),
            ),
            eval_timeout: Duration::from_millis(
                env::var("LOAM_GATEWAY_EVAL_TIMEOUT_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(30_000),
            ),
            director_cache: Duration::from_millis(
                env::var("LOAM_GATEWAY_DIRECTOR_CACHE_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(500),
            ),
            auth_cache: Duration::from_millis(
                env::var("LOAM_GATEWAY_AUTH_CACHE_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(30_000),
            ),
            native,
            principals_json: env::var("MYCELIUM_MCP_PRINCIPALS").unwrap_or_default(),
            wit_dir: env::var("LOAM_GATEWAY_WIT_DIR").unwrap_or_else(|_| {
                "/home/ajmwagar/work/mcp-gateway-loam-1214/gateway/wit/mcp-tools".to_string()
            }),
            wit_families: env::var("LOAM_GATEWAY_WIT_FAMILIES").unwrap_or_default(),
            wit_catalog: env::var("LOAM_GATEWAY_WIT_CATALOG")
                .map(|value| matches!(value.as_str(), "1" | "true" | "yes" | "on"))
                .unwrap_or(false),
            wit_cache: Duration::from_millis(
                env::var("LOAM_GATEWAY_WIT_CACHE_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(1_000),
            ),
        }
    }
}

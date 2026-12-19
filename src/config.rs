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
    pub external_mcp_urls: Vec<String>,
    pub external_mcp_cache: Duration,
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
        let mut external_mcp_urls: Vec<String> = Vec::new();
        if let Ok(raw) = env::var("LOAM_GATEWAY_EXTERNAL_MCP_URLS") {
            for value in raw.split(',') {
                let value = value.trim().trim_end_matches('/').to_string();
                if !value.is_empty() && !external_mcp_urls.iter().any(|seen| seen == &value) {
                    external_mcp_urls.push(value);
                }
            }
        }
        if let Ok(dir) = env::var("LOAM_GATEWAY_CONFIG_IMAGE_DIR") {
            if let Ok(entries) = std::fs::read_dir(dir.trim()) {
                let mut paths: Vec<_> = entries
                    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                    .filter(|path| path.extension().and_then(|ext| ext.to_str()) == Some("soil"))
                    .collect();
                paths.sort();
                for path in paths {
                    if let Ok(text) = std::fs::read_to_string(&path) {
                        for url in config_image_urls(&text) {
                            let url = url.trim_end_matches('/').to_string();
                            if !url.is_empty() && !external_mcp_urls.iter().any(|seen| seen == &url)
                            {
                                external_mcp_urls.push(url);
                            }
                        }
                    }
                }
            }
        }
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
            external_mcp_urls,
            external_mcp_cache: Duration::from_millis(
                env::var("LOAM_GATEWAY_EXTERNAL_MCP_CACHE_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(15_000),
            ),
        }
    }
}

/// Extract HTTP MCP endpoint URLs from a Soil-style config image such as
/// `(mcp-config (:id "unibus") (:transport "http") (:url "http://unibus.myc:18791/mcp"))`.
/// The parser intentionally stays small: config images are declarative data,
/// never executed by the gateway.
fn config_image_urls(text: &str) -> Vec<String> {
    let mut urls = Vec::new();
    let bytes = text.as_bytes();
    let mut index = 0usize;
    while let Some(offset) = text[index..].find(":url") {
        let mut cursor = index + offset + ":url".len();
        while cursor < bytes.len() && bytes[cursor].is_ascii_whitespace() {
            cursor += 1;
        }
        if cursor < bytes.len() && bytes[cursor] == b'"' {
            cursor += 1;
            let start = cursor;
            let mut escaped = false;
            while cursor < bytes.len() {
                let ch = bytes[cursor];
                if escaped {
                    escaped = false;
                } else if ch == b'\\' {
                    escaped = true;
                } else if ch == b'"' {
                    break;
                }
                cursor += 1;
            }
            if cursor <= bytes.len() {
                let raw = &text[start..cursor.min(text.len())];
                let value = raw.replace("\\\"", "\"").replace("\\\\", "\\");
                if value.starts_with("http://") || value.starts_with("https://") {
                    urls.push(value);
                }
            }
            index = cursor.min(text.len());
        } else {
            index += offset + ":url".len();
        }
        if index >= text.len() {
            break;
        }
    }
    urls
}

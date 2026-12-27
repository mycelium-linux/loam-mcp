use std::env;
use std::time::Duration;

/// One external Streamable HTTP MCP provider declared in an `mcp-config` image
/// or supplied through `LOAM_GATEWAY_EXTERNAL_MCP_URLS`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalMcpProvider {
    pub id: String,
    pub title: String,
    pub url: String,
    pub prefix: String,
    /// Empty means available to every authenticated `mcp:write` caller.
    pub allow_principals: Vec<String>,
    pub bearer_token_env: Option<String>,
    pub bearer_token_file: Option<String>,
}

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
    /// Fresh vouch-cache TTL (`LOAM_GATEWAY_AUTH_CACHE_MS`, default
    /// 30s, clamped 0..=300s; 0 disables the vouch cache).
    pub auth_cache: Duration,
    /// Stale-if-error bound for cached vouches
    /// (`LOAM_GATEWAY_AUTH_CACHE_STALE_MS`, default 300s, hard cap
    /// 300s). Only dependency-unavailable failures serve stale.
    pub auth_cache_stale: Duration,
    /// Per-attempt fpl-auth vouch timeout
    /// (`LOAM_GATEWAY_VOUCH_TIMEOUT_MS`, default 3000, clamped
    /// 500..=8000). Healthy vouch is <10ms pris/batty and was up to
    /// 1.36s from saturated agora (2026-12-26 21:04); 3s keeps two
    /// gate attempts at ~6s instead of the old 2x8s.
    pub vouch_timeout: Duration,
    pub native: NativeMode,
    pub principals_json: String,
    pub wit_dir: String,
    pub wit_families: String,
    pub wit_catalog: bool,
    pub wit_cache: Duration,
    pub external_mcp_providers: Vec<ExternalMcpProvider>,
    pub external_mcp_cache: Duration,
    pub installed_spore_roots: Vec<String>,
    pub installed_wit_enabled: bool,
    pub installed_wit_cache: Duration,
    pub provider_call_bin: String,
    pub records_root: Option<String>,
    pub records_book: Option<String>,
    pub records_collection: String,
    pub vfs_root: Option<String>,
    /// Static peer MCP gateway base URLs (comma-separated env).
    pub peer_urls: Vec<String>,
    /// Discover `kind: mcp` application leases from `mycelium services --json`.
    pub peer_discovery: bool,
    pub discovery_bin: Option<String>,
    pub peer_refresh: Duration,
    /// Bearer token used to fetch a peer's local tools/list catalog.
    pub peer_token: Option<String>,
    /// This node's Mycelium node id, to avoid selecting our own lease as a peer.
    pub node_id: Option<String>,
    pub advertise_url: Option<String>,
    /// Whether native image tools (/loamd image IPC) are served locally. A
    /// node without the image advertises/forwards those tools to a peer.
    pub loam_image_enabled: bool,
    /// Loopback Spore Store service base URL used by native `store_*` tools.
    pub store_url: String,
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
        let mut external_mcp_providers: Vec<ExternalMcpProvider> = Vec::new();
        if let Ok(raw) = env::var("LOAM_GATEWAY_EXTERNAL_MCP_URLS") {
            for (index, value) in raw.split(',').enumerate() {
                let url = value.trim().trim_end_matches('/').to_string();
                if !url.is_empty() && !external_mcp_providers.iter().any(|seen| seen.url == url) {
                    external_mcp_providers.push(ExternalMcpProvider {
                        id: format!("external-{}", index + 1),
                        title: String::new(),
                        url,
                        prefix: String::new(),
                        allow_principals: Vec::new(),
                        bearer_token_env: None,
                        bearer_token_file: None,
                    });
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
                        for mut provider in config_image_providers(&text) {
                            provider.url = provider.url.trim_end_matches('/').to_string();
                            if !provider.url.is_empty()
                                && !external_mcp_providers.iter().any(|seen| seen.url == provider.url)
                            {
                                external_mcp_providers.push(provider);
                            }
                        }
                    }
                }
            }
        }
        let peer_urls = env_list("LOAM_GATEWAY_PEER_URLS");
        let discovery_bin = env::var("LOAM_GATEWAY_DISCOVERY_BIN")
            .ok()
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .or_else(|| {
                let path = home_path(".mycelium/bin/mycelium");
                path.is_file().then(|| path.display().to_string())
            });
        let peer_token = env::var("LOAM_GATEWAY_PEER_TOKEN")
            .ok()
            .filter(|value| !value.trim().is_empty())
            .or_else(|| {
                env::var("MYCELIUM_MCP_LOCAL_TOKEN")
                    .ok()
                    .filter(|value| !value.trim().is_empty())
            });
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
            auth_cache: duration_ms_env("LOAM_GATEWAY_AUTH_CACHE_MS", 30_000, 0, 300_000),
            auth_cache_stale: duration_ms_env(
                "LOAM_GATEWAY_AUTH_CACHE_STALE_MS",
                300_000,
                0,
                300_000,
            ),
            vouch_timeout: duration_ms_env("LOAM_GATEWAY_VOUCH_TIMEOUT_MS", 3_000, 500, 8_000),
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
            external_mcp_providers,
            external_mcp_cache: Duration::from_millis(
                env::var("LOAM_GATEWAY_EXTERNAL_MCP_CACHE_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(15_000),
            ),
            installed_spore_roots: installed_roots(),
            installed_wit_enabled: env::var("LOAM_GATEWAY_INSTALLED_WIT")
                .map(|value| !matches!(value.trim(), "0" | "false" | "no" | "off"))
                .unwrap_or(true),
            installed_wit_cache: Duration::from_millis(
                env::var("LOAM_GATEWAY_INSTALLED_WIT_CACHE_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(2_000),
            ),
            provider_call_bin: env::var("LOAM_GATEWAY_PROVIDER_CALL_BIN")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| {
                    home_path(".local/bin/loam-provider-call")
                        .display()
                        .to_string()
                }),
            records_root: env::var("LOAM_GATEWAY_RECORDS_ROOT")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .or_else(|| {
                    let path = home_path(".local/share/fungos/records");
                    path.is_dir().then(|| path.display().to_string())
                }),
            records_book: env::var("LOAM_GATEWAY_RECORDS_BOOK")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .or_else(|| {
                    env::var("MYCELIUM_DIRECTOR_BOOK")
                        .ok()
                        .filter(|value| !value.trim().is_empty())
                }),
            records_collection: env::var("LOAM_GATEWAY_RECORDS_COLLECTION")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .unwrap_or_else(|| "marbles".to_string()),
            vfs_root: env::var("LOAM_GATEWAY_VFS_ROOT")
                .ok()
                .filter(|value| !value.trim().is_empty())
                .or_else(|| {
                    let path = home_path(".local/share/theseus/vfs");
                    path.is_dir().then(|| path.display().to_string())
                }),
            peer_urls,
            peer_discovery: env_bool("LOAM_GATEWAY_SERVICE_DISCOVERY", false),
            discovery_bin,
            peer_refresh: Duration::from_millis(
                env::var("LOAM_GATEWAY_PEER_REFRESH_MS")
                    .ok()
                    .and_then(|value| value.parse().ok())
                    .unwrap_or(15_000)
                    .max(100),
            ),
            peer_token,
            node_id: env::var("LOAM_GATEWAY_NODE_ID")
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty()),
            advertise_url: env::var("LOAM_GATEWAY_ADVERTISE_URL")
                .ok()
                .map(|value| value.trim().trim_end_matches('/').to_string())
                .filter(|value| !value.is_empty()),
            loam_image_enabled: env_bool("LOAM_GATEWAY_LOAM_IMAGE", true),
            store_url: env::var("LOAM_GATEWAY_STORE_URL")
                .ok()
                .map(|value| value.trim().trim_end_matches('/').to_string())
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| "http://127.0.0.1:8800".to_string()),
        }
    }
}

/// Millisecond env var as a clamped Duration. Unparsable/absent
/// values fall back to the default rather than failing startup.
fn duration_ms_env(name: &str, default_ms: u64, min_ms: u64, max_ms: u64) -> Duration {
    clamp_duration_ms(env::var(name).ok().as_deref(), default_ms, min_ms, max_ms)
}

fn clamp_duration_ms(raw: Option<&str>, default_ms: u64, min_ms: u64, max_ms: u64) -> Duration {
    let ms = raw
        .and_then(|value| value.trim().parse::<u64>().ok())
        .unwrap_or(default_ms)
        .clamp(min_ms, max_ms);
    Duration::from_millis(ms)
}

fn env_list(name: &str) -> Vec<String> {
    let mut out = Vec::new();
    if let Ok(raw) = env::var(name) {
        for value in raw.split(',') {
            let value = value.trim().trim_end_matches('/').to_string();
            if !value.is_empty() && !out.iter().any(|seen| seen == &value) {
                out.push(value);
            }
        }
    }
    out
}

fn env_bool(name: &str, default: bool) -> bool {
    match env::var(name) {
        Ok(value) => !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        ),
        Err(_) => default,
    }
}

fn home_path(relative: &str) -> std::path::PathBuf {
    std::env::var_os("HOME")
        .map(std::path::PathBuf::from)
        .unwrap_or_default()
        .join(relative)
}

fn installed_roots() -> Vec<String> {
    if let Ok(raw) = env::var("LOAM_GATEWAY_INSTALLED_SPORE_ROOTS") {
        let roots: Vec<String> = raw
            .split(',')
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .collect();
        if !roots.is_empty() {
            return roots;
        }
    }
    let default = home_path(".local/share/fungos/spores");
    if default.is_dir() {
        vec![default.display().to_string()]
    } else {
        Vec::new()
    }
}

/// Parse declarative `(mcp-config ...)` forms from a Soil-style config image.
///
/// Example:
/// ```soil
/// (mcp-config
///   (:id "beeper")
///   (:title "Beeper Desktop")
///   (:transport "http")
///   (:url "http://100.108.9.93:18895/v0/mcp")
///   (:prefix "beeper__")
///   (:allow-principals "avery@fpl.dev")
///   (:bearer-token-file "/home/ajmwagar/.config/mycelium/beeper-mcp.token"))
/// ```
///
/// The parser intentionally stays small: config images are declarative data and
/// are never executed by the gateway.
fn config_image_providers(text: &str) -> Vec<ExternalMcpProvider> {
    let mut providers = Vec::new();
    let mut index = 0usize;
    while let Some(expr) = parse_config_expr(text, &mut index) {
        let ConfigExpr::List(items) = expr else {
            continue;
        };
        if items.first().and_then(ConfigExpr::symbol) != Some("mcp-config") {
            continue;
        }
        let mut id = String::new();
        let mut title = String::new();
        let mut transport = String::new();
        let mut url = String::new();
        let mut prefix = String::new();
        let mut allow_principals = Vec::new();
        let mut bearer_token_env = None;
        let mut bearer_token_file = None;
        for item in items.iter().skip(1) {
            let ConfigExpr::List(field) = item else {
                continue;
            };
            let Some(key) = field.first().and_then(ConfigExpr::symbol) else {
                continue;
            };
            let Some(value) = field.get(1) else {
                continue;
            };
            match key {
                ":id" => {
                    if let Some(value) = value.text() {
                        id = value;
                    }
                }
                ":title" => {
                    if let Some(value) = value.text() {
                        title = value;
                    }
                }
                ":transport" => {
                    if let Some(value) = value.text() {
                        transport = value;
                    }
                }
                ":url" => {
                    if let Some(value) = value.text() {
                        url = value;
                    }
                }
                ":prefix" => {
                    if let Some(value) = value.text() {
                        prefix = value;
                    }
                }
                ":allow-principals" | ":principals" => {
                    collect_principal_values(value, &mut allow_principals);
                }
                ":bearer-token-env" | ":token-env" => {
                    bearer_token_env = value.text().filter(|value| !value.trim().is_empty());
                }
                ":bearer-token-file" | ":token-file" => {
                    bearer_token_file = value.text().filter(|value| !value.trim().is_empty());
                }
                _ => {}
            }
        }
        if !url.starts_with("http://") && !url.starts_with("https://") {
            continue;
        }
        if !transport.is_empty()
            && transport != "http"
            && transport != "streamable-http"
        {
            continue;
        }
        if id.trim().is_empty() {
            id = format!("provider-{}", providers.len() + 1);
        }
        providers.push(ExternalMcpProvider {
            id,
            title,
            url,
            prefix,
            allow_principals,
            bearer_token_env,
            bearer_token_file,
        });
    }
    providers
}

fn collect_principal_values(expr: &ConfigExpr, out: &mut Vec<String>) {
    match expr {
        ConfigExpr::Str(value) | ConfigExpr::Symbol(value) => {
            for principal in value.split(|ch: char| ch == ',' || ch.is_whitespace()) {
                let principal = principal.trim();
                if !principal.is_empty() && !out.iter().any(|seen| seen == principal) {
                    out.push(principal.to_string());
                }
            }
        }
        ConfigExpr::List(values) => {
            for value in values {
                collect_principal_values(value, out);
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum ConfigExpr {
    Symbol(String),
    Str(String),
    List(Vec<ConfigExpr>),
}

impl ConfigExpr {
    fn symbol(&self) -> Option<&str> {
        match self {
            ConfigExpr::Symbol(value) => Some(value),
            _ => None,
        }
    }

    fn text(&self) -> Option<String> {
        match self {
            ConfigExpr::Symbol(value) | ConfigExpr::Str(value) => Some(value.clone()),
            ConfigExpr::List(_) => None,
        }
    }
}

fn parse_config_expr(text: &str, index: &mut usize) -> Option<ConfigExpr> {
    skip_config_trivia(text, index);
    let bytes = text.as_bytes();
    if *index >= bytes.len() {
        return None;
    }
    match bytes[*index] {
        b'(' => {
            *index += 1;
            let mut items = Vec::new();
            loop {
                skip_config_trivia(text, index);
                if *index >= bytes.len() {
                    return Some(ConfigExpr::List(items));
                }
                if bytes[*index] == b')' {
                    *index += 1;
                    return Some(ConfigExpr::List(items));
                }
                let item = parse_config_expr(text, index)?;
                items.push(item);
            }
        }
        b')' => {
            *index += 1;
            None
        }
        b'"' => {
            *index += 1;
            let mut value = String::new();
            let mut escaped = false;
            while *index < bytes.len() {
                let ch = bytes[*index] as char;
                *index += 1;
                if escaped {
                    value.push(ch);
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    break;
                } else {
                    value.push(ch);
                }
            }
            Some(ConfigExpr::Str(value))
        }
        _ => {
            let start = *index;
            while *index < bytes.len()
                && !bytes[*index].is_ascii_whitespace()
                && !matches!(bytes[*index], b'(' | b')' | b';' | b'"')
            {
                *index += 1;
            }
            if *index == start {
                *index += 1;
                return None;
            }
            Some(ConfigExpr::Symbol(text[start..*index].to_string()))
        }
    }
}

fn skip_config_trivia(text: &str, index: &mut usize) {
    let bytes = text.as_bytes();
    loop {
        while *index < bytes.len() && bytes[*index].is_ascii_whitespace() {
            *index += 1;
        }
        if *index < bytes.len() && bytes[*index] == b';' {
            while *index < bytes.len() && bytes[*index] != b'\n' {
                *index += 1;
            }
            continue;
        }
        break;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_mcp_provider_acl_prefix_and_token_file() {
        let providers = config_image_providers(
            r#"
            ; comment
            (mcp-config
              (:id "beeper")
              (:title "Beeper Desktop")
              (:transport "http")
              (:url "http://100.108.9.93:18895/v0/mcp")
              (:prefix "beeper__")
              (:allow-principals "avery@fpl.dev")
              (:bearer-token-file "/tmp/beeper.token"))
            "#,
        );
        assert_eq!(providers.len(), 1);
        let provider = &providers[0];
        assert_eq!(provider.id, "beeper");
        assert_eq!(provider.url, "http://100.108.9.93:18895/v0/mcp");
        assert_eq!(provider.prefix, "beeper__");
        assert_eq!(provider.allow_principals, vec!["avery@fpl.dev"]);
        assert_eq!(
            provider.bearer_token_file.as_deref(),
            Some("/tmp/beeper.token")
        );
    }

    #[test]
    fn auth_cache_and_vouch_timeout_env_clamping() {
        // AUTH_CACHE_MS: default 30s, 0 disables, hard cap 5min.
        assert_eq!(clamp_duration_ms(None, 30_000, 0, 300_000), Duration::from_secs(30));
        assert_eq!(clamp_duration_ms(Some("30000"), 30_000, 0, 300_000), Duration::from_secs(30));
        assert_eq!(clamp_duration_ms(Some("0"), 30_000, 0, 300_000), Duration::ZERO);
        assert_eq!(
            clamp_duration_ms(Some("99999999"), 30_000, 0, 300_000),
            Duration::from_secs(300)
        );
        assert_eq!(clamp_duration_ms(Some("junk"), 30_000, 0, 300_000), Duration::from_secs(30));
        // Vouch timeout: default 3s, clamped 500ms..=8s.
        assert_eq!(clamp_duration_ms(None, 3_000, 500, 8_000), Duration::from_secs(3));
        assert_eq!(clamp_duration_ms(Some("1"), 3_000, 500, 8_000), Duration::from_millis(500));
        assert_eq!(clamp_duration_ms(Some("60000"), 3_000, 500, 8_000), Duration::from_secs(8));
    }

    #[test]
    fn accepts_principal_lists_and_rejects_non_http_transport() {
        let providers = config_image_providers(
            r#"
            (mcp-config
              (:id "a")
              (:url "https://example.test/mcp")
              (:allow-principals ("avery@fpl.dev" "other@fpl.dev")))
            (mcp-config
              (:id "b")
              (:transport "stdio")
              (:url "http://unused.test/mcp"))
            "#,
        );
        assert_eq!(providers.len(), 1);
        assert_eq!(
            providers[0].allow_principals,
            vec!["avery@fpl.dev", "other@fpl.dev"]
        );
    }
}

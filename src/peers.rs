//! Peer MCP gateway discovery and catalog federation.
//!
//! Every connector advertises itself as an `mcp` application service lease and
//! exposes its own tool catalog through `tools/list`. This registry reads the
//! Mycelium service catalog for fresh `kind: mcp` leases (plus optional static
//! peers) and unions each peer's local catalog. A gateway that does not host a
//! requested Spore can then forward that call to a peer that does, while every
//! connector presents the same logical MCP surface.

use crate::config::Config;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::RwLock;
use tracing::{info, warn};

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(5);
const CATALOG_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_TOOLS: usize = 4096;

#[derive(Clone, Debug)]
struct PeerStatus {
    url: String,
    healthy: bool,
    tools: usize,
    error: Option<String>,
}

#[derive(Clone, Default)]
struct Snapshot {
    tools: Vec<Value>,
    owners: HashMap<String, Vec<String>>,
    peers: Vec<PeerStatus>,
    refreshed_at: Option<Instant>,
}

#[derive(Default)]
pub struct PeerRegistry {
    snapshot: RwLock<Snapshot>,
}

impl PeerRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn tools(&self) -> Vec<Value> {
        self.snapshot.read().await.tools.clone()
    }

    pub async fn owners(&self, tool: &str) -> Vec<String> {
        self.snapshot
            .read()
            .await
            .owners
            .get(tool)
            .cloned()
            .unwrap_or_default()
    }

    pub async fn status(&self) -> Value {
        let snapshot = self.snapshot.read().await;
        json!({
            "refreshed_ms_ago": snapshot.refreshed_at.map(|at| at.elapsed().as_millis() as u64),
            "peers": snapshot.peers.iter().map(|peer| json!({
                "url": peer.url,
                "healthy": peer.healthy,
                "tools": peer.tools,
                "error": peer.error,
            })).collect::<Vec<_>>(),
            "tools": snapshot.tools.len(),
        })
    }

    pub async fn refresh(&self, http: &reqwest::Client, cfg: &Config) {
        let (urls, peers_skipped) = candidate_urls(cfg).await;
        let token = cfg
            .peer_token
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty());
        if urls.is_empty() {
            *self.snapshot.write().await = Snapshot {
                refreshed_at: Some(Instant::now()),
                ..Snapshot::default()
            };
            return;
        }
        if token.is_none() {
            let peers = urls
                .into_iter()
                .map(|url| PeerStatus {
                    url,
                    healthy: false,
                    tools: 0,
                    error: Some("peer token not configured".into()),
                })
                .collect();
            *self.snapshot.write().await = Snapshot {
                peers,
                refreshed_at: Some(Instant::now()),
                ..Snapshot::default()
            };
            return;
        }
        let token = token.unwrap_or_default();
        let mut statuses = Vec::new();
        let mut tools = Vec::new();
        let mut seen = HashSet::new();
        let mut owners: HashMap<String, Vec<String>> = HashMap::new();
        for url in urls {
            match fetch_local_catalog(http, &url, token).await {
                Ok(list) => {
                    let count = list.len();
                    for tool in list {
                        let Some(name) = tool.get("name").and_then(Value::as_str) else {
                            continue;
                        };
                        if !seen.insert(name.to_string()) {
                            owners
                                .entry(name.to_string())
                                .or_default()
                                .push(url.clone());
                            continue;
                        }
                        owners
                            .entry(name.to_string())
                            .or_default()
                            .push(url.clone());
                        tools.push(tool);
                    }
                    info!(peer = %url, tools = count, "federated MCP peer catalog");
                    statuses.push(PeerStatus {
                        url,
                        healthy: true,
                        tools: count,
                        error: None,
                    });
                }
                Err(error) => {
                    warn!(peer = %url, %error, "MCP peer catalog unavailable");
                    statuses.push(PeerStatus {
                        url,
                        healthy: false,
                        tools: 0,
                        error: Some(error),
                    });
                }
            }
        }
        if peers_skipped > 0 {
            info!(
                skipped = peers_skipped,
                "skipped self/duplicate MCP peer URLs"
            );
        }
        *self.snapshot.write().await = Snapshot {
            tools,
            owners,
            peers: statuses,
            refreshed_at: Some(Instant::now()),
        };
    }
}

async fn fetch_local_catalog(
    http: &reqwest::Client,
    url: &str,
    token: &str,
) -> Result<Vec<Value>, String> {
    let body = json!({
        "jsonrpc": "2.0",
        "id": "peer-catalog",
        "method": "tools/list",
    });
    let response = http
        .post(format!("{}/mcp", url.trim_end_matches('/')))
        .header("content-type", "application/json")
        .header("accept", "application/json")
        .header("authorization", format!("Bearer {token}"))
        .header("x-loam-local-catalog", "1")
        .json(&body)
        .timeout(CATALOG_TIMEOUT)
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status();
    let text = response.text().await.map_err(|error| error.to_string())?;
    if !status.is_success() {
        return Err(format!(
            "HTTP {status}: {}",
            text.chars().take(160).collect::<String>()
        ));
    }
    let value: Value = serde_json::from_str(&text).map_err(|error| error.to_string())?;
    if let Some(error) = value.get("error") {
        return Err(format!(
            "JSON-RPC error: {}",
            error.to_string().chars().take(160).collect::<String>()
        ));
    }
    let tools = value
        .get("result")
        .and_then(|result| result.get("tools"))
        .and_then(Value::as_array)
        .ok_or_else(|| "tools/list response omitted result.tools".to_string())?;
    if tools.len() > MAX_TOOLS {
        return Err(format!("peer catalog exceeds {MAX_TOOLS} tools"));
    }
    let mut out = Vec::new();
    for tool in tools {
        let Some(name) = tool.get("name").and_then(Value::as_str) else {
            continue;
        };
        if name.is_empty() || name.len() > 256 {
            continue;
        }
        out.push(tool.clone());
    }
    Ok(out)
}

async fn candidate_urls(cfg: &Config) -> (Vec<String>, usize) {
    let mut urls = cfg.peer_urls.clone();
    if cfg.peer_discovery {
        match discover_mycelium(cfg).await {
            Ok(discovered) => {
                for url in discovered {
                    if !urls.iter().any(|seen| seen == &url) {
                        urls.push(url);
                    }
                }
            }
            Err(error) => warn!(%error, "MCP peer discovery failed; using static peers only"),
        }
    }
    let mut skipped = 0usize;
    let advertise = cfg.advertise_url.as_deref();
    urls.retain(|url| {
        if advertise.is_some_and(|self_url| self_url == url.trim_end_matches('/')) {
            skipped += 1;
            false
        } else {
            true
        }
    });
    (urls, skipped)
}

async fn discover_mycelium(cfg: &Config) -> Result<Vec<String>, String> {
    let Some(bin) = cfg.discovery_bin.as_deref() else {
        return Err("no discovery binary configured".into());
    };
    let self_node = match cfg.node_id.as_deref() {
        Some(node) if !node.is_empty() => node.to_string(),
        _ => {
            let status = run_json(bin, &["node", "status", "--json"]).await?;
            status
                .pointer("/node/hello/node_id")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string()
        }
    };
    let catalog = run_json(bin, &["services", "--json"]).await?;
    Ok(parse_service_endpoints(
        &catalog,
        &self_node,
        cfg.advertise_url.as_deref(),
        unix_now(),
    ))
}

async fn run_json(bin: &str, args: &[&str]) -> Result<Value, String> {
    let output = tokio::time::timeout(
        DISCOVERY_TIMEOUT,
        tokio::process::Command::new(bin)
            .args(args)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| format!("{bin} {} timed out", args.join(" ")))?
    .map_err(|error| format!("run {bin}: {error}"))?;
    if !output.status.success() {
        return Err(format!("{bin} {} exited {}", args.join(" "), output.status));
    }
    serde_json::from_slice(&output.stdout).map_err(|error| error.to_string())
}

fn parse_service_endpoints(
    catalog: &Value,
    self_node: &str,
    advertise_url: Option<&str>,
    now: u64,
) -> Vec<String> {
    let mut out = Vec::new();
    let Some(observations) = catalog.get("observations").and_then(Value::as_array) else {
        return out;
    };
    for observation in observations {
        let expires = observation
            .get("expires_at")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        if expires <= now {
            continue;
        }
        let value = observation.get("value").cloned().unwrap_or(Value::Null);
        if value.get("kind").and_then(Value::as_str) != Some("mcp") {
            continue;
        }
        let observer = observation
            .pointer("/provenance/observer")
            .and_then(Value::as_str)
            .unwrap_or("");
        let node = value
            .pointer("/attributes/node_id")
            .and_then(Value::as_str)
            .unwrap_or(observer);
        if !self_node.is_empty() && node == self_node {
            continue;
        }
        let Some(endpoints) = value.get("endpoints").and_then(Value::as_array) else {
            continue;
        };
        for endpoint in endpoints.iter().filter_map(Value::as_str) {
            let Ok(url) = reqwest::Url::parse(endpoint) else {
                continue;
            };
            if !matches!(url.scheme(), "http" | "https")
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
            {
                continue;
            }
            let Some(host) = url.host_str() else {
                continue;
            };
            if is_loopback_host(host) {
                continue;
            }
            let normalized = endpoint.trim_end_matches('/').to_string();
            if advertise_url
                .is_some_and(|self_url| self_url.trim_end_matches('/') == normalized.as_str())
            {
                continue;
            }
            if !out.iter().any(|seen| seen == &normalized) {
                out.push(normalized);
            }
        }
    }
    out
}

fn is_loopback_host(host: &str) -> bool {
    let host = host.trim_matches(['[', ']']);
    host.eq_ignore_ascii_case("localhost")
        || host.ends_with(".localhost")
        || host
            .parse::<std::net::IpAddr>()
            .map(|ip| ip.is_loopback())
            .unwrap_or(false)
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs())
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discovers_fresh_remote_mcp_endpoints_only() {
        let catalog = json!({
            "schema_version": 1,
            "observations": [
                {
                    "expires_at": 200,
                    "provenance": {"observer": "self-node"},
                    "value": {
                        "kind": "mcp",
                        "endpoints": ["http://10.0.0.1:18805"],
                        "attributes": {"node_id": "self-node"}
                    }
                },
                {
                    "expires_at": 200,
                    "provenance": {"observer": "peer-a"},
                    "value": {
                        "kind": "mcp",
                        "endpoints": ["http://10.0.0.2:18805/", "http://127.0.0.1:18805"],
                        "attributes": {"node_id": "peer-a"}
                    }
                },
                {
                    "expires_at": 100,
                    "provenance": {"observer": "peer-b"},
                    "value": {
                        "kind": "mcp",
                        "endpoints": ["http://10.0.0.3:18805"],
                        "attributes": {"node_id": "peer-b"}
                    }
                },
                {
                    "expires_at": 200,
                    "provenance": {"observer": "peer-c"},
                    "value": {
                        "kind": "ai",
                        "endpoints": ["http://10.0.0.4:4000"],
                        "attributes": {"node_id": "peer-c"}
                    }
                }
            ]
        });
        let urls = parse_service_endpoints(&catalog, "self-node", None, 150);
        assert_eq!(urls, vec!["http://10.0.0.2:18805"]);
    }

    #[test]
    fn self_url_and_loopback_are_excluded() {
        let catalog = json!({
            "observations": [{
                "expires_at": 300,
                "provenance": {"observer": "peer"},
                "value": {
                    "kind": "mcp",
                    "endpoints": [
                        "http://100.74.130.83:18805",
                        "http://127.0.0.1:18805",
                        "https://10.0.0.9:9443"
                    ],
                    "attributes": {"node_id": "peer"}
                }
            }]
        });
        let urls =
            parse_service_endpoints(&catalog, "self", Some("http://100.74.130.83:18805/"), 100);
        assert_eq!(urls, vec!["https://10.0.0.9:9443"]);
    }
}

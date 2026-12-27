//! Host load signal for `/health` (`load.v1`, same formula as the lease
//! publisher `publish-mcp-lease-load.sh`).
//!
//! Binary up/down health kept a saturated agora preferred over idle peers on
//! the public path (2026-12-26: load ~19/12, shed in the lease, yet gateway
//! `/health` hardcoded `ok/ready=true` with no load fields, so the
//! `:18005` origin gate could never withdraw or deprioritise it). The
//! gateway now samples the same signal the lease publisher computes —
//! load1/core and CPU/memory PSI — and reports it in `/health` so the
//! existing origin gate can order read-only `/mcp` origins least-loaded
//! first. One signal, two transports (lease attrs for anycast frontdoor,
//! health JSON for the public gate); no second load scheme.
//!
//! weight = 1000 * min(1-load1_per_core, 1-psi_cpu_some_avg60/50,
//!                     1-psi_mem_full_avg60/10), clamped 0..=1000.
//! shed = weight < 100 || load1_per_core > 1.25 (or no control permits,
//! applied by the caller, which owns the semaphore).

use serde_json::{json, Value};

/// MCP protocol revision this gateway speaks; part of the compat identity
/// the origin gate compares before sending traffic to a standby.
pub const PROTOCOL: &str = "2024-11-05";

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LoadSignal {
    /// Headroom 0..=1000, higher is less loaded. 500 = unknown (frontdoor
    /// parity: a missing signal ranks mid-pack, never as full headroom).
    pub weight_permille: u16,
    pub shed: bool,
    /// False when `/proc` could not be sampled; consumers must not treat
    /// the placeholder weight as a measurement.
    pub known: bool,
    pub load1_per_core: f64,
    pub psi_cpu_some_avg60: f64,
    pub psi_mem_full_avg60: f64,
    pub mem_avail_pct: f64,
    pub cores: usize,
}

impl LoadSignal {
    pub fn unknown(cores: usize) -> Self {
        Self {
            weight_permille: 500,
            shed: false,
            known: false,
            load1_per_core: 0.0,
            psi_cpu_some_avg60: 0.0,
            psi_mem_full_avg60: 0.0,
            mem_avail_pct: 0.0,
            cores,
        }
    }

    pub fn to_json(&self, capable: bool, lanes_age_ms: Option<u64>) -> Value {
        json!({
            "schema": "load.v1",
            "weight_permille": self.weight_permille,
            "shed": self.shed,
            "known": self.known,
            // Directors-capable for read routing: native directors served
            // locally AND the Loam image enabled. Pris 2026-12-26 advertised
            // capable in its lease while `loam_image_enabled=false` and
            // `native_director=0`; health must not repeat that lie.
            "capable": capable,
            "directors_lanes_age_ms": lanes_age_ms,
            "load1_per_core": round3(self.load1_per_core),
            "psi_cpu_some_avg60": round3(self.psi_cpu_some_avg60),
            "psi_mem_full_avg60": round3(self.psi_mem_full_avg60),
            "mem_avail_pct": round3(self.mem_avail_pct),
            "cores": self.cores,
        })
    }
}

fn round3(value: f64) -> f64 {
    (value * 1000.0).round() / 1000.0
}

/// Pure load.v1 computation, identical to the lease publisher's awk.
pub fn compute(load1: f64, cores: usize, psi_cpu_some: f64, psi_mem_full: f64) -> (u16, bool, f64) {
    let cores = cores.max(1) as f64;
    let load1_per_core = load1 / cores;
    let headroom = (1.0 - load1_per_core)
        .min(1.0 - psi_cpu_some / 50.0)
        .min(1.0 - psi_mem_full / 10.0)
        .clamp(0.0, 1.0);
    let weight = (1000.0 * headroom + 0.5) as u16;
    let shed = weight < 100 || load1_per_core > 1.25;
    (weight, shed, load1_per_core)
}

pub fn parse_loadavg(text: &str) -> Option<f64> {
    text.split_whitespace().next()?.parse().ok()
}

/// `some avg10=.. avg60=.. avg300=.. total=..` (cpu/memory pressure files).
pub fn parse_psi_avg60(text: &str, kind: &str) -> Option<f64> {
    for line in text.lines() {
        let mut fields = line.split_whitespace();
        if fields.next() != Some(kind) {
            continue;
        }
        for field in fields {
            if let Some(value) = field.strip_prefix("avg60=") {
                return value.parse().ok();
            }
        }
    }
    None
}

pub fn parse_mem_avail_pct(text: &str) -> Option<f64> {
    let mut total = None;
    let mut avail = None;
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total = rest.split_whitespace().next().and_then(|v| v.parse::<f64>().ok());
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            avail = rest.split_whitespace().next().and_then(|v| v.parse::<f64>().ok());
        }
    }
    match (total, avail) {
        (Some(total), Some(avail)) if total > 0.0 => Some(100.0 * avail / total),
        _ => None,
    }
}

/// Sample `/proc`. Any unreadable input degrades to `known=false` rather
/// than failing health: the gate ranks unknown mid-pack.
pub fn sample() -> LoadSignal {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let Some(load1) = std::fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|text| parse_loadavg(&text))
    else {
        return LoadSignal::unknown(cores);
    };
    let psi_cpu = std::fs::read_to_string("/proc/pressure/cpu")
        .ok()
        .and_then(|text| parse_psi_avg60(&text, "some"))
        .unwrap_or(0.0);
    let psi_mem = std::fs::read_to_string("/proc/pressure/memory")
        .ok()
        .and_then(|text| parse_psi_avg60(&text, "full"))
        .unwrap_or(0.0);
    let mem_avail_pct = std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|text| parse_mem_avail_pct(&text))
        .unwrap_or(0.0);
    let (weight_permille, shed, load1_per_core) = compute(load1, cores, psi_cpu, psi_mem);
    LoadSignal {
        weight_permille,
        shed,
        known: true,
        load1_per_core,
        psi_cpu_some_avg60: psi_cpu,
        psi_mem_full_avg60: psi_mem,
        mem_avail_pct,
        cores,
    }
}

/// Directors read capability, as advertised to the origin gate. Native mode
/// alone is not capability: without the Loam image the native director
/// reads cannot evaluate locally (pris regression, 2026-12-26).
pub fn directors_capable(native_directors: bool, loam_image_enabled: bool) -> bool {
    native_directors && loam_image_enabled
}

/// Compat identity the origin gate requires to match exactly before a
/// standby may receive `/mcp` traffic. Signature covers the static gateway
/// catalog (tool names), protocol, and crate version — deliberately not
/// per-host installed spores/WIT families, which differ legitimately
/// between hosts and are federated; including them would make every
/// standby permanently incompatible (the pre-fix vacuous-compat bug in
/// reverse). A rolling deploy therefore keeps old standbys ineligible
/// until they run the same catalog revision, which is the point.
pub fn compat_json(tool_names: &[&str]) -> Value {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut names: Vec<&str> = tool_names.to_vec();
    names.sort_unstable();
    names.dedup();
    let mut hasher = DefaultHasher::new();
    PROTOCOL.hash(&mut hasher);
    env!("CARGO_PKG_VERSION").hash(&mut hasher);
    for name in &names {
        name.hash(&mut hasher);
    }
    json!({
        "catalog_signature": format!("{:016x}", hasher.finish()),
        "protocol": PROTOCOL,
        "version": env!("CARGO_PKG_VERSION"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn agora_shed_pris_capable_batty_midpack() {
        // 2026-12-26 lane-hosts: agora load 19.4/12 shed w0; pris 4.4/20
        // w~768; batty 8.6/20 w~360 (PSI differs; load term alone shown).
        let (weight, shed, lpc) = compute(19.4, 12, 35.8, 1.5);
        assert_eq!(weight, 0);
        assert!(shed);
        assert!(lpc > 1.25);
        let (weight, shed, _) = compute(4.4, 20, 9.6, 0.0);
        assert!(!shed);
        assert!((700..=800).contains(&weight), "pris weight {weight}");
        // Batty load term alone: 1 - 8.6/20 = 0.57 headroom. (Lease
        // weight sampled at other instants/PSI mixes differs; the formula
        // is what must match the publisher, ordering is what routing uses.)
        let (batty_weight, shed, _) = compute(8.6, 20, 5.9, 2.3);
        assert!(!shed);
        assert_eq!(batty_weight, 570);
        assert!(weight > batty_weight, "pris must outrank batty");
    }

    #[test]
    fn shed_thresholds_match_lease_publisher() {
        // weight < 100 sheds even under the load1/core ceiling.
        let (weight, shed, _) = compute(9.5, 10, 0.0, 0.0);
        assert_eq!(weight, 50);
        assert!(shed);
        // load1/core > 1.25 sheds regardless of PSI headroom.
        let (_, shed, _) = compute(13.0, 10, 0.0, 0.0);
        assert!(shed);
        // Idle host: full headroom, no shed.
        assert_eq!(compute(0.0, 8, 0.0, 0.0), (1000, false, 0.0));
        // Memory pressure alone can shed (psi_mem_full/10 term).
        let (weight, shed, _) = compute(1.0, 20, 0.0, 9.5);
        assert_eq!(weight, 50);
        assert!(shed);
    }

    #[test]
    fn parsers_read_proc_shapes() {
        assert_eq!(parse_loadavg("19.40 18.70 18.90 3/1234 5678"), Some(19.4));
        assert_eq!(parse_loadavg(""), None);
        let psi = "some avg10=1.00 avg60=35.80 avg300=20.00 total=123\n\
                   full avg10=0.50 avg60=1.50 avg300=1.00 total=45\n";
        assert_eq!(parse_psi_avg60(psi, "some"), Some(35.8));
        assert_eq!(parse_psi_avg60(psi, "full"), Some(1.5));
        assert_eq!(parse_psi_avg60(psi, "missing"), None);
        let mem = "MemTotal:       32768000 kB\nMemAvailable:   16384000 kB\n";
        assert_eq!(parse_mem_avail_pct(mem), Some(50.0));
        assert_eq!(parse_mem_avail_pct("MemTotal: 0 kB\n"), None);
    }

    #[test]
    fn capable_requires_native_and_image() {
        assert!(directors_capable(true, true));
        // Pris 2026-12-26: native=directors, image off => not capable.
        assert!(!directors_capable(true, false));
        assert!(!directors_capable(false, true));
        assert!(!directors_capable(false, false));
    }

    #[test]
    fn compat_signature_stable_and_catalog_sensitive() {
        let a = compat_json(&["directors_list", "auth_whoami"]);
        let b = compat_json(&["auth_whoami", "directors_list", "auth_whoami"]);
        assert_eq!(a, b, "order/duplicates must not change signature");
        let c = compat_json(&["directors_list", "auth_whoami", "tasks_create"]);
        assert_ne!(a["catalog_signature"], c["catalog_signature"]);
        assert_eq!(a["protocol"], PROTOCOL);
        assert!(a["version"].as_str().is_some_and(|v| !v.is_empty()));
    }

    #[test]
    fn health_load_json_shape() {
        let signal = LoadSignal {
            weight_permille: 768,
            shed: false,
            known: true,
            load1_per_core: 0.22,
            psi_cpu_some_avg60: 9.6,
            psi_mem_full_avg60: 0.0,
            mem_avail_pct: 25.0,
            cores: 20,
        };
        let value = signal.to_json(true, Some(40_000));
        assert_eq!(value["schema"], "load.v1");
        assert_eq!(value["weight_permille"], 768);
        assert_eq!(value["shed"], false);
        assert_eq!(value["capable"], true);
        assert_eq!(value["directors_lanes_age_ms"], 40_000);
        let unknown = LoadSignal::unknown(12).to_json(false, None);
        assert_eq!(unknown["known"], false);
        assert_eq!(unknown["weight_permille"], 500);
        assert_eq!(unknown["capable"], false);
        assert!(unknown["directors_lanes_age_ms"].is_null());
    }
}

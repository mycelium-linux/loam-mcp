//! Positive-result cache for fpl-auth vouch (2026-12-26 flap).
//!
//! Every authenticated MCP request on every origin used to vouch
//! synchronously against the single batty fpl-auth endpoint with an 8s
//! timeout, so a batty stall made origin failover serially re-vouch
//! against the same dead dependency (~17s `initialize` failures).
//! `LOAM_GATEWAY_AUTH_CACHE_MS` was set fleet-wide but never read.
//!
//! Semantics:
//! - Key = SHA-256(per-process random salt || bearer token) + scope.
//!   The raw token is never stored or logged; the salt means a memory
//!   dump of keys is not an offline token-guessing oracle.
//! - Only successful vouches are cached. 401/403 (and every other
//!   negative) are never cached, and a 401/403 evicts any prior
//!   positive entry so a revoked token cannot be resurrected stale.
//! - Fresh hits are served for `fresh_ttl` (`AUTH_CACHE_MS`, default
//!   30s, clamped to 5min; 0 disables the cache entirely).
//! - Stale-if-error: when re-vouch fails because the dependency is
//!   unavailable (transport error/timeout, HTTP 429/5xx, invalid
//!   JSON), a positive entry up to `stale_ttl` old (default and hard
//!   cap 5min) is served instead. Security tradeoff, bounded: a
//!   token revoked during a vouch outage can keep working for at
//!   most the stale bound after its last successful vouch, and only
//!   while fpl-auth is unreachable — a reachable fpl-auth answering
//!   401/403 always wins immediately and evicts.
//! - Singleflight: concurrent requests for the same token+scope
//!   share one in-flight vouch, including its failure/stale outcome,
//!   instead of stampeding a recovering fpl-auth.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::Value;
use tokio::sync::watch;

/// Hard cap for both fresh and stale windows.
pub const MAX_CACHE_WINDOW: Duration = Duration::from_secs(300);
const MAX_ENTRIES: usize = 4096;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VouchFailure {
    pub status: u16,
    /// True only for dependency-unavailable outcomes (transport
    /// error/timeout, 429, 5xx, invalid JSON). Auth negatives
    /// (401/403/other 4xx) are never dependency failures.
    pub dependency_unavailable: bool,
}

impl VouchFailure {
    pub fn dependency(status: u16) -> Self {
        Self {
            status,
            dependency_unavailable: true,
        }
    }

    pub fn negative(status: u16) -> Self {
        Self {
            status,
            dependency_unavailable: false,
        }
    }

    /// Classify an HTTP status from the vouch endpoint. 429/5xx are
    /// the dependency failing; everything else non-success is a
    /// deterministic negative for this token/scope.
    pub fn from_status(status: u16) -> Self {
        if status == 429 || status >= 500 {
            Self::dependency(status)
        } else {
            Self::negative(status)
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VouchSource {
    /// Served from cache within the fresh TTL; no vouch request.
    Fresh,
    /// Re-vouch failed dependency-unavailable; bounded stale served.
    Stale,
    /// This caller performed the vouch request.
    Fetched,
    /// Shared another concurrent caller's in-flight vouch outcome.
    Shared,
}

#[derive(Clone, Debug)]
pub struct VouchOutcome {
    pub result: Result<Value, VouchFailure>,
    pub source: VouchSource,
    /// Age of the cache entry served (Fresh/Stale only).
    pub age: Option<Duration>,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct Key {
    token_hash: [u8; 32],
    scope: String,
}

// Redacted: the token hash never appears in logs/debug output.
impl std::fmt::Debug for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Key")
            .field("token_hash", &"<redacted>")
            .field("scope", &self.scope)
            .finish()
    }
}

#[derive(Clone)]
struct Entry {
    value: Value,
    fetched_at: Instant,
}

#[derive(Default)]
struct State {
    entries: HashMap<Key, Entry>,
    inflight: HashMap<Key, watch::Receiver<Option<VouchOutcome>>>,
}

pub struct VouchCache {
    salt: [u8; 32],
    state: Mutex<State>,
}

impl Default for VouchCache {
    fn default() -> Self {
        Self::new()
    }
}

impl VouchCache {
    pub fn new() -> Self {
        Self {
            salt: random_salt(),
            state: Mutex::new(State::default()),
        }
    }

    #[cfg(test)]
    fn with_salt(salt: [u8; 32]) -> Self {
        Self {
            salt,
            state: Mutex::new(State::default()),
        }
    }

    fn key_for(&self, token: &str, scope: &str) -> Key {
        let mut material = Vec::with_capacity(self.salt.len() + token.len());
        material.extend_from_slice(&self.salt);
        material.extend_from_slice(token.as_bytes());
        Key {
            token_hash: sha256(&material),
            scope: scope.to_string(),
        }
    }

    /// Resolve a vouch for `token`+`scope`, fetching at most once
    /// per concurrent flight. `fetch` runs only on the leader.
    pub async fn get_or_fetch<F, Fut>(
        &self,
        token: &str,
        scope: &str,
        fresh_ttl: Duration,
        stale_ttl: Duration,
        fetch: F,
    ) -> VouchOutcome
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Value, VouchFailure>>,
    {
        if fresh_ttl.is_zero() {
            // AUTH_CACHE_MS=0 disables caching (and stale) entirely.
            return VouchOutcome {
                result: fetch().await,
                source: VouchSource::Fetched,
                age: None,
            };
        }
        let fresh_ttl = fresh_ttl.min(MAX_CACHE_WINDOW);
        let stale_ttl = stale_ttl.min(MAX_CACHE_WINDOW).max(fresh_ttl);
        let key = self.key_for(token, scope);
        let mut fetch = Some(fetch);
        loop {
            enum Role {
                Fresh(VouchOutcome),
                Follow(watch::Receiver<Option<VouchOutcome>>),
                Lead(watch::Sender<Option<VouchOutcome>>),
            }
            let role = {
                let mut state = self.state.lock().expect("vouch cache lock");
                if let Some(entry) = state.entries.get(&key) {
                    let age = entry.fetched_at.elapsed();
                    if age < fresh_ttl {
                        Role::Fresh(VouchOutcome {
                            result: Ok(entry.value.clone()),
                            source: VouchSource::Fresh,
                            age: Some(age),
                        })
                    } else if let Some(rx) = state.inflight.get(&key) {
                        Role::Follow(rx.clone())
                    } else {
                        let (tx, rx) = watch::channel(None);
                        state.inflight.insert(key.clone(), rx);
                        Role::Lead(tx)
                    }
                } else if let Some(rx) = state.inflight.get(&key) {
                    Role::Follow(rx.clone())
                } else {
                    let (tx, rx) = watch::channel(None);
                    state.inflight.insert(key.clone(), rx);
                    Role::Lead(tx)
                }
            };
            match role {
                Role::Fresh(outcome) => return outcome,
                Role::Follow(mut rx) => {
                    // Leader publishes exactly one outcome; if it was
                    // cancelled (sender dropped) loop and re-compete.
                    match rx.wait_for(|value| value.is_some()).await {
                        Ok(guard) => {
                            let mut outcome =
                                guard.clone().expect("wait_for matched Some outcome");
                            if outcome.source == VouchSource::Fetched {
                                outcome.source = VouchSource::Shared;
                            }
                            return outcome;
                        }
                        Err(_) => continue,
                    }
                }
                Role::Lead(tx) => {
                    let fetch = fetch
                        .take()
                        .expect("only the leader consumes the fetch closure");
                    let outcome = self.lead(&key, stale_ttl, fetch).await;
                    // Publish before removing the flight so followers
                    // that already cloned the receiver see the result;
                    // later arrivals hit the fresh entry or re-lead.
                    let _ = tx.send(Some(outcome.clone()));
                    self.state
                        .lock()
                        .expect("vouch cache lock")
                        .inflight
                        .remove(&key);
                    return outcome;
                }
            }
        }
    }

    async fn lead<Fut>(
        &self,
        key: &Key,
        stale_ttl: Duration,
        fetch: impl FnOnce() -> Fut,
    ) -> VouchOutcome
    where
        Fut: Future<Output = Result<Value, VouchFailure>>,
    {
        match fetch().await {
            Ok(value) => {
                let now = Instant::now();
                {
                    let mut state = self.state.lock().expect("vouch cache lock");
                    state.entries.insert(
                        key.clone(),
                        Entry {
                            value: value.clone(),
                            fetched_at: now,
                        },
                    );
                    prune(&mut state.entries, stale_ttl, now);
                }
                VouchOutcome {
                    result: Ok(value),
                    source: VouchSource::Fetched,
                    age: None,
                }
            }
            Err(failure) => {
                let mut state = self.state.lock().expect("vouch cache lock");
                if failure.status == 401 || failure.status == 403 {
                    // Revoked/insufficient token: never serve stale
                    // for it again, even if fpl-auth later goes down.
                    state.entries.remove(key);
                }
                if failure.dependency_unavailable {
                    if let Some(entry) = state.entries.get(key) {
                        let age = entry.fetched_at.elapsed();
                        if age <= stale_ttl {
                            return VouchOutcome {
                                result: Ok(entry.value.clone()),
                                source: VouchSource::Stale,
                                age: Some(age),
                            };
                        }
                    }
                }
                VouchOutcome {
                    result: Err(failure),
                    source: VouchSource::Fetched,
                    age: None,
                }
            }
        }
    }
}

fn prune(entries: &mut HashMap<Key, Entry>, stale_ttl: Duration, now: Instant) {
    entries.retain(|_, entry| now.duration_since(entry.fetched_at) <= stale_ttl);
    while entries.len() > MAX_ENTRIES {
        let oldest = entries
            .iter()
            .min_by_key(|(_, entry)| entry.fetched_at)
            .map(|(key, _)| key.clone());
        match oldest {
            Some(key) => {
                entries.remove(&key);
            }
            None => break,
        }
    }
}

fn random_salt() -> [u8; 32] {
    use std::io::Read;
    let mut salt = [0u8; 32];
    if let Ok(mut file) = std::fs::File::open("/dev/urandom") {
        if file.read_exact(&mut salt).is_ok() {
            return salt;
        }
    }
    // Fallback only if urandom is unavailable: mix time/pid/address.
    // Still per-process and never persisted or logged.
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
        ^ ((std::process::id() as u128) << 64)
        ^ (&salt as *const _ as u128);
    let mut x = seed;
    for chunk in salt.chunks_mut(8) {
        // xorshift128-ish expansion; uniqueness, not secrecy grade.
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        chunk.copy_from_slice(&x.to_le_bytes()[..chunk.len()]);
    }
    salt
}

/// SHA-256 (FIPS 180-4). Implemented locally so the cache key needs
/// no new dependency in the musl static build; verified against
/// published test vectors in the unit tests below. Used only as a
/// collision-resistant cache key, never as a MAC or password hash.
fn sha256(input: &[u8]) -> [u8; 32] {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];
    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];
    let bit_len = (input.len() as u64).wrapping_mul(8);
    let mut msg = Vec::with_capacity(input.len() + 72);
    msg.extend_from_slice(input);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    for block in msg.chunks_exact(64) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }
        let (mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh) =
            (h[0], h[1], h[2], h[3], h[4], h[5], h[6], h[7]);
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let t1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let t2 = s0.wrapping_add(maj);
            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(t1);
            d = c;
            c = b;
            b = a;
            a = t1.wrapping_add(t2);
        }
        for (slot, value) in h.iter_mut().zip([a, b, c, d, e, f, g, hh]) {
            *slot = slot.wrapping_add(value);
        }
    }
    let mut out = [0u8; 32];
    for (i, word) in h.iter().enumerate() {
        out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    #[test]
    fn sha256_matches_published_vectors() {
        assert_eq!(
            hex(&sha256(b"")),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            hex(&sha256(b"abc")),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        // Padding boundaries (55/56/64/119 bytes of 'a').
        for (len, want) in [
            (55, "9f4390f8d30c2dd92ec9f095b65e2b9ae9b0a925a5258e241c9f1e910f734318"),
            (56, "b35439a4ac6f0948b6d6f9e3c6af0f5f590ce20f1bde7090ef7970686ec6738a"),
            (64, "ffe054fe7ae0cb6dc65c3af9b61d5209f439851db43d0ba5997337df154668eb"),
            (119, "31eba51c313a5c08226adf18d4a359cfdfd8d2e816b13f4af952f7ea6584dcfb"),
            (1000, "41edece42d63e8d9bf515a9ba6932e1c20cbc9f5a5d134645adb5db1b9737ea3"),
        ] {
            assert_eq!(hex(&sha256(&vec![b'a'; len])), want, "len {len}");
        }
    }

    #[test]
    fn key_is_salted_hash_not_token() {
        let cache = VouchCache::with_salt([7u8; 32]);
        let key = cache.key_for("secret-token-value", "mcp:read");
        assert_ne!(key.token_hash, sha256(b"secret-token-value"));
        assert!(!format!("{:?}", key.token_hash).contains("secret"));
        // Same token+scope stable; scope and token both separate keys.
        assert_eq!(key, cache.key_for("secret-token-value", "mcp:read"));
        assert_ne!(key, cache.key_for("secret-token-value", "mcp:write"));
        assert_ne!(key, cache.key_for("other-token", "mcp:read"));
    }

    #[test]
    fn failure_classification() {
        for status in [429, 500, 502, 503, 504] {
            assert!(VouchFailure::from_status(status).dependency_unavailable, "{status}");
        }
        for status in [400, 401, 403, 404] {
            assert!(!VouchFailure::from_status(status).dependency_unavailable, "{status}");
        }
    }

    async fn call(
        cache: &VouchCache,
        token: &str,
        scope: &str,
        fresh: Duration,
        stale: Duration,
        counter: &Arc<AtomicUsize>,
        result: Result<Value, VouchFailure>,
    ) -> VouchOutcome {
        let counter = counter.clone();
        cache
            .get_or_fetch(token, scope, fresh, stale, move || async move {
                counter.fetch_add(1, Ordering::SeqCst);
                result
            })
            .await
    }

    #[tokio::test]
    async fn fresh_hit_skips_fetch_and_scope_separates() {
        let cache = VouchCache::with_salt([1u8; 32]);
        let counter = Arc::new(AtomicUsize::new(0));
        let fresh = Duration::from_secs(30);
        let stale = Duration::from_secs(300);
        let first = call(&cache, "tok", "mcp:read", fresh, stale, &counter, Ok(json!({"email":"a@fpl.dev"}))).await;
        assert_eq!(first.source, VouchSource::Fetched);
        let second = call(&cache, "tok", "mcp:read", fresh, stale, &counter, Ok(json!({"email":"changed"}))).await;
        assert_eq!(second.source, VouchSource::Fresh);
        assert_eq!(second.result.unwrap()["email"], "a@fpl.dev");
        assert_eq!(counter.load(Ordering::SeqCst), 1);
        // Different scope and different token fetch separately.
        call(&cache, "tok", "mcp:write", fresh, stale, &counter, Ok(json!({}))).await;
        call(&cache, "tok2", "mcp:read", fresh, stale, &counter, Ok(json!({}))).await;
        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn stale_only_on_dependency_error_within_bound() {
        let cache = VouchCache::with_salt([2u8; 32]);
        let counter = Arc::new(AtomicUsize::new(0));
        // Fresh 1ms so the entry is immediately re-vouchable; stale 5min.
        let fresh = Duration::from_millis(1);
        let stale = Duration::from_secs(300);
        call(&cache, "tok", "mcp:read", fresh, stale, &counter, Ok(json!({"email":"a@fpl.dev"}))).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        let served = call(
            &cache, "tok", "mcp:read", fresh, stale, &counter,
            Err(VouchFailure::dependency(503)),
        )
        .await;
        assert_eq!(served.source, VouchSource::Stale);
        assert_eq!(served.result.unwrap()["email"], "a@fpl.dev");
        assert!(served.age.is_some());
    }

    #[tokio::test]
    async fn no_stale_beyond_bound() {
        let cache = VouchCache::with_salt([3u8; 32]);
        let counter = Arc::new(AtomicUsize::new(0));
        let fresh = Duration::from_millis(1);
        let stale = Duration::from_millis(10);
        call(&cache, "tok", "mcp:read", fresh, stale, &counter, Ok(json!({}))).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        let outcome = call(
            &cache, "tok", "mcp:read", fresh, stale, &counter,
            Err(VouchFailure::dependency(503)),
        )
        .await;
        assert_eq!(outcome.result.unwrap_err().status, 503);
    }

    #[tokio::test]
    async fn auth_negative_never_cached_never_stale_and_evicts() {
        for status in [401, 403] {
            let cache = VouchCache::with_salt([4u8; 32]);
            let counter = Arc::new(AtomicUsize::new(0));
            let fresh = Duration::from_millis(1);
            let stale = Duration::from_secs(300);
            call(&cache, "tok", "mcp:read", fresh, stale, &counter, Ok(json!({"email":"a"}))).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
            // Reachable fpl-auth says no: that wins over stale.
            let denied = call(
                &cache, "tok", "mcp:read", fresh, stale, &counter,
                Err(VouchFailure::from_status(status)),
            )
            .await;
            assert_eq!(denied.result.unwrap_err().status, status);
            // Entry evicted: a later dependency outage cannot revive it.
            let after = call(
                &cache, "tok", "mcp:read", fresh, stale, &counter,
                Err(VouchFailure::dependency(503)),
            )
            .await;
            assert_eq!(after.result.unwrap_err().status, 503);
            // Negative itself not cached: next call fetches again.
            let before = counter.load(Ordering::SeqCst);
            call(
                &cache, "tok", "mcp:read", fresh, stale, &counter,
                Err(VouchFailure::from_status(status)),
            )
            .await;
            assert_eq!(counter.load(Ordering::SeqCst), before + 1);
        }
    }

    #[tokio::test]
    async fn disabled_cache_always_fetches() {
        let cache = VouchCache::with_salt([5u8; 32]);
        let counter = Arc::new(AtomicUsize::new(0));
        for _ in 0..3 {
            call(
                &cache, "tok", "mcp:read", Duration::ZERO, Duration::from_secs(300),
                &counter, Ok(json!({})),
            )
            .await;
        }
        assert_eq!(counter.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn singleflight_shares_one_fetch() {
        let cache = Arc::new(VouchCache::with_salt([6u8; 32]));
        let counter = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..10 {
            let cache = cache.clone();
            let counter = counter.clone();
            handles.push(tokio::spawn(async move {
                cache
                    .get_or_fetch(
                        "tok",
                        "mcp:read",
                        Duration::from_secs(30),
                        Duration::from_secs(300),
                        move || async move {
                            counter.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(50)).await;
                            Ok(json!({"email":"a@fpl.dev"}))
                        },
                    )
                    .await
            }));
        }
        let mut fetched = 0;
        for handle in handles {
            let outcome = handle.await.unwrap();
            assert_eq!(outcome.result.unwrap()["email"], "a@fpl.dev");
            if outcome.source == VouchSource::Fetched {
                fetched += 1;
            }
        }
        assert_eq!(counter.load(Ordering::SeqCst), 1, "one vouch for 10 callers");
        assert_eq!(fetched, 1);
    }

    #[tokio::test]
    async fn singleflight_shares_dependency_failure() {
        let cache = Arc::new(VouchCache::with_salt([8u8; 32]));
        let counter = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..5 {
            let cache = cache.clone();
            let counter = counter.clone();
            handles.push(tokio::spawn(async move {
                cache
                    .get_or_fetch(
                        "tok",
                        "mcp:read",
                        Duration::from_secs(30),
                        Duration::from_secs(300),
                        move || async move {
                            counter.fetch_add(1, Ordering::SeqCst);
                            tokio::time::sleep(Duration::from_millis(30)).await;
                            Err(VouchFailure::dependency(503))
                        },
                    )
                    .await
            }));
        }
        for handle in handles {
            assert_eq!(handle.await.unwrap().result.unwrap_err().status, 503);
        }
        assert_eq!(counter.load(Ordering::SeqCst), 1);
    }
}

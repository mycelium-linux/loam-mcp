//! Stale-while-revalidate singleflight cache slot (2026-12-25, Lane A).
//!
//! One slot per cached value. Semantics:
//! - Fresh (age < ttl): served, no fetch.
//! - Stale (ttl <= age < ttl + stale_window): served immediately, labelled
//!   stale in the meta; exactly one background refresh runs (singleflight),
//!   the lock is never held across the fetch.
//! - Cold / expired past the stale window: callers join the one in-flight
//!   refresh and share its result or its failure. No serial retries: a
//!   failure is negative-cached for `backoff`, during which cold callers
//!   fail fast with the recorded error and stale callers keep the stale
//!   value without re-fetching.
//! - `force` joins/starts a refresh and waits for it (still singleflight,
//!   still bounded by backoff when a value or a recent failure exists).
//! - A panicking fetch is contained (inner spawn) and recorded as a
//!   failure; `refreshing` always clears and waiters always wake.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tokio::sync::{Mutex, Notify};

#[derive(Debug, Clone)]
pub struct SwrMeta {
    pub age_ms: Option<u64>,
    pub stale: bool,
    pub refreshing: bool,
    pub last_error: Option<String>,
    pub ttl_ms: u64,
    pub stale_window_ms: u64,
}

impl SwrMeta {
    pub fn to_json(&self) -> Value {
        json!({
            "age_ms": self.age_ms,
            "stale": self.stale,
            "refreshing": self.refreshing,
            "last_error": self.last_error,
            "ttl_ms": self.ttl_ms,
            "stale_window_ms": self.stale_window_ms,
        })
    }
}

struct State<T, E> {
    value: Option<(Instant, T)>,
    refreshing: bool,
    last_error: Option<(Instant, E)>,
    generation: u64,
}

pub struct Swr<T, E> {
    state: Arc<Mutex<State<T, E>>>,
    notify: Arc<Notify>,
    fresh: Duration,
    stale_window: Duration,
    backoff: Duration,
}

impl<T, E> Clone for Swr<T, E> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
            notify: self.notify.clone(),
            fresh: self.fresh,
            stale_window: self.stale_window,
            backoff: self.backoff,
        }
    }
}

impl<T, E> Swr<T, E>
where
    T: Clone + Send + 'static,
    E: Clone + ToString + From<String> + Send + 'static,
{
    pub fn new(fresh: Duration, stale_window: Duration, backoff: Duration) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                value: None,
                refreshing: false,
                last_error: None,
                generation: 0,
            })),
            notify: Arc::new(Notify::new()),
            fresh,
            stale_window,
            backoff,
        }
    }

    pub fn seeded(value: T, fresh: Duration, stale_window: Duration, backoff: Duration) -> Self {
        let slot = Self::new(fresh, stale_window, backoff);
        // Seeding happens before the slot is shared; try_lock cannot contend.
        if let Ok(mut state) = slot.state.try_lock() {
            state.value = Some((Instant::now(), value));
        }
        slot
    }

    fn meta(&self, state: &State<T, E>, stale: bool, refreshing: bool) -> SwrMeta {
        SwrMeta {
            age_ms: state
                .value
                .as_ref()
                .map(|(at, _)| at.elapsed().as_millis() as u64),
            stale,
            refreshing,
            last_error: state
                .last_error
                .as_ref()
                .map(|(_, error)| error.to_string()),
            ttl_ms: self.fresh.as_millis() as u64,
            stale_window_ms: self.stale_window.as_millis() as u64,
        }
    }

    /// Current value + meta without fetching (health / merge-previous).
    pub async fn peek(&self) -> Option<(T, SwrMeta)> {
        let state = self.state.lock().await;
        let (_, value) = state.value.as_ref()?;
        let stale = state
            .value
            .as_ref()
            .map(|(at, _)| at.elapsed() >= self.fresh)
            .unwrap_or(true);
        Some((value.clone(), self.meta(&state, stale, state.refreshing)))
    }

    pub async fn meta_now(&self) -> SwrMeta {
        let state = self.state.lock().await;
        let stale = state
            .value
            .as_ref()
            .map(|(at, _)| at.elapsed() >= self.fresh)
            .unwrap_or(true);
        self.meta(&state, stale, state.refreshing)
    }

    pub async fn invalidate(&self) {
        let mut state = self.state.lock().await;
        state.value = None;
        state.last_error = None;
        state.generation = state.generation.wrapping_add(1);
        drop(state);
        self.notify.notify_waiters();
    }

    fn spawn_refresh<F, Fut>(&self, fetch: F, generation: u64)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
    {
        let state = self.state.clone();
        let notify = self.notify.clone();
        tokio::spawn(async move {
            let result = tokio::spawn(async move { fetch().await }).await;
            {
                let mut state = state.lock().await;
                if state.generation == generation {
                    match result {
                        Ok(Ok(value)) => {
                            state.value = Some((Instant::now(), value));
                            state.last_error = None;
                        }
                        Ok(Err(error)) => {
                            state.last_error = Some((Instant::now(), error));
                        }
                        Err(join_error) => {
                            state.last_error = Some((
                                Instant::now(),
                                E::from(format!("cache refresh panicked: {join_error}")),
                            ));
                        }
                    }
                }
                state.refreshing = false;
            }
            notify.notify_waiters();
        });
    }

    pub async fn get<F, Fut>(&self, force: bool, fetch: F) -> Result<(T, SwrMeta), E>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<T, E>> + Send + 'static,
    {
        let mut fetch = Some(fetch);
        let mut joined_refresh = false;
        loop {
            // Enable before checking state so a completion between the
            // check and the wait cannot be missed.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self.state.lock().await;
                let age = state.value.as_ref().map(|(at, _)| at.elapsed());
                let in_backoff = state
                    .last_error
                    .as_ref()
                    .map(|(at, _)| at.elapsed() < self.backoff)
                    .unwrap_or(false);

                if !force {
                    if let Some(age) = age {
                        if age < self.fresh {
                            let value = state.value.as_ref().unwrap().1.clone();
                            let meta = self.meta(&state, false, state.refreshing);
                            return Ok((value, meta));
                        }
                        if age < self.fresh + self.stale_window {
                            let value = state.value.as_ref().unwrap().1.clone();
                            let mut refreshing = state.refreshing;
                            if !refreshing && !in_backoff {
                                if let Some(fetch) = fetch.take() {
                                    state.refreshing = true;
                                    refreshing = true;
                                    let generation = state.generation;
                                    self.spawn_refresh(fetch, generation);
                                }
                            }
                            let meta = self.meta(&state, true, refreshing);
                            return Ok((value, meta));
                        }
                    }
                } else if joined_refresh && !state.refreshing {
                    // The refresh we joined has finished: share its outcome.
                    if let Some((_, value)) = state.value.as_ref() {
                        let stale = age.map(|age| age >= self.fresh).unwrap_or(true);
                        let meta = self.meta(&state, stale, false);
                        return Ok((value.clone(), meta));
                    }
                    if let Some((_, error)) = state.last_error.as_ref() {
                        return Err(error.clone());
                    }
                }

                if state.refreshing {
                    joined_refresh = true;
                } else if in_backoff {
                    // Negative cache: never hammer a failing dependency.
                    if let Some((_, value)) = state.value.as_ref() {
                        let stale = age.map(|age| age >= self.fresh).unwrap_or(true);
                        let meta = self.meta(&state, stale, false);
                        return Ok((value.clone(), meta));
                    }
                    if let Some((_, error)) = state.last_error.as_ref() {
                        return Err(error.clone());
                    }
                    unreachable!("in_backoff implies a recorded error");
                } else if let Some(fetch) = fetch.take() {
                    state.refreshing = true;
                    joined_refresh = true;
                    let generation = state.generation;
                    self.spawn_refresh(fetch, generation);
                } else {
                    // Our fetch was consumed by an earlier loop turn and no
                    // refresh is running: re-check state next turn. This is
                    // only reachable after invalidate() mid-wait.
                    joined_refresh = false;
                    continue;
                }
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn slot() -> Swr<String, String> {
        Swr::new(
            Duration::from_millis(50),
            Duration::from_millis(500),
            Duration::from_millis(80),
        )
    }

    #[tokio::test]
    async fn fresh_hit_does_not_refetch() {
        let slot = slot();
        let count = Arc::new(AtomicUsize::new(0));
        for _ in 0..3 {
            let count = count.clone();
            let (value, meta) = slot
                .get(false, move || async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok::<_, String>("v1".to_string())
                })
                .await
                .unwrap();
            assert_eq!(value, "v1");
            assert!(!meta.stale);
        }
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn stale_served_immediately_while_one_refresh_runs() {
        let slot = slot();
        let (value, _) = slot
            .get(false, || async { Ok::<_, String>("old".to_string()) })
            .await
            .unwrap();
        assert_eq!(value, "old");
        tokio::time::sleep(Duration::from_millis(70)).await;

        let count = Arc::new(AtomicUsize::new(0));
        let started = Instant::now();
        for _ in 0..5 {
            let count = count.clone();
            let (value, meta) = slot
                .get(false, move || async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    Ok::<_, String>("new".to_string())
                })
                .await
                .unwrap();
            assert_eq!(value, "old", "stale value served, not blocked on refresh");
            assert!(meta.stale, "stale must be labelled");
            assert!(meta.age_ms.unwrap() >= 50);
        }
        assert!(
            started.elapsed() < Duration::from_millis(100),
            "stale rounds must be fast: {:?}",
            started.elapsed()
        );
        // Poll for the refresh to land: with a 50ms TTL the refreshed
        // value goes stale again quickly, so a fixed sleep races the TTL
        // boundary (flaky under load). The fetch closure returns "new"
        // too, so a stale round re-refreshes to the same value.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let (value, meta) = slot
                .get(false, || async { Ok::<_, String>("new".to_string()) })
                .await
                .unwrap();
            if value == "new" && !meta.stale {
                break;
            }
            assert!(Instant::now() < deadline, "refresh never landed fresh");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(count.load(Ordering::SeqCst), 1, "singleflight refresh");
    }

    #[tokio::test]
    async fn cold_concurrent_callers_share_one_fetch() {
        let slot = slot();
        let count = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..8 {
            let slot = slot.clone();
            let count = count.clone();
            handles.push(tokio::spawn(async move {
                slot.get(false, move || async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    Ok::<_, String>("shared".to_string())
                })
                .await
            }));
        }
        for handle in handles {
            let (value, _) = handle.await.unwrap().unwrap();
            assert_eq!(value, "shared");
        }
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cold_failure_is_shared_and_negative_cached() {
        let slot = slot();
        let count = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..6 {
            let slot = slot.clone();
            let count = count.clone();
            handles.push(tokio::spawn(async move {
                slot.get(false, move || async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Err::<String, _>("boom".to_string())
                })
                .await
            }));
        }
        for handle in handles {
            assert_eq!(handle.await.unwrap().unwrap_err(), "boom");
        }
        assert_eq!(count.load(Ordering::SeqCst), 1, "one eval, shared failure");

        // Negative cache: immediate retry fails fast without a new fetch.
        let count2 = count.clone();
        let started = Instant::now();
        let err = slot
            .get(false, move || async move {
                count2.fetch_add(1, Ordering::SeqCst);
                Ok::<_, String>("recovered".to_string())
            })
            .await
            .unwrap_err();
        assert_eq!(err, "boom");
        assert!(started.elapsed() < Duration::from_millis(30));
        assert_eq!(count.load(Ordering::SeqCst), 1);

        // After backoff, a retry runs and succeeds.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let (value, meta) = slot
            .get(false, || async { Ok::<_, String>("recovered".to_string()) })
            .await
            .unwrap();
        assert_eq!(value, "recovered");
        assert!(meta.last_error.is_none());
    }

    #[tokio::test]
    async fn stale_value_survives_refresh_failure_without_hammering() {
        let slot = slot();
        slot.get(false, || async { Ok::<_, String>("old".to_string()) })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(70)).await;
        let count = Arc::new(AtomicUsize::new(0));
        for _ in 0..3 {
            let count = count.clone();
            let (value, meta) = slot
                .get(false, move || async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Err::<String, _>("down".to_string())
                })
                .await
                .unwrap();
            assert_eq!(value, "old");
            assert!(meta.stale);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(count.load(Ordering::SeqCst), 1, "backoff stops re-fetch");
        let (_, meta) = slot.peek().await.unwrap();
        assert_eq!(meta.last_error.as_deref(), Some("down"));
    }

    #[tokio::test]
    async fn force_joins_refresh_and_waits_for_new_value() {
        let slot = slot();
        slot.get(false, || async { Ok::<_, String>("v1".to_string()) })
            .await
            .unwrap();
        let (value, meta) = slot
            .get(true, || async { Ok::<_, String>("v2".to_string()) })
            .await
            .unwrap();
        assert_eq!(value, "v2");
        assert!(!meta.stale);
    }

    #[tokio::test]
    async fn panicking_fetch_is_recorded_not_stuck() {
        let slot = slot();
        let err = slot
            .get(false, || async {
                panic!("fetch exploded");
                #[allow(unreachable_code)]
                Ok::<_, String>("never".to_string())
            })
            .await
            .unwrap_err();
        assert!(err.contains("panicked"), "{err}");
        assert!(!slot.meta_now().await.refreshing);
    }
}

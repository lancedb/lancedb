// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! A cache that refreshes values in the background before they expire.
//!
//! See [`BackgroundCache`] for details.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use futures::future::{BoxFuture, Shared};

pub type SharedFut<V, E> = Shared<BoxFuture<'static, Result<V, Arc<E>>>>;

pub enum State<V, E> {
    Empty,
    Current(V, clock::Instant),
    Refreshing {
        previous: Option<(V, clock::Instant)>,
        future: SharedFut<V, E>,
    },
}

impl<V: Clone, E> State<V, E> {
    fn fresh_value(&self, ttl: Duration, refresh_window: Duration) -> Option<V> {
        let fresh_threshold = ttl - refresh_window;
        match self {
            Self::Current(value, cached_at) => {
                if clock::now().duration_since(*cached_at) < fresh_threshold {
                    Some(value.clone())
                } else {
                    None
                }
            }
            Self::Refreshing {
                previous: Some((value, cached_at)),
                ..
            } => {
                if clock::now().duration_since(*cached_at) < fresh_threshold {
                    Some(value.clone())
                } else {
                    None
                }
            }
            _ => None,
        }
    }
}

pub struct CacheInner<V, E> {
    state: State<V, E>,
    /// Advances on every state transition, fencing out stale cache writes.
    generation: u64,
}

impl<V: Clone, E> CacheInner<V, E> {
    fn set_state(&mut self, state: State<V, E>) {
        self.state = state;
        self.generation = self.generation.wrapping_add(1);
    }

    fn finish_refresh(&mut self, value: Option<V>) {
        let state = match value {
            Some(value) => State::Current(value, clock::now()),
            None => match &mut self.state {
                State::Refreshing { previous, .. } => previous
                    .take()
                    .map_or(State::Empty, |(value, time)| State::Current(value, time)),
                _ => State::Empty,
            },
        };
        self.set_state(state);
    }

    /// A caller can finish polling the shared future before the spawned task
    /// gets the lock. Publish that result before consulting the cache.
    fn settle_completed_refresh(&mut self) {
        if let State::Refreshing { future, .. } = &self.state
            && let Some(result) = future.peek()
        {
            self.finish_refresh(result.as_ref().ok().cloned());
        }
    }
}

pub enum Action<V, E> {
    Return(V),
    Wait(SharedFut<V, E>),
}

/// A cache that refreshes values in the background before they expire.
///
/// The cache has three states:
/// - **Empty**: No cached value. The next [`get()`](Self::get) blocks until a fetch completes.
/// - **Current**: A valid cached value with a timestamp. Returns immediately if fresh.
/// - **Refreshing**: A fetch is in progress. Returns the previous value if still valid,
///   otherwise blocks until the fetch completes.
///
/// When the cached value enters the refresh window (close to TTL expiry),
/// [`get()`](Self::get) starts a background fetch and returns the current value
/// immediately. Multiple concurrent callers share a single in-flight fetch.
pub struct BackgroundCache<V, E> {
    inner: Arc<Mutex<CacheInner<V, E>>>,
    ttl: Duration,
    refresh_window: Duration,
}

impl<V, E> std::fmt::Debug for BackgroundCache<V, E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BackgroundCache")
            .field("ttl", &self.ttl)
            .field("refresh_window", &self.refresh_window)
            .finish_non_exhaustive()
    }
}

impl<V, E> Clone for BackgroundCache<V, E> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            ttl: self.ttl,
            refresh_window: self.refresh_window,
        }
    }
}

impl<V, E> BackgroundCache<V, E>
where
    V: Clone + Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    pub fn new(ttl: Duration, refresh_window: Duration) -> Self {
        assert!(
            refresh_window < ttl,
            "refresh_window ({refresh_window:?}) must be less than ttl ({ttl:?})"
        );
        #[cfg(test)]
        {
            // Tests may advance the thread-local mock clock and leave it behind for
            // the next test that happens to run on the same worker thread. Each new
            // cache should start from a clean clock state instead of inheriting
            // unrelated mock time from a previous test.
            clock::clear_mock();
        }
        Self {
            inner: Arc::new(Mutex::new(CacheInner {
                state: State::Empty,
                generation: 0,
            })),
            ttl,
            refresh_window,
        }
    }

    /// Returns the cached value if it's fresh (not in the refresh window).
    ///
    /// This is a cheap synchronous check useful as a fast path before
    /// constructing a fetch closure for [`get()`](Self::get).
    pub fn try_get(&self) -> Option<V> {
        let mut cache = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        cache.settle_completed_refresh();
        cache.state.fresh_value(self.ttl, self.refresh_window)
    }

    /// Get the cached value, fetching if needed.
    ///
    /// The closure is called to create the fetch future only when a new fetch
    /// is needed. If the cache already has an in-flight fetch, the closure is
    /// not called and the caller joins the existing fetch.
    pub async fn get<F, Fut>(&self, fetch: F) -> Result<V, Arc<E>>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<V, E>> + Send + 'static,
    {
        if let Some(value) = self.try_get() {
            return Ok(value);
        }

        // Slow path
        let mut fetch = Some(fetch);
        let action = {
            let mut cache = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            self.determine_action(&mut cache, &mut fetch)
        };

        match action {
            Action::Return(value) => Ok(value),
            Action::Wait(fut) => fut.await,
        }
    }

    /// Pre-populate the cache with an initial value.
    ///
    /// This avoids a blocking fetch on the first [`get()`](Self::get) call.
    /// Any in-flight background fetch from before this call will not overwrite
    /// or clear the seeded value.
    pub fn seed(&self, value: V) {
        let mut cache = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        cache.set_state(State::Current(value, clock::now()));
    }

    /// Return the generation after settling any already-completed refresh.
    #[cfg(any(test, feature = "remote"))]
    pub fn generation(&self) -> u64 {
        let mut cache = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        cache.settle_completed_refresh();
        cache.generation
    }

    /// Seed only if the cache has not changed since `expected_generation`.
    #[cfg(any(test, feature = "remote"))]
    pub fn seed_if_generation(&self, expected_generation: u64, value: V) -> bool {
        let mut cache = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        cache.settle_completed_refresh();
        if cache.generation != expected_generation {
            return false;
        }
        cache.set_state(State::Current(value, clock::now()));
        true
    }

    /// Invalidate the cache. The next [`get()`](Self::get) will start a fresh fetch.
    ///
    /// Any in-flight background fetch from before this call will not update the
    /// cache (the generation counter prevents stale writes).
    pub fn invalidate(&self) {
        let mut cache = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        cache.set_state(State::Empty);
    }

    fn determine_action<F, Fut>(
        &self,
        cache: &mut CacheInner<V, E>,
        fetch: &mut Option<F>,
    ) -> Action<V, E>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<V, E>> + Send + 'static,
    {
        cache.settle_completed_refresh();
        match &cache.state {
            State::Empty => {
                let f = fetch
                    .take()
                    .expect("fetch closure required for empty cache");
                let shared = self.start_fetch(cache, f, None);
                Action::Wait(shared)
            }
            State::Current(value, cached_at) => {
                let elapsed = clock::now().duration_since(*cached_at);
                if elapsed < self.ttl - self.refresh_window {
                    Action::Return(value.clone())
                } else if elapsed < self.ttl {
                    // In refresh window: start background fetch, return current value
                    let value = value.clone();
                    let previous = Some((value.clone(), *cached_at));
                    if let Some(f) = fetch.take() {
                        // The spawned task inside start_fetch drives the future;
                        // we don't need to await the returned handle here.
                        drop(self.start_fetch(cache, f, previous));
                    }
                    Action::Return(value)
                } else {
                    // Expired: must wait for fetch
                    let previous = Some((value.clone(), *cached_at));
                    let f = fetch
                        .take()
                        .expect("fetch closure required for expired cache");
                    let shared = self.start_fetch(cache, f, previous);
                    Action::Wait(shared)
                }
            }
            State::Refreshing { previous, future } => {
                if let Some((value, cached_at)) = previous {
                    if clock::now().duration_since(*cached_at) < self.ttl {
                        Action::Return(value.clone())
                    } else {
                        Action::Wait(future.clone())
                    }
                } else {
                    Action::Wait(future.clone())
                }
            }
        }
    }

    fn start_fetch<F, Fut>(
        &self,
        cache: &mut CacheInner<V, E>,
        fetch: F,
        previous: Option<(V, clock::Instant)>,
    ) -> SharedFut<V, E>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<V, E>> + Send + 'static,
    {
        let shared = async move { (fetch)().await.map_err(Arc::new) }
            .boxed()
            .shared();
        cache.set_state(State::Refreshing {
            previous,
            future: shared.clone(),
        });
        let generation = cache.generation;

        // Spawn task to eagerly drive the future and update state on completion
        let inner = self.inner.clone();
        let fut_for_spawn = shared.clone();
        tokio::spawn(async move {
            let result = fut_for_spawn.await;
            let mut cache = inner.lock().unwrap_or_else(|e| e.into_inner());
            // Only update if the cache state has not moved on since this fetch started
            if cache.generation != generation {
                return;
            }
            cache.finish_refresh(result.ok());
        });

        shared
    }
}

#[cfg(test)]
pub mod clock {
    use std::cell::Cell;
    use std::time::Duration;

    // Re-export Instant so callers use the same type
    pub use std::time::Instant;

    thread_local! {
        static MOCK_NOW: Cell<Option<Instant>> = const { Cell::new(None) };
    }

    pub fn now() -> Instant {
        MOCK_NOW.with(|mock| mock.get().unwrap_or_else(Instant::now))
    }

    pub fn advance_by(duration: Duration) {
        MOCK_NOW.with(|mock| {
            let current = mock.get().unwrap_or_else(Instant::now);
            mock.set(Some(current + duration));
        });
    }

    /// Start mock time at the current instant if not already pinned.
    pub fn pin() {
        MOCK_NOW.with(|mock| {
            if mock.get().is_none() {
                mock.set(Some(Instant::now()));
            }
        });
    }

    #[allow(dead_code)]
    pub fn clear_mock() {
        MOCK_NOW.with(|mock| mock.set(None));
    }
}

#[cfg(not(test))]
mod clock {
    // Re-export Instant so callers use the same type
    pub use std::time::Instant;

    pub fn now() -> Instant {
        Instant::now()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Debug)]
    struct TestError(String);

    impl std::fmt::Display for TestError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "{}", self.0)
        }
    }

    const TEST_TTL: Duration = Duration::from_secs(30);
    const TEST_REFRESH_WINDOW: Duration = Duration::from_secs(5);

    fn new_cache() -> BackgroundCache<String, TestError> {
        BackgroundCache::new(TEST_TTL, TEST_REFRESH_WINDOW)
    }

    fn ok_fetcher(
        counter: Arc<AtomicUsize>,
        value: &str,
    ) -> impl FnOnce() -> BoxFuture<'static, Result<String, TestError>> + Send + 'static {
        let value = value.to_string();
        move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async move { Ok(value) }.boxed()
        }
    }

    fn err_fetcher(
        counter: Arc<AtomicUsize>,
        msg: &str,
    ) -> impl FnOnce() -> BoxFuture<'static, Result<String, TestError>> + Send + 'static {
        let msg = msg.to_string();
        move || {
            counter.fetch_add(1, Ordering::SeqCst);
            async move { Err(TestError(msg)) }.boxed()
        }
    }

    #[tokio::test]
    async fn test_basic_caching() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        let v1 = cache.get(ok_fetcher(count.clone(), "hello")).await.unwrap();
        assert_eq!(v1, "hello");
        assert_eq!(count.load(Ordering::SeqCst), 1);

        // Second call triggers peek transition to Current, returns cached
        let v2 = cache.get(ok_fetcher(count.clone(), "hello")).await.unwrap();
        assert_eq!(v2, "hello");
        assert_eq!(count.load(Ordering::SeqCst), 1);

        // Third call still cached
        let v3 = cache.get(ok_fetcher(count.clone(), "hello")).await.unwrap();
        assert_eq!(v3, "hello");
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_try_get_returns_none_when_empty() {
        let cache: BackgroundCache<String, TestError> = new_cache();
        assert!(cache.try_get().is_none());
    }

    #[tokio::test]
    async fn test_try_get_returns_value_when_fresh() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        cache.get(ok_fetcher(count.clone(), "hello")).await.unwrap();
        assert_eq!(cache.try_get().unwrap(), "hello");
    }

    #[tokio::test]
    async fn test_try_get_returns_none_in_refresh_window() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        cache.get(ok_fetcher(count.clone(), "hello")).await.unwrap();
        cache.get(ok_fetcher(count.clone(), "hello")).await.unwrap(); // peek

        clock::advance_by(Duration::from_secs(26));
        assert!(cache.try_get().is_none());
    }

    #[tokio::test]
    async fn test_ttl_expiration() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap();
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap(); // peek
        assert_eq!(count.load(Ordering::SeqCst), 1);

        clock::advance_by(Duration::from_secs(31));

        let v = cache.get(ok_fetcher(count.clone(), "v2")).await.unwrap();
        assert_eq!(v, "v2");
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_invalidate_forces_refetch() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap();
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap(); // peek
        assert_eq!(count.load(Ordering::SeqCst), 1);

        cache.invalidate();

        let v = cache.get(ok_fetcher(count.clone(), "v2")).await.unwrap();
        assert_eq!(v, "v2");
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_concurrent_get_single_fetch() {
        let cache = Arc::new(new_cache());
        let count = Arc::new(AtomicUsize::new(0));

        let mut handles = Vec::new();
        for _ in 0..10 {
            let cache = cache.clone();
            let count = count.clone();
            handles.push(tokio::spawn(async move {
                cache.get(ok_fetcher(count, "hello")).await.unwrap()
            }));
        }

        let results: Vec<String> = futures::future::try_join_all(handles).await.unwrap();
        for r in &results {
            assert_eq!(r, "hello");
        }
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn test_background_refresh_in_window() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        // Populate and transition to Current
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap();
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap(); // peek
        assert_eq!(count.load(Ordering::SeqCst), 1);

        // Move into refresh window
        clock::advance_by(Duration::from_secs(26));

        // Returns cached value and starts background fetch
        let v = cache.get(ok_fetcher(count.clone(), "v2")).await.unwrap();
        assert_eq!(v, "v1"); // Still old value
        assert_eq!(count.load(Ordering::SeqCst), 1); // bg task hasn't run yet

        // Advance past TTL to force waiting on the shared future
        clock::advance_by(Duration::from_secs(30));

        let v = cache.get(ok_fetcher(count.clone(), "v3")).await.unwrap();
        assert_eq!(count.load(Ordering::SeqCst), 2);
        assert_eq!(v, "v2"); // Got the bg refresh result
    }

    #[tokio::test]
    async fn test_no_duplicate_background_refreshes() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        // Populate and transition to Current
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap();
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap(); // peek
        assert_eq!(count.load(Ordering::SeqCst), 1);

        // Move into refresh window
        clock::advance_by(Duration::from_secs(26));

        // Multiple calls should all return cached, only one bg fetch
        for _ in 0..5 {
            let v = cache.get(ok_fetcher(count.clone(), "v2")).await.unwrap();
            assert_eq!(v, "v1");
        }

        // Drive the shared future to completion
        clock::advance_by(Duration::from_secs(30));
        cache.get(ok_fetcher(count.clone(), "v3")).await.unwrap();

        // Only 1 additional fetch (the background refresh)
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_background_refresh_error_preserves_cache() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        // Populate and transition to Current
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap();
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap(); // peek
        assert_eq!(count.load(Ordering::SeqCst), 1);

        // Move into refresh window
        clock::advance_by(Duration::from_secs(26));

        // Start bg refresh that will fail, returns cached value
        let v = cache.get(err_fetcher(count.clone(), "fail")).await.unwrap();
        assert_eq!(v, "v1");

        // Still in refresh window, previous is valid
        let v = cache.get(err_fetcher(count.clone(), "fail")).await.unwrap();
        assert_eq!(v, "v1");

        // Advance past TTL to drive the failed future
        clock::advance_by(Duration::from_secs(30));

        // The peek error path restores previous, but it's expired,
        // so a new fetch is needed. This one also fails.
        let result = cache.get(err_fetcher(count.clone(), "fail again")).await;
        assert!(result.is_err());
        assert_eq!(count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn test_invalidation_during_fetch_prevents_stale_update() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        // Populate and transition to Current
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap();
        cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap(); // peek

        // Move into refresh window to start background fetch
        clock::advance_by(Duration::from_secs(26));
        cache.get(ok_fetcher(count.clone(), "stale")).await.unwrap();

        // Invalidate before bg task completes
        cache.invalidate();

        // Advance past TTL
        clock::advance_by(Duration::from_secs(30));

        // Should get fresh data, not the stale background result
        let v = cache.get(ok_fetcher(count.clone(), "fresh")).await.unwrap();
        assert_eq!(v, "fresh");
    }

    /// Helper: poison the inner mutex of a BackgroundCache.
    fn poison_cache(cache: &BackgroundCache<String, TestError>) {
        let inner = cache.inner.clone();
        let handle = std::thread::spawn(move || {
            let _guard = inner.lock().unwrap();
            panic!("intentional panic to poison mutex");
        });
        let _ = handle.join();
        assert!(cache.inner.lock().is_err(), "mutex should be poisoned");
    }

    #[tokio::test]
    async fn test_try_get_recovers_from_poisoned_lock() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        // Seed a value first
        cache.get(ok_fetcher(count.clone(), "hello")).await.unwrap();
        cache.get(ok_fetcher(count.clone(), "hello")).await.unwrap(); // peek

        poison_cache(&cache);

        // try_get() should not panic — it recovers via unwrap_or_else
        let result = cache.try_get();
        // The value may or may not be fresh depending on timing, but it must not panic
        let _ = result;
    }

    #[tokio::test]
    async fn test_get_recovers_from_poisoned_lock() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        poison_cache(&cache);

        // get() should not panic — it recovers and can still fetch
        let result = cache.get(ok_fetcher(count.clone(), "recovered")).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap(), "recovered");
    }

    #[tokio::test]
    async fn test_seed_recovers_from_poisoned_lock() {
        let cache = new_cache();
        poison_cache(&cache);

        // seed() should not panic
        cache.seed("seeded".to_string());
    }

    #[tokio::test]
    async fn test_invalidate_recovers_from_poisoned_lock() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        cache.get(ok_fetcher(count.clone(), "hello")).await.unwrap();

        poison_cache(&cache);

        // invalidate() should not panic
        cache.invalidate();
    }

    #[test]
    fn test_seed_if_generation_succeeds_when_unchanged() {
        let cache = new_cache();
        let generation = cache.generation();

        assert!(cache.seed_if_generation(generation, "seeded".into()));
        assert!(!cache.seed_if_generation(generation, "stale".into()));
        assert_eq!(cache.try_get().as_deref(), Some("seeded"));
    }

    #[tokio::test]
    async fn test_seed_if_generation_rejects_after_invalidation_seed_or_fetch_start() {
        let cache = new_cache();
        cache.seed("old".into());
        let generation = cache.generation();
        cache.invalidate();
        assert!(!cache.seed_if_generation(generation, "old".into()));
        assert!(cache.try_get().is_none());

        let generation = cache.generation();
        cache.seed("new".into());
        assert!(!cache.seed_if_generation(generation, "old".into()));
        assert_eq!(cache.try_get().as_deref(), Some("new"));

        cache.invalidate();
        let generation = cache.generation();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut fetch = std::pin::pin!(cache.get(move || async move { Ok(rx.await.unwrap()) }));
        assert!(futures::poll!(&mut fetch).is_pending());
        assert!(!cache.seed_if_generation(generation, "old".into()));
        tx.send("fetched".into()).unwrap();
        assert_eq!(fetch.await.unwrap(), "fetched");
    }

    #[tokio::test]
    async fn test_seed_if_generation_supersedes_preexisting_inflight_fetch() {
        let cache = new_cache();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut fetch = std::pin::pin!(cache.get(move || async move { Ok(rx.await.unwrap()) }));
        assert!(futures::poll!(&mut fetch).is_pending());

        assert!(cache.seed_if_generation(cache.generation(), "newer".into()));
        tx.send("older".into()).unwrap();
        assert_eq!(fetch.await.unwrap(), "older");
        tokio::task::yield_now().await;
        assert_eq!(cache.try_get().as_deref(), Some("newer"));
    }

    #[tokio::test]
    async fn test_generation_and_try_get_settle_completed_refresh_before_spawned_task() {
        let count = Arc::new(AtomicUsize::new(0));
        let cache = new_cache();
        cache
            .get(ok_fetcher(count.clone(), "fetched"))
            .await
            .unwrap();
        assert_eq!(cache.try_get().as_deref(), Some("fetched"));

        cache.invalidate();
        cache.get(ok_fetcher(count, "fetched")).await.unwrap();
        let generation = cache.generation();
        tokio::task::yield_now().await;
        assert!(cache.seed_if_generation(generation, "newer".into()));
        assert_eq!(cache.try_get().as_deref(), Some("newer"));
    }

    #[rstest::rstest]
    #[case::before_spawned_task(false)]
    #[case::after_spawned_task(true)]
    #[tokio::test]
    async fn test_seed_if_generation_does_not_overwrite_completed_fetch(#[case] background: bool) {
        let cache = new_cache();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let (completed_tx, completed_rx) = tokio::sync::oneshot::channel();
        let mut fetch = std::pin::pin!(cache.get(move || async move {
            let value = rx.await.unwrap();
            completed_tx.send(()).unwrap();
            Ok(value)
        }));
        assert!(futures::poll!(&mut fetch).is_pending());
        let generation = cache.generation();

        tx.send("newer".into()).unwrap();
        if background {
            // Only the spawned task drives the fetch here. On the current-thread
            // runtime it publishes the result before the notified test resumes.
            tokio::task::yield_now().await;
            completed_rx.await.unwrap();
        } else {
            assert_eq!(fetch.await.unwrap(), "newer");
        }
        assert!(!cache.seed_if_generation(generation, "older".into()));
        assert_eq!(cache.try_get().as_deref(), Some("newer"));
    }

    #[tokio::test]
    async fn test_seed_during_inflight_fetch_prevents_stale_overwrite() {
        let cache = new_cache();
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<String, TestError>>();

        let mut in_flight = std::pin::pin!(cache.get(move || async move { rx.await.unwrap() }));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(in_flight.as_mut().poll(&mut cx).is_pending());

        // Yield so the spawned background task begins polling the in-flight fetch.
        tokio::task::yield_now().await;

        // Seed a newer value while the earlier fetch is still in flight.
        cache.seed("seeded".to_string());

        // Complete the stale fetch and let its spawned task run.
        tx.send(Ok("stale".to_string())).unwrap();
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        assert_eq!(cache.try_get().as_deref(), Some("seeded"));
    }

    #[tokio::test]
    async fn test_seed_during_inflight_fetch_error_preserves_seeded_value() {
        let cache = new_cache();
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<String, TestError>>();

        let mut in_flight = std::pin::pin!(cache.get(move || async move { rx.await.unwrap() }));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(in_flight.as_mut().poll(&mut cx).is_pending());

        tokio::task::yield_now().await;

        cache.seed("seeded".to_string());

        tx.send(Err(TestError("stale error".to_string()))).unwrap();
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        assert_eq!(cache.try_get().as_deref(), Some("seeded"));
    }

    #[tokio::test]
    async fn test_peek_transition_prevents_delayed_task_from_clobbering_next_fetch() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));
        clock::pin();

        // Fetch #1 completes inline; its spawned task is queued but has not run yet.
        let v1 = cache.get(ok_fetcher(count.clone(), "v1")).await.unwrap();
        assert_eq!(v1, "v1");

        // Second call consumes fetch #1 via peek() and transitions to Current("v1", t0).
        let v1_cached = cache
            .get(ok_fetcher(count.clone(), "unused"))
            .await
            .unwrap();
        assert_eq!(v1_cached, "v1");

        // Advance past TTL and start fetch #2 before fetch #1's spawned task runs.
        clock::advance_by(Duration::from_secs(31));
        let (tx2, rx2) = tokio::sync::oneshot::channel::<Result<String, TestError>>();
        let mut fetch2 = std::pin::pin!(cache.get(move || async move { rx2.await.unwrap() }));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(fetch2.as_mut().poll(&mut cx).is_pending());

        // Let fetch #1's delayed spawned task run while fetch #2 is in flight.
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        // Fetch #1's delayed task must not overwrite the in-flight fetch #2 with stale "v1".
        assert!(cache.try_get().is_none());

        // Complete fetch #2 and verify callers observe "v2".
        tx2.send(Ok("v2".to_string())).unwrap();
        let v2 = fetch2.await.unwrap();
        assert_eq!(v2, "v2");
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(cache.try_get().as_deref(), Some("v2"));
    }

    #[tokio::test]
    async fn test_peek_transition_prevents_delayed_error_task_from_wiping_next_fetch() {
        let cache = new_cache();
        let count = Arc::new(AtomicUsize::new(0));

        // Fetch #1 fails inline; its spawned task is queued but has not run yet.
        let err = cache.get(err_fetcher(count.clone(), "err1")).await;
        assert!(err.is_err());

        // Next call consumes the failed fetch via peek() and starts fetch #2.
        let (tx2, rx2) = tokio::sync::oneshot::channel::<Result<String, TestError>>();
        let mut fetch2 = std::pin::pin!(cache.get(move || async move { rx2.await.unwrap() }));
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(fetch2.as_mut().poll(&mut cx).is_pending());

        // Let fetch #1's delayed spawned task run while fetch #2 is in flight.
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }

        // A concurrent caller must still coalesce onto fetch #2 rather than starting fetch #3.
        let mut coalesced = std::pin::pin!(cache.get(ok_fetcher(count.clone(), "duplicate")));
        assert!(coalesced.as_mut().poll(&mut cx).is_pending());
        assert_eq!(count.load(Ordering::SeqCst), 1);

        tx2.send(Ok("v2".to_string())).unwrap();
        assert_eq!(fetch2.await.unwrap(), "v2");
        assert_eq!(coalesced.await.unwrap(), "v2");
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
        assert_eq!(cache.try_get().as_deref(), Some("v2"));
    }
}

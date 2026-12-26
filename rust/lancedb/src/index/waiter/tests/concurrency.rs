// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, sleep};

use super::*;

const EXPECTED_CONCURRENCY: usize = 4;
const SERVICE_DELAY: Duration = Duration::from_millis(25);
const WATCHDOG_TIMEOUT: Duration = Duration::from_secs(5);

type GateRelease = (String, oneshot::Sender<()>);

fn index_config(name: &str) -> IndexConfig {
    IndexConfig {
        name: name.to_string(),
        index_type: IndexType::BTree,
        columns: vec!["id".to_string()],
        index_uuid: None,
        type_url: None,
        created_at: None,
        num_indexed_rows: None,
        num_unindexed_rows: None,
        size_bytes: None,
        num_segments: None,
        index_version: None,
        index_domain: None,
        index_details: None,
    }
}

fn stats_with_unindexed(num_unindexed_rows: usize) -> IndexStatistics {
    IndexStatistics {
        num_indexed_rows: 10,
        num_unindexed_rows,
        index_type: IndexType::BTree,
        distance_type: None,
        index_domain: None,
        num_indices: None,
    }
}

#[derive(Default)]
struct ConcurrencyTracker {
    active: AtomicUsize,
    peak: AtomicUsize,
    started: Mutex<Vec<String>>,
    completed: Mutex<Vec<String>>,
    dropped_incomplete: AtomicUsize,
}

impl ConcurrencyTracker {
    fn record_start(self: &Arc<Self>, name: &str) -> InFlightGuard {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        self.started.lock().unwrap().push(name.to_string());
        InFlightGuard {
            tracker: Arc::clone(self),
            name: name.to_string(),
            finished: false,
        }
    }

    fn active(&self) -> usize {
        self.active.load(Ordering::SeqCst)
    }

    fn peak(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    fn dropped_incomplete(&self) -> usize {
        self.dropped_incomplete.load(Ordering::SeqCst)
    }

    fn started(&self) -> Vec<String> {
        self.started.lock().unwrap().clone()
    }

    fn completed(&self) -> Vec<String> {
        self.completed.lock().unwrap().clone()
    }
}

struct InFlightGuard {
    tracker: Arc<ConcurrencyTracker>,
    name: String,
    finished: bool,
}

impl InFlightGuard {
    fn finish(mut self) {
        self.finished = true;
        self.tracker
            .completed
            .lock()
            .unwrap()
            .push(self.name.clone());
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.tracker.active.fetch_sub(1, Ordering::SeqCst);
        if !self.finished {
            self.tracker
                .dropped_incomplete
                .fetch_add(1, Ordering::SeqCst);
        }
    }
}

async fn wait_for_starts<F, T>(
    fut: &mut std::pin::Pin<Box<F>>,
    rx: &mut mpsc::UnboundedReceiver<GateRelease>,
    expected: usize,
) -> Vec<GateRelease>
where
    F: Future<Output = T>,
{
    let mut arrived = Vec::with_capacity(expected);
    while arrived.len() < expected {
        tokio::select! {
            _ = fut.as_mut() => panic!("wait finished after only {} starts", arrived.len()),
            item = rx.recv() => match item {
                Some(entry) => arrived.push(entry),
                None => break,
            },
            () = sleep(WATCHDOG_TIMEOUT) => break,
        }
    }
    arrived
}

#[tokio::test(start_paused = true)]
async fn wait_for_index_bounds_stats_concurrency_and_rolls_window() {
    let names: Vec<String> = (0..8).map(|i| format!("idx_{i}")).collect();
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let indices: Vec<IndexConfig> = names.iter().map(|n| index_config(n)).collect();

    let tracker = Arc::new(ConcurrencyTracker::default());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let stats_tracker = Arc::clone(&tracker);
    let stats_handler: StatsHandler = Arc::new(move |name| {
        let name = name.to_string();
        let tracker = Arc::clone(&stats_tracker);
        let tx = tx.clone();
        Box::pin(async move {
            let guard = tracker.record_start(&name);
            let (release_tx, release_rx) = oneshot::channel();
            tx.send((name, release_tx)).unwrap();
            release_rx.await.unwrap();
            guard.finish();
            Ok(Some(stats_with_unindexed(0)))
        })
    });

    let table = MockWaiterTable::with_handlers(indices, None, Some(stats_handler));
    let mut wait = Box::pin(wait_for_index(&table, &name_refs, Duration::from_secs(60)));

    let mut held = wait_for_starts(&mut wait, &mut rx, EXPECTED_CONCURRENCY).await;
    tokio::task::yield_now().await;
    assert_eq!(held.len(), EXPECTED_CONCURRENCY);
    assert!(rx.try_recv().is_err());
    assert_eq!(tracker.active(), EXPECTED_CONCURRENCY);
    assert_eq!(tracker.peak(), EXPECTED_CONCURRENCY);

    // Release only the first request while three peers stay blocked to prove a rolling limit.
    let (_first_name, first_release) = held.remove(0);
    first_release.send(()).unwrap();
    let next = wait_for_starts(&mut wait, &mut rx, 1).await;
    assert_eq!(next.len(), 1);
    assert_eq!(tracker.active(), EXPECTED_CONCURRENCY);
    assert_eq!(tracker.peak(), EXPECTED_CONCURRENCY);
    held.extend(next);

    while !held.is_empty() {
        let (_name, release) = held.remove(0);
        release.send(()).unwrap();
        if tracker.started().len() < names.len() {
            held.extend(wait_for_starts(&mut wait, &mut rx, 1).await);
        }
    }

    wait.await.unwrap();
    assert_eq!(table.list_call_count(), 1);
    assert_eq!(table.stats_call_count(), names.len());
    assert_eq!(tracker.peak(), EXPECTED_CONCURRENCY);
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.dropped_incomplete(), 0);

    let expected_set: HashSet<String> = names.into_iter().collect();
    assert_eq!(
        tracker.started().into_iter().collect::<HashSet<_>>(),
        expected_set
    );
    assert_eq!(
        tracker.completed().into_iter().collect::<HashSet<_>>(),
        expected_set
    );
}

#[tokio::test(start_paused = true)]
async fn wait_for_index_equal_delay_latency_by_count() {
    for count in [1usize, 8, 32] {
        let names: Vec<String> = (0..count).map(|i| format!("idx_{i}")).collect();
        let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
        let indices: Vec<IndexConfig> = names.iter().map(|n| index_config(n)).collect();

        let tracker = Arc::new(ConcurrencyTracker::default());
        let stats_tracker = Arc::clone(&tracker);
        let stats_handler: StatsHandler = Arc::new(move |name| {
            let name = name.to_string();
            let tracker = Arc::clone(&stats_tracker);
            Box::pin(async move {
                let guard = tracker.record_start(&name);
                sleep(SERVICE_DELAY).await;
                guard.finish();
                Ok(Some(stats_with_unindexed(0)))
            })
        });

        let table = MockWaiterTable::with_handlers(indices, None, Some(stats_handler));
        let started = Instant::now();
        wait_for_index(&table, &name_refs, Duration::from_secs(60))
            .await
            .unwrap();
        let expected_waves = count.div_ceil(EXPECTED_CONCURRENCY) as u32;
        assert_eq!(started.elapsed(), SERVICE_DELAY * expected_waves);
        assert_eq!(tracker.peak(), count.min(EXPECTED_CONCURRENCY));
        assert_eq!(table.list_call_count(), 1);
        assert_eq!(table.stats_call_count(), count);
        assert_eq!(tracker.active(), 0);
        assert_eq!(tracker.dropped_incomplete(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn wait_for_index_round_visibility_repeated_names_and_timeout_order() {
    let round = Arc::new(AtomicUsize::new(0));
    let list_round = Arc::clone(&round);
    let list_handler: ListHandler = Arc::new(move || {
        let n = list_round.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            if n == 0 {
                Ok(vec![
                    index_config("A"),
                    index_config("B"),
                    index_config("D"),
                ])
            } else {
                Ok(vec![
                    index_config("A"),
                    index_config("B"),
                    index_config("C"),
                    index_config("D"),
                ])
            }
        })
    });

    let plan: Arc<Mutex<HashMap<String, VecDeque<Option<usize>>>>> =
        Arc::new(Mutex::new(HashMap::from([
            ("A".to_string(), VecDeque::from([Some(0)])),
            ("B".to_string(), VecDeque::from([Some(5), Some(0)])),
            ("C".to_string(), VecDeque::from([Some(0)])),
            ("D".to_string(), VecDeque::from([None, Some(0)])),
        ])));
    let stats_plan = Arc::clone(&plan);
    let calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let stats_calls = Arc::clone(&calls);
    let stats_handler: StatsHandler = Arc::new(move |name| {
        stats_calls.lock().unwrap().push(name.to_string());
        let entry = stats_plan
            .lock()
            .unwrap()
            .get_mut(name)
            .and_then(VecDeque::pop_front)
            .flatten();
        Box::pin(async move { Ok(entry.map(stats_with_unindexed)) })
    });

    let table = MockWaiterTable::with_handlers(vec![], Some(list_handler), Some(stats_handler));
    let started = Instant::now();
    wait_for_index(&table, &["A", "B", "C", "D"], Duration::from_secs(5))
        .await
        .unwrap();
    assert_eq!(started.elapsed(), Duration::from_millis(DEFAULT_SLEEP_MS));
    assert_eq!(table.list_call_count(), 2);
    // Round 1 sees A, B, D (not C). Round 2 sees B, C, D (A already completed).
    assert_eq!(*calls.lock().unwrap(), vec!["A", "B", "D", "B", "C", "D"]);

    // Repeated names: one ready occurrence removes all equal entries after the round.
    let rep_plan: Arc<Mutex<VecDeque<usize>>> = Arc::new(Mutex::new(VecDeque::from([5, 0])));
    let rep_calls: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let rep_plan_c = Arc::clone(&rep_plan);
    let rep_calls_c = Arc::clone(&rep_calls);
    let rep_stats: StatsHandler = Arc::new(move |name| {
        rep_calls_c.lock().unwrap().push(name.to_string());
        let unindexed = if name == "A" {
            rep_plan_c.lock().unwrap().pop_front().unwrap_or(0)
        } else {
            5
        };
        Box::pin(async move { Ok(Some(stats_with_unindexed(unindexed))) })
    });
    let rep_table = MockWaiterTable::with_handlers(
        vec![index_config("A"), index_config("B")],
        None,
        Some(rep_stats),
    );
    let err = wait_for_index(&rep_table, &["A", "A", "B"], Duration::from_millis(1200))
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Timeout error: timed out waiting for indices: [\"B\"] after 1.2s"
    );
    assert_eq!(*rep_calls.lock().unwrap(), vec!["A", "A", "B", "B", "B"]);

    // Repeated unresolved names keep their original order in the timeout message.
    let order_table = MockWaiterTable::with_handlers(
        vec![index_config("X"), index_config("Y")],
        None,
        Some(Arc::new(|_| {
            Box::pin(async { Ok(Some(stats_with_unindexed(3))) })
        })),
    );
    let err = wait_for_index(&order_table, &["X", "X", "Y"], Duration::ZERO)
        .await
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "Timeout error: timed out waiting for indices: [\"X\", \"X\", \"Y\"] after 0ns"
    );
}

#[tokio::test(start_paused = true)]
async fn wait_for_index_preserves_caller_order_errors_and_cancels_peers() {
    let tracker = Arc::new(ConcurrencyTracker::default());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let stats_tracker = Arc::clone(&tracker);
    let stats_handler: StatsHandler = Arc::new(move |name| {
        let name = name.to_string();
        let tracker = Arc::clone(&stats_tracker);
        let tx = tx.clone();
        Box::pin(async move {
            let guard = tracker.record_start(&name);
            if name == "B" {
                guard.finish();
                return Err(Error::InvalidInput {
                    message: "error from B".to_string(),
                });
            }
            let (release_tx, release_rx) = oneshot::channel();
            tx.send((name.clone(), release_tx)).unwrap();
            release_rx.await.unwrap();
            guard.finish();
            Err(Error::InvalidInput {
                message: format!("error from {name}"),
            })
        })
    });

    let table = MockWaiterTable::with_handlers(
        vec![index_config("A"), index_config("B"), index_config("C")],
        None,
        Some(stats_handler),
    );
    let mut wait = Box::pin(wait_for_index(
        &table,
        &["A", "B", "C"],
        Duration::from_secs(10),
    ));
    let mut held = wait_for_starts(&mut wait, &mut rx, 2).await;
    assert_eq!(held.len(), 2);
    // B already failed, so releasing A must return A's error and drop C.
    let (first_name, first_release) = held.remove(0);
    assert_eq!(first_name, "A");
    first_release.send(()).unwrap();
    let err = wait.await.unwrap_err();
    assert!(matches!(err, Error::InvalidInput { message } if message == "error from A"));
    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.dropped_incomplete(), 1);

    // List failure stops before any readiness call.
    let list_fail_table = MockWaiterTable::with_handlers(
        vec![index_config("A")],
        Some(Arc::new(|| {
            Box::pin(async {
                Err(Error::InvalidInput {
                    message: "list failed".to_string(),
                })
            })
        })),
        Some(Arc::new(|_| {
            panic!("stats must not run when list_indices fails")
        })),
    );
    let err = wait_for_index(&list_fail_table, &["A"], Duration::from_secs(1))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { message } if message == "list failed"));
    assert_eq!(list_fail_table.stats_call_count(), 0);

    // Soft timeout: a ready round finishing after the budget still succeeds.
    let soft_ready = MockWaiterTable::with_handlers(
        vec![index_config("A")],
        None,
        Some(Arc::new(|_| {
            Box::pin(async {
                sleep(SERVICE_DELAY).await;
                Ok(Some(stats_with_unindexed(0)))
            })
        })),
    );
    let started = Instant::now();
    wait_for_index(&soft_ready, &["A"], Duration::from_millis(10))
        .await
        .unwrap();
    assert_eq!(started.elapsed(), SERVICE_DELAY);
    assert_eq!(soft_ready.stats_call_count(), 1);

    // Soft timeout: an unready round skips extra sleep and runs diagnostics once.
    let soft_timeout = MockWaiterTable::with_handlers(
        vec![index_config("A")],
        None,
        Some(Arc::new(|_| {
            Box::pin(async {
                sleep(SERVICE_DELAY).await;
                Ok(Some(stats_with_unindexed(5)))
            })
        })),
    );
    let started = Instant::now();
    let err = wait_for_index(&soft_timeout, &["A"], Duration::from_millis(10))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Timeout { .. }));
    assert_eq!(started.elapsed(), SERVICE_DELAY * 2);
    assert_eq!(soft_timeout.stats_call_count(), 2);
}

#[tokio::test(start_paused = true)]
async fn wait_for_index_zero_timeout_diagnostics_bounded_and_ordered_error() {
    let names: Vec<String> = (0..8).map(|i| format!("idx_{i}")).collect();
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let tracker = Arc::new(ConcurrencyTracker::default());
    let stats_tracker = Arc::clone(&tracker);
    let table = MockWaiterTable::with_handlers(
        vec![],
        None,
        Some(Arc::new(move |name| {
            let name = name.to_string();
            let tracker = Arc::clone(&stats_tracker);
            Box::pin(async move {
                let guard = tracker.record_start(&name);
                sleep(SERVICE_DELAY).await;
                guard.finish();
                Ok(Some(stats_with_unindexed(4)))
            })
        })),
    );
    let started = Instant::now();
    let err = wait_for_index(&table, &name_refs, Duration::ZERO)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Timeout { .. }));
    assert_eq!(started.elapsed(), SERVICE_DELAY * 2);
    assert_eq!(tracker.peak(), EXPECTED_CONCURRENCY);
    assert_eq!(table.list_call_count(), 0);
    assert_eq!(table.stats_call_count(), 8);

    // Caller-order error supersedes Timeout during diagnostics too.
    let diag_tracker = Arc::new(ConcurrencyTracker::default());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let diag_tracker_c = Arc::clone(&diag_tracker);
    let diag_table = MockWaiterTable::with_handlers(
        vec![],
        None,
        Some(Arc::new(move |name| {
            let name = name.to_string();
            let tracker = Arc::clone(&diag_tracker_c);
            let tx = tx.clone();
            Box::pin(async move {
                let guard = tracker.record_start(&name);
                if name == "B" {
                    guard.finish();
                    return Err(Error::InvalidInput {
                        message: "diag error B".to_string(),
                    });
                }
                let (release_tx, release_rx) = oneshot::channel();
                tx.send((name.clone(), release_tx)).unwrap();
                release_rx.await.unwrap();
                guard.finish();
                Err(Error::InvalidInput {
                    message: format!("diag error {name}"),
                })
            })
        })),
    );
    let mut wait = Box::pin(wait_for_index(
        &diag_table,
        &["A", "B", "C"],
        Duration::ZERO,
    ));
    let mut held = wait_for_starts(&mut wait, &mut rx, 2).await;
    assert_eq!(held.len(), 2);
    let (first_name, first_release) = held.remove(0);
    assert_eq!(first_name, "A");
    first_release.send(()).unwrap();
    let err = wait.await.unwrap_err();
    assert!(matches!(err, Error::InvalidInput { message } if message == "diag error A"));
    assert_eq!(diag_tracker.active(), 0);
    assert_eq!(diag_tracker.dropped_incomplete(), 1);
}

#[tokio::test(start_paused = true)]
async fn wait_for_index_drop_cancels_inflight_and_stops_next_round() {
    let names: Vec<String> = (0..8).map(|i| format!("idx_{i}")).collect();
    let name_refs: Vec<&str> = names.iter().map(String::as_str).collect();
    let indices: Vec<IndexConfig> = names.iter().map(|n| index_config(n)).collect();

    let tracker = Arc::new(ConcurrencyTracker::default());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let stats_tracker = Arc::clone(&tracker);
    let table = MockWaiterTable::with_handlers(
        indices,
        None,
        Some(Arc::new(move |name| {
            let name = name.to_string();
            let tracker = Arc::clone(&stats_tracker);
            let tx = tx.clone();
            Box::pin(async move {
                let guard = tracker.record_start(&name);
                let (release_tx, release_rx) = oneshot::channel();
                tx.send((name, release_tx)).unwrap();
                release_rx.await.unwrap();
                guard.finish();
                Ok(Some(stats_with_unindexed(5)))
            })
        })),
    );

    {
        let mut wait = Box::pin(wait_for_index(&table, &name_refs, Duration::from_secs(60)));
        let held = wait_for_starts(&mut wait, &mut rx, EXPECTED_CONCURRENCY).await;
        assert_eq!(held.len(), EXPECTED_CONCURRENCY);
        // Drop the polling future while senders stay live so cancellation comes from drop.
        drop(wait);
        drop(held);
    }

    assert_eq!(tracker.active(), 0);
    assert_eq!(tracker.dropped_incomplete(), EXPECTED_CONCURRENCY);
    assert_eq!(table.stats_call_count(), EXPECTED_CONCURRENCY);

    sleep(Duration::from_secs(5)).await;
    assert_eq!(table.list_call_count(), 1);
    assert_eq!(table.stats_call_count(), EXPECTED_CONCURRENCY);
}

#[cfg(feature = "remote")]
#[tokio::test(start_paused = true)]
async fn wait_for_any_index_stops_at_first_ready_candidate() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let stats_calls = Arc::clone(&calls);
    let table = MockWaiterTable::with_handlers(
        vec![index_config("first"), index_config("second")],
        None,
        Some(Arc::new(move |name| {
            stats_calls.lock().unwrap().push(name.to_string());
            let name = name.to_string();
            Box::pin(async move {
                if name == "first" {
                    Ok(Some(stats_with_unindexed(0)))
                } else {
                    Err(Error::InvalidInput {
                        message: "second must not be queried".to_string(),
                    })
                }
            })
        })),
    );
    // Without time to wait, only the last check runs, and it stops there too.
    for timeout in [Duration::from_secs(1), Duration::ZERO] {
        calls.lock().unwrap().clear();
        wait_for_any_index(&table, &["first", "second"], timeout)
            .await
            .unwrap();
        assert_eq!(*calls.lock().unwrap(), vec!["first"]);
    }

    // Timeout diagnostics for any-name waits stay serial.
    let diag_tracker = Arc::new(ConcurrencyTracker::default());
    let diag_tracker_c = Arc::clone(&diag_tracker);
    let diag_table = MockWaiterTable::with_handlers(
        vec![],
        None,
        Some(Arc::new(move |name| {
            let name = name.to_string();
            let tracker = Arc::clone(&diag_tracker_c);
            Box::pin(async move {
                let guard = tracker.record_start(&name);
                sleep(SERVICE_DELAY).await;
                guard.finish();
                Ok(Some(stats_with_unindexed(3)))
            })
        })),
    );
    let started = Instant::now();
    let err = wait_for_any_index(&diag_table, &["first", "second"], Duration::ZERO)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Timeout { .. }));
    assert_eq!(started.elapsed(), SERVICE_DELAY * 2);
    assert_eq!(diag_tracker.peak(), 1);
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

//! Progress monitoring for write operations.
//!
//! You can add a callback to process progress in [`crate::table::AddDataBuilder::progress`].
//! [`WriteProgress`] is the struct passed to the callback.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Progress snapshot for a write operation.
#[derive(Debug, Clone)]
pub struct WriteProgress {
    // These are private and only accessible via getters, to make it easy to add
    // new fields without breaking existing callbacks.
    elapsed: Duration,
    output_rows: usize,
    output_bytes: usize,
    total_rows: Option<usize>,
    active_tasks: usize,
    total_tasks: usize,
    done: bool,
}

impl WriteProgress {
    /// Wall-clock time since monitoring started.
    pub fn elapsed(&self) -> Duration {
        self.elapsed
    }

    /// Number of rows processed by the writer.
    ///
    /// Remote multipart writes count rows in acknowledged IPC parts, starting
    /// at zero and counting retransmissions once. Other writers report rows
    /// processed by the input scan. Neither indicates a successful commit.
    pub fn output_rows(&self) -> usize {
        self.output_rows
    }

    /// Number of bytes processed by the writer.
    ///
    /// Remote multipart writes report acknowledged IPC part bytes, starting at
    /// zero. Retransmitted parts are counted once. Other writers report their
    /// encoded bytes when available, otherwise the Arrow bytes that the scanned
    /// rows cover.
    /// This does not indicate that the write has been committed.
    pub fn output_bytes(&self) -> usize {
        self.output_bytes
    }

    /// Total rows expected.
    ///
    /// Populated when the input source reports a row count (e.g. a
    /// [`arrow_array::RecordBatch`]).  Always `Some` when [`WriteProgress::done`]
    /// is `true` — falling back to the actual number of rows written.
    pub fn total_rows(&self) -> Option<usize> {
        self.total_rows
    }

    /// Number of parallel write tasks currently in flight.
    pub fn active_tasks(&self) -> usize {
        self.active_tasks
    }

    /// Total number of parallel write tasks (i.e. the write parallelism).
    pub fn total_tasks(&self) -> usize {
        self.total_tasks
    }

    /// Whether the write operation has completed.
    ///
    /// The final callback always has `done = true`.  Callers can use this to
    /// finalize progress bars or perform cleanup.
    pub fn done(&self) -> bool {
        self.done
    }
}

/// Callback type for progress updates.
///
/// Callbacks are serialized by the tracker and are never invoked reentrantly,
/// so `FnMut` is safe to use here.
pub type ProgressCallback = Arc<Mutex<dyn FnMut(&WriteProgress) + Send>>;

/// Tracks progress of a write operation and invokes a [`ProgressCallback`].
///
/// Call [`WriteProgressTracker::record_batch`] for each batch written.
/// Call [`WriteProgressTracker::finish`] once after all data is written.
///
/// The callback is never invoked reentrantly: all state updates and callback
/// invocations are serialized behind a single lock.
impl std::fmt::Debug for WriteProgressTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteProgressTracker")
            .field("total_rows", &self.total_rows)
            .finish()
    }
}

pub(crate) struct WriteProgressTracker {
    rows_and_bytes: std::sync::Mutex<(usize, usize)>,
    /// Wire bytes tracked separately by the insert layer. When set (> 0),
    /// this takes precedence over the in-memory bytes from `rows_and_bytes`.
    wire_bytes: AtomicUsize,
    /// Multipart progress excludes input scanning and counts only acknowledged parts.
    acknowledged_parts: AtomicBool,
    active_tasks: Arc<AtomicUsize>,
    /// Set once the write is over (success, error, or cancellation). The final
    /// `done=true` callback is deferred until every tracked task has exited.
    finish_requested: AtomicBool,
    /// Guards against emitting the final callback twice.
    finished: AtomicBool,
    total_tasks: AtomicUsize,
    start: Instant,
    /// Known total rows from the input source, if available.
    total_rows: Option<usize>,
    callback: ProgressCallback,
}

impl WriteProgressTracker {
    pub fn new(callback: ProgressCallback, total_rows: Option<usize>) -> Self {
        Self {
            rows_and_bytes: std::sync::Mutex::new((0, 0)),
            wire_bytes: AtomicUsize::new(0),
            acknowledged_parts: AtomicBool::new(false),
            active_tasks: Arc::new(AtomicUsize::new(0)),
            finish_requested: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            total_tasks: AtomicUsize::new(1),
            start: Instant::now(),
            total_rows,
            callback,
        }
    }

    /// Select acknowledged rows and wire bytes before polling the input plan.
    pub fn use_acknowledged_parts(&self) {
        self.acknowledged_parts.store(true, Ordering::Relaxed);
    }

    /// Set the total number of parallel write tasks (the write parallelism).
    pub fn set_total_tasks(&self, n: usize) {
        self.total_tasks.store(n, Ordering::Relaxed);
    }

    /// Increment the active task count. Returns a guard that decrements on drop.
    ///
    /// When the last guard drops after [`Self::finish`] was requested, the final
    /// `done=true` callback is emitted. This keeps `done` from being reported
    /// while detached writers are still running.
    pub fn track_task(self: &Arc<Self>) -> ActiveTaskGuard {
        self.active_tasks.fetch_add(1, Ordering::SeqCst);
        ActiveTaskGuard(self.clone())
    }

    /// Record a batch of rows passing through the scan node.
    pub fn record_batch(&self, rows: usize, bytes: usize) {
        // Lock order: callback first, then rows_and_bytes. This is the only
        // order used anywhere, so deadlocks cannot occur.
        let mut cb = self.callback.lock().unwrap_or_else(|e| e.into_inner());
        // The terminal callback has already fired: writers that finish later
        // (e.g. Lance's write-progress callback) must not emit progress after
        // `done=true`.
        if self.finished.load(Ordering::SeqCst) {
            return;
        }
        let mut guard = self
            .rows_and_bytes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !self.acknowledged_parts.load(Ordering::Relaxed) {
            guard.0 += rows;
            guard.1 += bytes;
        }
        let progress = self.snapshot(guard.0, guard.1, false);
        drop(guard);
        cb(&progress);
    }

    /// Record one successfully staged part, after any retries have finished.
    pub fn record_acknowledged_part(&self, rows: usize, bytes: usize) {
        let mut cb = self.callback.lock().unwrap_or_else(|e| e.into_inner());
        // The terminal callback has already fired: writers that finish later
        // (e.g. Lance's write-progress callback) must not emit progress after
        // `done=true`.
        if self.finished.load(Ordering::SeqCst) {
            return;
        }
        let mut guard = self
            .rows_and_bytes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.0 += rows;
        self.wire_bytes.fetch_add(bytes, Ordering::Relaxed);
        let progress = self.snapshot(guard.0, guard.1, false);
        drop(guard);
        cb(&progress);
    }

    /// Record wire bytes from the insert layer.
    ///
    /// These bytes may be IPC-encoded bytes for remote writes or bytes handed
    /// to Lance's local writer. When wire bytes are recorded, they take
    /// precedence over the in-memory Arrow bytes tracked by [`record_batch`].
    pub fn record_bytes(&self, bytes: usize) {
        self.wire_bytes.fetch_add(bytes, Ordering::Relaxed);
        let mut cb = self.callback.lock().unwrap_or_else(|e| e.into_inner());
        // The terminal callback has already fired: writers that finish later
        // (e.g. Lance's write-progress callback) must not emit progress after
        // `done=true`.
        if self.finished.load(Ordering::SeqCst) {
            return;
        }
        let guard = self
            .rows_and_bytes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let progress = self.snapshot(guard.0, guard.1, false);
        drop(guard);
        cb(&progress);
    }

    /// Emit the final progress callback indicating the write is complete.
    ///
    /// `total_rows` is always `Some` on the final callback: it uses the known
    /// total if available, or falls back to the number of rows actually written.
    pub fn finish(&self) {
        self.finish_requested.store(true, Ordering::SeqCst);
        self.emit_final_if_drained();
    }

    /// Emit the terminal callback only once every tracked task has exited.
    fn emit_final_if_drained(&self) {
        if !self.finish_requested.load(Ordering::SeqCst) {
            return;
        }
        if self.active_tasks.load(Ordering::SeqCst) != 0 {
            return;
        }
        if self.finished.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut cb = self.callback.lock().unwrap_or_else(|e| e.into_inner());
        let guard = self
            .rows_and_bytes
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut snap = self.snapshot(guard.0, guard.1, true);
        snap.total_rows = Some(self.total_rows.unwrap_or(guard.0));
        drop(guard);
        cb(&snap);
    }

    fn snapshot(&self, rows: usize, in_memory_bytes: usize, done: bool) -> WriteProgress {
        let wire = self.wire_bytes.load(Ordering::Relaxed);
        // Prefer wire bytes (actual I/O size) when the insert layer is
        // tracking them; fall back to in-memory Arrow size otherwise.
        let output_bytes = if self.acknowledged_parts.load(Ordering::Relaxed) || wire > 0 {
            wire
        } else {
            in_memory_bytes
        };
        WriteProgress {
            elapsed: self.start.elapsed(),
            output_rows: rows,
            output_bytes,
            total_rows: self.total_rows,
            active_tasks: self.active_tasks.load(Ordering::Relaxed),
            total_tasks: self.total_tasks.load(Ordering::Relaxed),
            done,
        }
    }
}

/// RAII guard that decrements the active task count when dropped.
pub(crate) struct ActiveTaskGuard(Arc<WriteProgressTracker>);

impl Drop for ActiveTaskGuard {
    fn drop(&mut self) {
        let previous = self.0.active_tasks.fetch_sub(1, Ordering::SeqCst);
        if previous == 1 {
            self.0.emit_final_if_drained();
        }
    }
}

/// RAII guard that calls [`WriteProgressTracker::finish`] on drop.
///
/// This requests the final callback; it is only emitted once every tracked
/// writer has left its guard, so a cancelled write cannot report `done=true`
/// while background tasks are still running.
pub(crate) struct FinishOnDrop(pub Option<Arc<WriteProgressTracker>>);

impl Drop for FinishOnDrop {
    fn drop(&mut self) {
        if let Some(t) = self.0.take() {
            t.finish();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use arrow_array::{RecordBatch, record_batch};

    use crate::connect;
    use crate::data::scannable::sample_batch_bytes;
    use crate::test_utils::wide_ipc_batches;

    #[tokio::test]
    async fn test_progress_monitor_fires_callback() {
        let db = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let table = db
            .create_table("progress_test", batch)
            .execute()
            .await
            .unwrap();

        let callback_count = Arc::new(AtomicUsize::new(0));
        let last_rows = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let last_total_tasks = Arc::new(AtomicUsize::new(0));
        let cb_count = callback_count.clone();
        let cb_rows = last_rows.clone();
        let cb_active = max_active.clone();
        let cb_total_tasks = last_total_tasks.clone();

        let new_data = record_batch!(("id", Int32, [4, 5, 6])).unwrap();
        table
            .add(new_data)
            .progress(move |p| {
                cb_count.fetch_add(1, Ordering::SeqCst);
                cb_rows.store(p.output_rows(), Ordering::SeqCst);
                cb_active.fetch_max(p.active_tasks(), Ordering::SeqCst);
                cb_total_tasks.store(p.total_tasks(), Ordering::SeqCst);
            })
            .execute()
            .await
            .unwrap();

        assert_eq!(table.count_rows(None).await.unwrap(), 6);
        assert!(callback_count.load(Ordering::SeqCst) >= 1);
        // Progress tracks the newly inserted rows, not the total table size.
        assert_eq!(last_rows.load(Ordering::SeqCst), 3);
        // At least one callback should have seen an active task.
        assert!(max_active.load(Ordering::SeqCst) >= 1);
        // total_tasks should reflect the write parallelism.
        assert!(last_total_tasks.load(Ordering::SeqCst) >= 1);
    }

    #[tokio::test]
    async fn test_progress_done_fires_at_end() {
        let db = connect("memory://").execute().await.unwrap();
        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let table = db
            .create_table("progress_done", batch)
            .execute()
            .await
            .unwrap();

        let seen_done = Arc::new(std::sync::Mutex::new(Vec::<bool>::new()));
        let seen = seen_done.clone();

        let new_data = record_batch!(("id", Int32, [4, 5, 6])).unwrap();
        table
            .add(new_data)
            .progress(move |p| {
                seen.lock().unwrap().push(p.done());
            })
            .execute()
            .await
            .unwrap();

        let done_flags = seen_done.lock().unwrap();
        assert!(!done_flags.is_empty(), "at least one callback must fire");
        // Only the last callback should have done=true.
        let last = *done_flags.last().unwrap();
        assert!(last, "last callback must have done=true");
        // All earlier callbacks should have done=false.
        for &d in done_flags.iter().rev().skip(1) {
            assert!(!d, "non-final callbacks must have done=false");
        }
    }

    #[tokio::test]
    async fn test_progress_total_rows_known() {
        let db = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let table = db
            .create_table("total_known", batch)
            .execute()
            .await
            .unwrap();

        let seen_total = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = seen_total.clone();

        // RecordBatch implements Scannable with num_rows() -> Some(3)
        let new_data = record_batch!(("id", Int32, [4, 5, 6])).unwrap();
        table
            .add(new_data)
            .progress(move |p| {
                seen.lock().unwrap().push(p.total_rows());
            })
            .execute()
            .await
            .unwrap();

        let totals = seen_total.lock().unwrap();
        // All callbacks (including done) should have total_rows = Some(3)
        assert!(
            totals.contains(&Some(3)),
            "expected total_rows=Some(3) in at least one callback, got: {:?}",
            *totals
        );
    }

    #[tokio::test]
    async fn test_progress_total_rows_unknown() {
        use arrow_array::RecordBatchIterator;

        let db = connect("memory://").execute().await.unwrap();

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let table = db
            .create_table("total_unknown", batch)
            .execute()
            .await
            .unwrap();

        let seen_total = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = seen_total.clone();

        // RecordBatchReader does not provide num_rows, so total_rows should be
        // None in intermediate callbacks but always Some on the done callback.
        let schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]);
        let new_data: Box<dyn arrow_array::RecordBatchReader + Send> =
            Box::new(RecordBatchIterator::new(
                vec![Ok(record_batch!(("id", Int32, [4, 5, 6])).unwrap())],
                Arc::new(schema),
            ));
        table
            .add(new_data)
            .progress(move |p| {
                seen.lock().unwrap().push((p.total_rows(), p.done()));
            })
            .execute()
            .await
            .unwrap();

        let entries = seen_total.lock().unwrap();
        assert!(!entries.is_empty(), "at least one callback must fire");
        for (total, done) in entries.iter() {
            if *done {
                assert!(
                    total.is_some(),
                    "done callback must have total_rows set, got: {:?}",
                    total
                );
            } else {
                assert_eq!(
                    *total, None,
                    "intermediate callback must have total_rows=None, got: {:?}",
                    total
                );
            }
        }
    }

    #[tokio::test]
    async fn test_progress_uses_lance_write_bytes_for_local_tables() {
        let dir = tempfile::tempdir().unwrap();
        let db = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();

        let batch = record_batch!(("id", Int32, [1, 2, 3])).unwrap();
        let table = db
            .create_table("local_write_bytes", batch)
            .execute()
            .await
            .unwrap();

        let new_data = record_batch!(("id", Int32, [4, 5, 6])).unwrap();
        let in_memory_bytes = sample_batch_bytes(&new_data);
        let final_bytes = Arc::new(AtomicUsize::new(0));
        let seen_non_memory_bytes = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let final_bytes_cb = final_bytes.clone();
        let seen_non_memory_bytes_cb = seen_non_memory_bytes.clone();

        table
            .add(new_data)
            .write_parallelism(1)
            .progress(move |p| {
                if p.output_bytes() > 0 && p.output_bytes() != in_memory_bytes {
                    seen_non_memory_bytes_cb.store(true, Ordering::SeqCst);
                }
                if p.done() {
                    final_bytes_cb.store(p.output_bytes(), Ordering::SeqCst);
                }
            })
            .execute()
            .await
            .unwrap();

        assert!(
            seen_non_memory_bytes.load(Ordering::SeqCst),
            "progress should report Lance writer bytes, not only Arrow memory bytes"
        );
        assert_ne!(
            final_bytes.load(Ordering::SeqCst),
            in_memory_bytes,
            "final progress bytes should come from Lance write stats"
        );
    }

    /// 1.5 MiB in 128 slices, which all keep the whole allocation.
    fn slices_of_one_batch() -> Vec<RecordBatch> {
        let ids = arrow_array::Int64Array::from(vec![7; 196_608]);
        let batch = RecordBatch::try_from_iter([("id", Arc::new(ids) as _)]).unwrap();
        (0..128).map(|i| batch.slice(i * 1536, 1536)).collect()
    }

    /// Both inputs hold less than 2 MiB, but their batches share allocations.
    #[rstest::rstest]
    #[case::slices_of_one_batch(slices_of_one_batch())]
    #[case::shared_ipc_buffer(wide_ipc_batches())]
    #[tokio::test]
    async fn test_progress_counts_only_the_bytes_rows_cover(#[case] batches: Vec<RecordBatch>) {
        let table = connect("memory://")
            .execute()
            .await
            .unwrap()
            .create_empty_table("shared_buffers", batches[0].schema())
            .execute()
            .await
            .unwrap();

        let peak_bytes = Arc::new(AtomicUsize::new(0));
        let peak_bytes_cb = peak_bytes.clone();
        table
            .add(batches)
            .progress(move |p| {
                peak_bytes_cb.fetch_max(p.output_bytes(), Ordering::SeqCst);
            })
            .execute()
            .await
            .unwrap();

        let peak_bytes = peak_bytes.load(Ordering::SeqCst);
        assert!(
            (1..4 << 20).contains(&peak_bytes),
            "progress reported {peak_bytes} bytes for less than 2 MiB of data"
        );
    }

    #[test]
    fn test_record_batch_recovers_from_poisoned_callback_lock() {
        use super::{ProgressCallback, WriteProgressTracker};
        use std::sync::Mutex;

        let callback: ProgressCallback = Arc::new(Mutex::new(|_: &super::WriteProgress| {}));

        // Poison the callback mutex
        let cb_clone = callback.clone();
        let handle = std::thread::spawn(move || {
            let _guard = cb_clone.lock().unwrap();
            panic!("intentional panic to poison callback mutex");
        });
        let _ = handle.join();
        assert!(
            callback.lock().is_err(),
            "callback mutex should be poisoned"
        );

        let tracker = WriteProgressTracker::new(callback, Some(100));

        // record_batch should not panic
        tracker.record_batch(10, 1024);
    }

    #[test]
    fn test_finish_recovers_from_poisoned_callback_lock() {
        use super::{ProgressCallback, WriteProgressTracker};
        use std::sync::Mutex;

        let callback: ProgressCallback = Arc::new(Mutex::new(|_: &super::WriteProgress| {}));

        // Poison the callback mutex
        let cb_clone = callback.clone();
        let handle = std::thread::spawn(move || {
            let _guard = cb_clone.lock().unwrap();
            panic!("intentional panic to poison callback mutex");
        });
        let _ = handle.join();

        let tracker = WriteProgressTracker::new(callback, Some(100));

        // finish should not panic
        tracker.finish();
    }
}

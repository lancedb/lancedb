// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Poll, ready},
    time::Duration,
};

use futures::{StreamExt, stream};
use tokio::time::Instant;

use crate::{
    Result,
    arrow::{SendableRecordBatchStream, SimpleRecordBatchStream},
};

#[derive(Default)]
struct StageDurations {
    output: Arc<AtomicU64>,
    input: Arc<AtomicU64>,
}

/// Measures time spent producing output from one stage of the pull pipeline.
/// Each transform pulls its input serially; we deduct the time spent waiting for
/// those pulls so upstream work is attributed to the stage that produced it.
#[derive(Default)]
pub(super) struct StageTimer(Option<StageDurations>);

impl StageTimer {
    pub(super) fn new(enabled: bool) -> Self {
        Self(enabled.then(StageDurations::default))
    }

    pub(super) async fn measure<F: Future>(&self, future: F) -> F::Output {
        let Some(durations) = &self.0 else {
            return future.await;
        };
        let started = Instant::now();
        let result = future.await;
        durations
            .output
            .fetch_add(started.elapsed().as_nanos() as u64, Ordering::Relaxed);
        result
    }

    pub(super) fn measure_stream(
        &self,
        stream: SendableRecordBatchStream,
    ) -> SendableRecordBatchStream {
        match &self.0 {
            Some(durations) => Self::timed_stream(stream, durations.output.clone()),
            None => stream,
        }
    }

    pub(super) async fn transform<F>(
        &self,
        input: SendableRecordBatchStream,
        transform: impl FnOnce(SendableRecordBatchStream) -> F,
    ) -> Result<SendableRecordBatchStream>
    where
        F: Future<Output = Result<SendableRecordBatchStream>>,
    {
        let input = match &self.0 {
            Some(durations) => Self::timed_stream(input, durations.input.clone()),
            None => input,
        };
        let output = self.measure(transform(input)).await?;
        Ok(self.measure_stream(output))
    }

    pub(super) fn elapsed(&self) -> Duration {
        self.0.as_ref().map_or(Duration::ZERO, |durations| {
            let output = durations.output.load(Ordering::Relaxed);
            let input = durations.input.load(Ordering::Relaxed);
            Duration::from_nanos(output.saturating_sub(input))
        })
    }

    fn timed_stream(
        mut source: SendableRecordBatchStream,
        elapsed: Arc<AtomicU64>,
    ) -> SendableRecordBatchStream {
        let schema = source.schema();
        let mut started = None;
        let stream = stream::poll_fn(move |cx| {
            // Include Pending time for an in-flight pull (e.g. storage I/O).
            // Restart on the next pull so time between batches is excluded.
            let batch_started = started.get_or_insert_with(Instant::now);
            let batch = ready!(source.poll_next_unpin(cx));
            elapsed.fetch_add(batch_started.elapsed().as_nanos() as u64, Ordering::Relaxed);
            started = None;
            Poll::Ready(batch)
        });
        Box::pin(SimpleRecordBatchStream::new(stream, schema))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::RecordBatch;
    use arrow_schema::Schema;
    use futures::TryStreamExt;
    use tokio::time::sleep;

    fn delay_batches(
        batches: SendableRecordBatchStream,
        delay: Duration,
    ) -> SendableRecordBatchStream {
        let schema = batches.schema();
        let stream = batches.then(move |batch| async move {
            sleep(delay).await;
            batch
        });
        Box::pin(SimpleRecordBatchStream::new(stream, schema))
    }

    #[tokio::test(start_paused = true)]
    async fn attributes_lazy_delays_to_the_stage_that_produces_them() {
        let read = StageTimer::new(true);
        let shuffle = StageTimer::new(true);
        let split = StageTimer::new(true);
        let schema = Arc::new(Schema::empty());
        let batch = RecordBatch::new_empty(schema.clone());
        let source = Box::pin(SimpleRecordBatchStream::new(
            stream::iter([Ok(batch)]),
            schema,
        ));
        let count_time = Duration::from_secs(3);
        let read_time = Duration::from_secs(5);
        let shuffle_start_time = Duration::from_secs(7);
        let shuffle_batch_time = Duration::from_secs(11);
        let split_time = Duration::from_secs(17);

        read.measure(sleep(count_time)).await;
        let rows = read.measure_stream(delay_batches(source, read_time));
        let shuffled = shuffle
            .transform(rows, |rows| async {
                sleep(shuffle_start_time).await;
                Ok(delay_batches(rows, shuffle_batch_time))
            })
            .await
            .unwrap();
        let mut output = split
            .transform(shuffled, |rows| async {
                Ok(delay_batches(rows, split_time))
            })
            .await
            .unwrap();

        sleep(Duration::from_secs(23)).await;
        assert!(output.try_next().await.unwrap().is_some());
        sleep(Duration::from_secs(29)).await;
        assert!(output.try_next().await.unwrap().is_none());
        assert_eq!(read.elapsed(), count_time + read_time);
        assert_eq!(shuffle.elapsed(), shuffle_start_time + shuffle_batch_time);
        assert_eq!(split.elapsed(), split_time);
    }
}

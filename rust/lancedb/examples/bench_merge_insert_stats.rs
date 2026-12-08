// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

// Benchmark comparing statistics-aware `merge_insert` execution against
// statistics-absent one-shot stream execution for small-source upserts into
// a large target table.
//
// Run with:
//   cargo run --profile release-no-lto -p lancedb --example bench_merge_insert_stats
//
// Environment overrides:
//   BENCH_TARGET_ROWS (default 200000)
//   BENCH_SOURCE_ROWS (default 10)
//   BENCH_WARMUPS     (default 1)
//   BENCH_TRIALS      (default 5)

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lancedb::connect;
use tempfile::tempdir;

fn env_usize(key: &str, default: usize) -> usize {
    std::env::var(key)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn current_rss_kib() -> Option<u64> {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    String::from_utf8_lossy(&out.stdout).trim().parse().ok()
}

fn median_ms(samples: &mut [Duration]) -> f64 {
    samples.sort();
    let mid = samples.len() / 2;
    if samples.len().is_multiple_of(2) {
        (samples[mid - 1].as_secs_f64() + samples[mid].as_secs_f64()) * 500.0
    } else {
        samples[mid].as_secs_f64() * 1000.0
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let target_rows = env_usize("BENCH_TARGET_ROWS", 200_000);
    let source_rows = env_usize("BENCH_SOURCE_ROWS", 10);
    let warmups = env_usize("BENCH_WARMUPS", 1);
    let trials = env_usize("BENCH_TRIALS", 5);

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("val", DataType::Int32, false),
        Field::new("payload", DataType::Utf8, false),
    ]));

    let payload_str = "x".repeat(64);
    let target_batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..target_rows as i32)),
            Arc::new(Int32Array::from_iter_values(0..target_rows as i32)),
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                payload_str.as_str(),
                target_rows,
            ))),
        ],
    )?;

    let source_batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..source_rows as i32)),
            Arc::new(Int32Array::from_iter_values(
                (0..source_rows as i32).map(|i| i + 1_000_000),
            )),
            Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
                "updated_payload_0123456789abcdef0123456789abcdef0123456789abcdef",
                source_rows,
            ))),
        ],
    )?;

    println!(
        "bench_merge_insert_stats: target_rows={target_rows} source_rows={source_rows} warmups={warmups} trials={trials}"
    );

    let dir = tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let conn = connect(uri).execute().await?;
    conn.create_table("base", target_batch.clone())
        .execute()
        .await?;

    let mut unstats_times = Vec::with_capacity(trials);
    let mut rescannable_times = Vec::with_capacity(trials);
    let mut collected_times = Vec::with_capacity(trials);

    for iter in 0..(warmups + trials) {
        let is_measured = iter >= warmups;

        // 1. Threshold=0 one-shot stream (no source statistics during initial planning)
        let tbl_unstats = conn
            .clone_table(format!("unstats_{iter}"), format!("{uri}/base.lance"))
            .execute()
            .await?;
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(source_batch.clone())],
            schema.clone(),
        ));
        let mut merge = tbl_unstats.merge_insert(&["id"]);
        merge
            .source_collect_threshold_bytes(0)
            .use_index(false)
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let t0 = Instant::now();
        let res = merge.execute(reader).await?;
        let dt = t0.elapsed();
        assert_eq!(res.num_updated_rows, source_rows as u64);
        if is_measured {
            unstats_times.push(dt);
        }

        // 2. Rescannable Vec<RecordBatch> (exact statistics via ScannableProvider)
        let tbl_rescannable = conn
            .clone_table(format!("rescannable_{iter}"), format!("{uri}/base.lance"))
            .execute()
            .await?;
        let mut merge = tbl_rescannable.merge_insert(&["id"]);
        merge
            .use_index(false)
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let t0 = Instant::now();
        let res = merge.execute(vec![source_batch.clone()]).await?;
        let dt = t0.elapsed();
        assert_eq!(res.num_updated_rows, source_rows as u64);
        if is_measured {
            rescannable_times.push(dt);
        }

        // 3. One-shot RecordBatchReader under default 64 MiB threshold (collected Batches)
        let tbl_collected = conn
            .clone_table(format!("collected_{iter}"), format!("{uri}/base.lance"))
            .execute()
            .await?;
        let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
            vec![Ok(source_batch.clone())],
            schema.clone(),
        ));
        let mut merge = tbl_collected.merge_insert(&["id"]);
        merge
            .use_index(false)
            .when_matched_update_all(None)
            .when_not_matched_insert_all();
        let t0 = Instant::now();
        let res = merge.execute(reader).await?;
        let dt = t0.elapsed();
        assert_eq!(res.num_updated_rows, source_rows as u64);
        if is_measured {
            collected_times.push(dt);
        }
    }

    let rss_kib = current_rss_kib().unwrap_or(0);
    println!(
        "unstats_stream_median_ms={:.2} rescannable_median_ms={:.2} collected_median_ms={:.2} rss_kib={rss_kib}",
        median_ms(&mut unstats_times),
        median_ms(&mut rescannable_times),
        median_ms(&mut collected_times),
    );
    Ok(())
}

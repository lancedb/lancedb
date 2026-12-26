// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashSet;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use arrow_array::record_batch;
use futures::stream::BoxStream;
use lance::dataset::ReadParams;
use lance::index::DatasetIndexExt;
use lance::io::{BackendWrapper, StorageParams};
use lance_io::storage::Path;
use lance_io::storage::{
    self, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PaginatedListOptions, PaginatedListResult, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, StorageBackend,
};
use tempfile::tempdir;

use crate::connection::ConnectBuilder;
use crate::index::Index;
use crate::index::scalar::{BitmapIndexBuilder, FtsIndexBuilder};
use crate::table::{CompactionOptions, OptimizeAction};

#[derive(Default, Debug)]
pub struct ConcurrencyProbeState {
    seen_paths: Mutex<HashSet<Path>>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

pub struct InFlightGuard<'a>(&'a AtomicUsize);

impl Drop for InFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

#[derive(Debug)]
pub struct ConcurrencyProbeWrapper(Arc<ConcurrencyProbeState>);

impl BackendWrapper for ConcurrencyProbeWrapper {
    fn wrap(&self, _prefix: &str, inner: Arc<dyn StorageBackend>) -> Arc<dyn StorageBackend> {
        Arc::new(ConcurrencyProbeStore {
            inner,
            state: self.0.clone(),
        })
    }
}

#[derive(Debug)]
pub struct ConcurrencyProbeStore {
    inner: Arc<dyn StorageBackend>,
    state: Arc<ConcurrencyProbeState>,
}

impl fmt::Display for ConcurrencyProbeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("concurrency probe store")
    }
}

impl ConcurrencyProbeStore {
    async fn observe_read(&self, path: &Path) -> Option<InFlightGuard<'_>> {
        let should_delay =
            if path.as_ref().contains("_indices/") && path.as_ref().ends_with("metadata.lance") {
                self.state.seen_paths.lock().unwrap().insert(path.clone())
            } else {
                false
            };
        if should_delay {
            let current = self.state.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.state
                .max_in_flight
                .fetch_max(current, Ordering::SeqCst);
            let guard = InFlightGuard(&self.state.in_flight);
            tokio::time::sleep(Duration::from_millis(50)).await;
            Some(guard)
        } else {
            None
        }
    }
}

#[async_trait::async_trait]
impl StorageBackend for ConcurrencyProbeStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> storage::Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> storage::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> storage::Result<GetResult> {
        let _guard = self.observe_read(path).await;
        self.inner.get_opts(path, options).await
    }

    async fn get_ranges(
        &self,
        path: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> storage::Result<Vec<bytes::Bytes>> {
        let _guard = self.observe_read(path).await;
        self.inner.get_ranges(path, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, storage::Result<Path>>,
    ) -> BoxStream<'static, storage::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, storage::Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> storage::Result<PaginatedListResult> {
        self.inner.list_paginated(prefix, options).await
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> storage::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> storage::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(
        &self,
        from: &Path,
        to: &Path,
        options: RenameOptions,
    ) -> storage::Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

async fn create_multi_fts_table(uri: &str, name: &str) -> crate::Table {
    let conn = ConnectBuilder::new(uri).execute().await.unwrap();
    let batch = record_batch!(
        ("id", Int32, [1, 2, 3]),
        ("text0", Utf8, ["alpha", "beta", "gamma"]),
        ("text1", Utf8, ["delta", "epsilon", "zeta"]),
        ("text2", Utf8, ["eta", "theta", "iota"]),
        ("text3", Utf8, ["kappa", "lambda", "mu"])
    )
    .unwrap();
    let table = conn
        .create_table(name, batch.clone())
        .execute()
        .await
        .unwrap();
    table.add(batch).execute().await.unwrap();
    for col in ["text0", "text1", "text2", "text3"] {
        table
            .create_index(&[col], Index::FTS(FtsIndexBuilder::default()))
            .execute()
            .await
            .unwrap();
    }
    table
        .create_index(&["id"], Index::Bitmap(BitmapIndexBuilder::default()))
        .execute()
        .await
        .unwrap();
    table
}

#[tokio::test]
async fn test_stats_with_multiple_fts_indices_skips_fts_reads() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();
    let table = create_multi_fts_table(uri, "test_stats_fts_io").await;

    let conn = ConnectBuilder::new(uri).execute().await.unwrap();
    let fresh = conn
        .open_table("test_stats_fts_io")
        .execute()
        .await
        .unwrap();
    let io_tracker = {
        let dataset = fresh.as_native().unwrap().dataset.get().await.unwrap();
        dataset.storage(None).await.unwrap().io_tracker().clone()
    };
    io_tracker.incremental_stats();

    let stats = fresh.stats().await.unwrap();
    let io_stats = io_tracker.incremental_stats();
    let index_reads: Vec<&str> = io_stats
        .requests
        .iter()
        .map(|req| req.path.as_ref())
        .filter(|path| path.contains("_indices/"))
        .collect();
    assert!(
        index_reads.is_empty(),
        "stats() should not read FTS index files, got: {index_reads:#?}"
    );

    let listed = fresh.list_indices().await.unwrap();
    let dataset = fresh.as_native().unwrap().dataset.get().await.unwrap();
    let expected_index_bytes: usize = dataset
        .load_indices()
        .await
        .unwrap()
        .iter()
        .map(|idx| idx.total_size_bytes().unwrap_or(0) as usize)
        .sum();
    let expected_total_bytes =
        dataset.manifest().summary().total_files_size as usize + expected_index_bytes;
    assert_eq!(listed.len(), 5);
    assert_eq!(stats.num_indices, listed.len());
    assert_eq!(stats.total_bytes, expected_total_bytes);

    // Compact with deferred remap so a system frag-reuse index exists, then
    // verify visibility parity and full segment byte accounting.
    table
        .optimize(OptimizeAction::Compact {
            options: CompactionOptions {
                target_rows_per_fragment: 1000,
                defer_index_remap: true,
                ..Default::default()
            },
            remap_options: None,
        })
        .await
        .unwrap();
    let conn = ConnectBuilder::new(uri).execute().await.unwrap();
    let compacted = conn
        .open_table("test_stats_fts_io")
        .execute()
        .await
        .unwrap();
    let stats = compacted.stats().await.unwrap();
    let listed = compacted.list_indices().await.unwrap();
    let dataset = compacted.as_native().unwrap().dataset.get().await.unwrap();
    let all_indices = dataset.load_indices().await.unwrap();
    assert!(
        all_indices.len() > listed.len(),
        "expected deferred-remap compaction to add a system frag-reuse index"
    );
    let expected_index_bytes: usize = all_indices
        .iter()
        .map(|idx| idx.total_size_bytes().unwrap_or(0) as usize)
        .sum();
    let expected_total_bytes =
        dataset.manifest().summary().total_files_size as usize + expected_index_bytes;
    assert_eq!(listed.len(), 5);
    assert_eq!(stats.num_indices, listed.len());
    assert_eq!(stats.total_bytes, expected_total_bytes);
}

#[tokio::test]
async fn test_list_indices_parallel_fts_bounded_and_missing_fallback() {
    let tmp_dir = tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap();
    create_multi_fts_table(uri, "test_list_indices_fts_parallel").await;

    let state = Arc::new(ConcurrencyProbeState::default());
    let read_params = ReadParams {
        store_params: Some(StorageParams {
            io_parallelism: Some(2),
            backend_wrappers: vec![Arc::new(ConcurrencyProbeWrapper(state.clone()))],
            ..Default::default()
        }),
        ..Default::default()
    };
    let conn = ConnectBuilder::new(uri).execute().await.unwrap();
    let table = conn
        .open_table("test_list_indices_fts_parallel")
        .lance_read_params(read_params)
        .execute()
        .await
        .unwrap();
    let indices = table.list_indices().await.unwrap();
    let expected_names = ["id_idx", "text0_idx", "text1_idx", "text2_idx", "text3_idx"];
    assert_eq!(
        indices.iter().map(|i| i.name.as_str()).collect::<Vec<_>>(),
        expected_names
    );
    assert!(indices.iter().all(|i| i.index_details.is_some()));
    assert_eq!(state.seen_paths.lock().unwrap().len(), 4);
    assert_eq!(state.max_in_flight.load(Ordering::SeqCst), 2);

    // The source store can have a lower limit than the clone.
    let source = tmp_dir.path().join("test_list_indices_fts_parallel.lance");
    let source = source.to_str().unwrap();
    conn.clone_table("snapshot", source)
        .execute()
        .await
        .unwrap();
    let probe = Arc::new(ConcurrencyProbeState::default());
    let snapshot = ConnectBuilder::new(uri)
        .execute()
        .await
        .unwrap()
        .open_table("snapshot")
        .lance_read_params(ReadParams {
            store_params: Some(StorageParams {
                io_parallelism: Some(2),
                ..Default::default()
            }),
            ..Default::default()
        })
        .with_base_store_params(
            source,
            StorageParams {
                io_parallelism: Some(1),
                backend_wrappers: vec![Arc::new(ConcurrencyProbeWrapper(probe.clone()))],
                ..Default::default()
            },
        )
        .execute()
        .await
        .unwrap();
    let cloned = snapshot.list_indices().await.unwrap();
    assert_eq!(probe.seen_paths.lock().unwrap().len(), 4);
    assert_eq!(probe.max_in_flight.load(Ordering::SeqCst), 1);
    assert!(
        cloned
            .iter()
            .map(|i| (&i.name, &i.index_details))
            .eq(indices.iter().map(|i| (&i.name, &i.index_details)))
    );

    // Delete one FTS segment directory and reopen cold to verify fallback
    // and deterministic ordering.
    let missing_uuid = indices
        .iter()
        .find(|i| i.name == "text1_idx")
        .and_then(|i| i.index_uuid.clone())
        .unwrap();
    std::fs::remove_dir_all(
        tmp_dir
            .path()
            .join("test_list_indices_fts_parallel.lance/_indices")
            .join(missing_uuid),
    )
    .unwrap();

    let conn = ConnectBuilder::new(uri).execute().await.unwrap();
    let table = conn
        .open_table("test_list_indices_fts_parallel")
        .lance_read_params(ReadParams {
            store_params: Some(StorageParams {
                io_parallelism: Some(2),
                ..Default::default()
            }),
            ..Default::default()
        })
        .execute()
        .await
        .unwrap();
    let after = table.list_indices().await.unwrap();
    assert_eq!(
        after.iter().map(|i| i.name.as_str()).collect::<Vec<_>>(),
        expected_names
    );
    assert_eq!(after[2].index_details, None);
    for idx in [0, 1, 3, 4] {
        assert!(after[idx].index_details.is_some());
    }
}

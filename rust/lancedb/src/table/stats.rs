// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use futures::StreamExt;
use lance::index::DatasetIndexExt;
use serde::Deserialize;
use serde_with::skip_serializing_none;

use super::NativeTable;
use crate::Result;

#[skip_serializing_none]
#[derive(Debug, Deserialize, PartialEq)]
pub struct TableStatistics {
    /// The total size, in bytes, of the table's data files, index files, and
    /// overlay files
    ///
    /// Read from the manifest, so this excludes deletion files and manifests,
    /// and it excludes any file whose size the manifest does not record
    /// (tables and indices written before writers persisted file sizes).
    pub total_bytes: usize,

    /// The number of rows in the table
    pub num_rows: usize,

    /// The number of rows marked as deleted across all fragments of the table
    ///
    /// Deleted rows are only marked in deletion files and still occupy space on
    /// disk until the table is compacted, so a large value here is a good
    /// indication that [`Table::optimize`](super::Table::optimize) should be called.
    ///
    /// These rows are not included in [`Self::num_rows`]. Fragments in which
    /// every row was deleted are dropped outright rather than kept with a
    /// deletion file, so their rows are not counted here either.
    ///
    /// `None` means the backend did not report a deletion count.
    #[serde(default)]
    pub num_deleted_rows: Option<usize>,

    /// The number of indices in the table
    pub num_indices: usize,

    /// Statistics on table fragments
    pub fragment_stats: FragmentStatistics,
}

#[skip_serializing_none]
#[derive(Debug, Deserialize, PartialEq)]
pub struct FragmentStatistics {
    /// The number of fragments in the table
    pub num_fragments: usize,

    /// The number of uncompacted fragments in the table
    pub num_small_fragments: usize,

    /// Statistics on the number of rows in the table fragments
    pub lengths: FragmentSummaryStats,
    // todo: add size statistics
    // /// Statistics on the number of bytes in the table fragments
    // sizes: FragmentStats,
}

#[skip_serializing_none]
#[derive(Debug, Deserialize, PartialEq)]
pub struct FragmentSummaryStats {
    pub min: usize,
    pub max: usize,
    pub mean: usize,
    pub p25: usize,
    pub p50: usize,
    pub p75: usize,
    pub p99: usize,
}

#[allow(clippy::redundant_pub_crate)]
pub(crate) async fn stats(table: &NativeTable) -> Result<TableStatistics> {
    let ds = table.dataset.get().await?;
    let num_rows = ds.count_rows(None).await?;
    let num_deleted_rows = Some(ds.count_deleted_rows().await?);
    let descriptions = ds.describe_indices(None).await?;
    let num_indices = super::index::count_visible_indices(&ds, &descriptions);
    // Sizes come from the manifest. Summing per-field `bytes_on_disk` instead
    // would open every data file to read its column metadata, which costs one
    // IO per fragment and reports 0 for legacy v1 storage.
    //
    // The manifest summary covers only the fragments' base data files, so
    // overlay files (recorded on each fragment) and index files (recorded in
    // the manifest's index section) are added separately.
    let mut total_bytes = ds.manifest().summary().total_files_size as usize;
    for frag in ds.manifest().fragments.iter() {
        for overlay in &frag.overlays {
            if let Some(size) = overlay.data_file.file_size_bytes.get() {
                total_bytes += size.get() as usize;
            }
        }
    }
    // Sum per segment rather than `desc.total_size_bytes()`, which returns `None`
    // if any single segment in a logical index lacks recorded file sizes.
    for desc in &descriptions {
        for segment in desc.segments() {
            total_bytes += segment.total_size_bytes().unwrap_or(0) as usize;
        }
    }

    let frags = ds.get_fragments();
    let mut sorted_sizes = if frags.is_empty() {
        Vec::new()
    } else {
        let io_parallelism = ds.object_store(None).await?.io_parallelism().max(1);
        futures::stream::iter(frags)
            .map(|frag| async move { frag.physical_rows().await.unwrap_or(0) })
            .buffer_unordered(io_parallelism)
            .collect::<Vec<_>>()
            .await
    };
    sorted_sizes.sort();

    let small_frag_threshold = crate::docs::SMALL_FRAGMENT_ROW_THRESHOLD;
    let num_fragments = sorted_sizes.len();
    let num_small_fragments = sorted_sizes
        .iter()
        .filter(|&&size| size < small_frag_threshold)
        .count();

    let p25 = *sorted_sizes.get(num_fragments / 4).unwrap_or(&0);
    let p50 = *sorted_sizes.get(num_fragments / 2).unwrap_or(&0);
    let p75 = *sorted_sizes.get(num_fragments * 3 / 4).unwrap_or(&0);
    let p99 = *sorted_sizes.get(num_fragments * 99 / 100).unwrap_or(&0);
    let min = sorted_sizes.first().copied().unwrap_or(0);
    let max = sorted_sizes.last().copied().unwrap_or(0);
    let mean = sorted_sizes
        .iter()
        .copied()
        .sum::<usize>()
        .checked_div(num_fragments)
        .unwrap_or(0);

    let frag_stats = FragmentStatistics {
        num_fragments,
        num_small_fragments,
        lengths: FragmentSummaryStats {
            min,
            max,
            mean,
            p25,
            p50,
            p75,
            p99,
        },
    };
    let stats = TableStatistics {
        total_bytes,
        num_rows,
        num_deleted_rows,
        num_indices,
        fragment_stats: frag_stats,
    };
    Ok(stats)
}

#[cfg(test)]
#[allow(deprecated)]
mod fts_tests;

#[cfg(test)]
#[allow(deprecated)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use lance::Dataset;
    use lance::index::DatasetIndexExt;
    use lance_io::assert_io_lt;
    use tempfile::tempdir;

    use super::*;
    use crate::connection::ConnectBuilder;
    use crate::index::Index;
    use crate::table::{CompactionOptions, OptimizeAction};

    #[tokio::test]
    pub async fn test_stats() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri).execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("foo", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..100)),
                Arc::new(Int32Array::from_iter_values(0..100)),
            ],
        )
        .unwrap();

        let table = conn
            .create_table("test_stats", batch.clone())
            .execute()
            .await
            .unwrap();
        for _ in 0..10 {
            let batch = RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from_iter_values(0..15)),
                    Arc::new(Int32Array::from_iter_values(0..15)),
                ],
            )
            .unwrap();
            table.add(batch.clone()).execute().await.unwrap();
        }

        let empty_table = conn
            .create_table("test_stats_empty", RecordBatch::new_empty(batch.schema()))
            .execute()
            .await
            .unwrap();

        let res = table.stats().await.unwrap();
        println!("{:#?}", res);
        // `total_bytes` is the full on-disk size of the 11 data files (this table
        // has no index or overlay files), so it is well above the 2000 bytes of
        // column data these 250 int32 pairs hold: each file carries its own footer
        // and metadata.
        assert_eq!(
            res,
            TableStatistics {
                num_rows: 250,
                num_deleted_rows: Some(0),
                num_indices: 0,
                total_bytes: 8969,
                fragment_stats: FragmentStatistics {
                    num_fragments: 11,
                    num_small_fragments: 11,
                    lengths: FragmentSummaryStats {
                        min: 15,
                        max: 100,
                        mean: 22,
                        p25: 15,
                        p50: 15,
                        p75: 15,
                        p99: 100,
                    },
                },
            }
        );
        let res = empty_table.stats().await.unwrap();
        println!("{:#?}", res);
        assert_eq!(
            res,
            TableStatistics {
                num_rows: 0,
                num_deleted_rows: Some(0),
                num_indices: 0,
                total_bytes: 0,
                fragment_stats: FragmentStatistics {
                    num_fragments: 0,
                    num_small_fragments: 0,
                    lengths: FragmentSummaryStats {
                        min: 0,
                        max: 0,
                        mean: 0,
                        p25: 0,
                        p50: 0,
                        p75: 0,
                        p99: 0,
                    },
                },
            }
        )
    }

    /// `total_bytes` counts more than the base data files: index files and
    /// overlay files recorded in the manifest are included too.
    #[tokio::test]
    pub async fn test_stats_includes_index_and_overlay_files() {
        use lance::dataset::WriteDestination;
        use lance::dataset::transaction::{DataOverlayGroup, Operation};
        use lance_file::version::stable_file_version;
        use lance_file::writer::FileWriterOptions;
        use lance_io::utils::CachedFileSize;
        use lance_table::format::DataFile;
        use lance_table::format::overlay::{DataOverlayFile, OverlayCoverage};
        use roaring::RoaringBitmap;

        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();
        let conn = ConnectBuilder::new(uri)
            .read_consistency_interval(Duration::from_secs(0))
            .execute()
            .await
            .unwrap();

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("foo", DataType::Int32, true),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(0..100)),
                Arc::new(Int32Array::from_iter_values(0..100)),
            ],
        )
        .unwrap();
        let table = conn
            .create_table("test_stats_extra_files", batch)
            .execute()
            .await
            .unwrap();

        let data_only = table.stats().await.unwrap().total_bytes;
        assert!(data_only > 0);

        // A scalar index adds index files whose sizes are recorded in the
        // manifest's index section.
        table
            .create_index(&["id"], Index::Auto)
            .execute()
            .await
            .unwrap();
        let with_index = table.stats().await.unwrap().total_bytes;
        let dataset = {
            let native = table.as_native().unwrap();
            (*native.dataset.get().await.unwrap()).clone()
        };
        let index_bytes: usize = dataset
            .load_indices()
            .await
            .unwrap()
            .iter()
            .map(|idx| idx.total_size_bytes().unwrap_or(0) as usize)
            .sum();
        assert!(index_bytes > 0);
        assert_eq!(with_index, data_only + index_bytes);

        // Release builds reject unstable overlay datasets unless explicitly opted in.
        if !lance_table::feature_flags::can_read_dataset(
            lance_table::feature_flags::FLAG_UNSTABLE_DATA_OVERLAY_FILES,
        ) {
            return;
        }

        // Commit an overlay file supplying new `foo` values for the first three
        // rows of fragment 0. There is no high-level API that writes overlays
        // yet, so write the overlay's data file and commit the `DataOverlay`
        // operation by hand.
        let read_version = dataset.version().version;
        let fragment_id = dataset.get_fragments()[0].id() as u64;
        let foo_field_id = dataset.schema().field("foo").unwrap().id;
        let overlay_schema = dataset.schema().project_by_ids(&[foo_field_id], true);
        let file_version = stable_file_version();

        let filename = "overlay.lance".to_string();
        let store = dataset.object_store(None).await.unwrap();
        let path = dataset.data_dir().child(filename.clone());
        let obj_writer = store.create(&path).await.unwrap();
        let mut writer = lance_file::versions::create_writer(
            file_version,
            obj_writer,
            overlay_schema,
            FileWriterOptions::default(),
        )
        .unwrap();
        writer
            .write_column(0, Arc::new(Int32Array::from(vec![1000, 1001, 1002])) as _)
            .await
            .unwrap();
        let summary = writer.finish().await.unwrap();
        let overlay_bytes = summary.size_bytes as usize;
        assert!(overlay_bytes > 0);

        let mut data_file = DataFile::new_unstarted(filename, file_version);
        data_file.fields = writer
            .field_id_to_column_indices()
            .iter()
            .map(|(field_id, _)| *field_id as i32)
            .collect::<Vec<_>>()
            .into();
        data_file.column_indices = writer
            .field_id_to_column_indices()
            .iter()
            .map(|(_, column_index)| *column_index as i32)
            .collect::<Vec<_>>()
            .into();
        data_file.file_size_bytes = CachedFileSize::new(summary.size_bytes);

        let overlay = DataOverlayFile {
            data_file,
            coverage: OverlayCoverage::dense(RoaringBitmap::from_iter(0..3)),
            committed_version: 0,
        };
        Dataset::commit(
            WriteDestination::Dataset(Arc::new(dataset)),
            Operation::DataOverlay {
                groups: vec![DataOverlayGroup {
                    fragment_id,
                    overlays: vec![overlay],
                }],
            },
            Some(read_version),
            None,
            None,
            Arc::new(Default::default()),
            false,
        )
        .await
        .unwrap();

        table.checkout_latest().await.unwrap();
        let with_overlay = table.stats().await.unwrap().total_bytes;
        assert_eq!(with_overlay, with_index + overlay_bytes);
    }

    /// `stats()` must stay manifest-only. Summing per-field `bytes_on_disk`
    /// instead opens every data file, so cost would grow with fragment count.
    #[tokio::test]
    pub async fn test_stats_does_not_read_data_files() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri).execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from_iter_values(0..10))],
        )
        .unwrap();

        conn.create_table("test_stats_io", batch.clone())
            .execute()
            .await
            .unwrap();
        let table = conn.open_table("test_stats_io").execute().await.unwrap();
        const NUM_APPENDS: usize = 20;
        for _ in 0..NUM_APPENDS {
            table.add(batch.clone()).execute().await.unwrap();
        }

        // Reopen, then count against the store's own tracker so the counters cover
        // `stats()` alone and not the writes above.
        let table = conn.open_table("test_stats_io").execute().await.unwrap();
        let io_tracker = {
            let dataset = table.as_native().unwrap().dataset.get().await.unwrap();
            dataset
                .object_store(None)
                .await
                .unwrap()
                .io_tracker()
                .clone()
        };
        io_tracker.incremental_stats();

        let stats = table.stats().await.unwrap();
        let io_stats = io_tracker.incremental_stats();

        assert_eq!(stats.fragment_stats.num_fragments, NUM_APPENDS + 1);
        assert!(stats.total_bytes > 0);
        // Reading the fragments' data files would take at least one IOP each.
        assert_io_lt!(
            io_stats,
            read_iops,
            stats.fragment_stats.num_fragments as u64,
            "stats() should not read the fragments' data files"
        );
    }

    #[tokio::test]
    pub async fn test_stats_num_deleted_rows() {
        let tmp_dir = tempdir().unwrap();
        let uri = tmp_dir.path().to_str().unwrap();

        let conn = ConnectBuilder::new(uri).execute().await.unwrap();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch = |ids: Vec<i32>| {
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(ids))]).unwrap()
        };

        let table = conn
            .create_table("test_stats_deletions", batch(vec![0, 1]))
            .execute()
            .await
            .unwrap();
        // A second fragment, holding only rows that the delete below removes.
        table.add(batch(vec![1])).execute().await.unwrap();
        table.add(batch(vec![1, 2, 3])).execute().await.unwrap();

        let res = table.stats().await.unwrap();
        assert_eq!(res.num_deleted_rows, Some(0));
        assert_eq!(res.fragment_stats.num_fragments, 3);

        table.delete("id = 1").await.unwrap();

        let res = table.stats().await.unwrap();
        // 6 rows are inserted over 3 fragments
        // 3 rows with id = 1 are deleted (one in each fragment), and that empties the 2nd
        // fragment, which is dropped outright rather than kept with a deletion
        // file, so only the row marked in the surviving fragment are counted.
        assert_eq!(res.num_deleted_rows, Some(2));
        assert_eq!(res.num_rows, 3);
        assert_eq!(res.fragment_stats.num_fragments, 2);
        // The marked row is are physically there, so it counts towards the
        // 3rd fragment length even though it is excluded from num_rows.
        assert_eq!(res.fragment_stats.lengths.max, 3);

        // Compaction materializes the deletions.
        table
            .optimize(OptimizeAction::Compact {
                options: CompactionOptions {
                    target_rows_per_fragment: 1000,
                    ..Default::default()
                },
                remap_options: None,
            })
            .await
            .unwrap();

        let res = table.stats().await.unwrap();
        assert_eq!(res.num_deleted_rows, Some(0));
        assert_eq!(res.num_rows, 3);
    }
}

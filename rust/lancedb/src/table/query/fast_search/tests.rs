// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, Int32Array, RecordBatch, StructArray,
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance_arrow::FixedSizeListArrayExt;
use lance_table::format::IndexMetadata;
use lance_table::io::commit::write_manifest_file_to_path;

use crate::index::Index;
use crate::index::vector::IvfFlatIndexBuilder;
use crate::query::fast_search::FastSearchExt;
use crate::query::{ExecutableQuery, QueryBase, VectorQuery};
use crate::{DistanceType, Error, Table, connect};

const QUERY: &[f32] = &[1.0, 0.0, 0.0, 0.0];

/// Id 0 is nearest to QUERY by L2, id 1 by cosine, and id 2 by dot.
fn distinct_metric_batch() -> RecordBatch {
    let rows = [
        [1.0, 0.1, 0.0, 0.0],
        [0.2, 0.0, 0.0, 0.0],
        [3.0, 1.5, 0.0, 0.0],
        [0.0, 0.0, 10.0, 0.0],
        [0.0, 0.0, 10.0, 0.0],
        [0.0, 0.0, 10.0, 0.0],
        [0.0, 0.0, 10.0, 0.0],
        [0.0, 0.0, 10.0, 0.0],
    ];
    let vectors = FixedSizeListArray::try_new_from_values(
        Float32Array::from_iter_values(rows.into_iter().flatten()),
        4,
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("vector", vectors.data_type().clone(), false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from_iter_values(0..rows.len() as i32)),
            Arc::new(vectors),
        ],
    )
    .unwrap()
}

async fn distinct_metric_table(uri: &str) -> Table {
    connect(uri)
        .execute()
        .await
        .unwrap()
        .create_table("vectors", distinct_metric_batch())
        .execute()
        .await
        .unwrap()
}

async fn create_indexes(table: &Table, column: &str, indexes: &[(&str, DistanceType)]) {
    for &(name, metric) in indexes {
        table
            .create_index(
                &[column],
                Index::IvfFlat(
                    IvfFlatIndexBuilder::default()
                        .distance_type(metric)
                        .num_partitions(1),
                ),
            )
            .name(name.to_string())
            .replace(false)
            .execute()
            .await
            .unwrap();
    }
}

fn search(table: &Table) -> VectorQuery {
    table.vector_search(QUERY).unwrap().limit(1)
}

async fn ids(query: VectorQuery) -> Vec<i32> {
    let batches = query
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("id")
                .unwrap()
                .as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect()
}

async fn mismatch(query: VectorQuery) -> String {
    match query.execute().await {
        Err(Error::InvalidInput { message }) => message,
        Err(error) => panic!("expected a fast_search metric error, got {error:?}"),
        Ok(_) => panic!("expected a fast_search metric error, got a stream"),
    }
}

async fn revise_indices(table: &Table, revise: impl FnOnce(&Dataset, &mut Vec<IndexMetadata>)) {
    let dataset = table.dataset().unwrap().get().await.unwrap();
    let mut indices = dataset.load_indices().await.unwrap().as_ref().clone();
    revise(&dataset, &mut indices);
    let store = dataset.storage(None).await.unwrap();
    let mut manifest = dataset.manifest().clone();
    manifest.index_section = None;
    manifest.transaction_section = None;
    let path = dataset.manifest_location().path.clone();
    store.delete(&path).await.unwrap();
    write_manifest_file_to_path(store.as_ref(), &mut manifest, Some(indices), &path, None)
        .await
        .unwrap();
    let reopened = Dataset::open(dataset.uri()).await.unwrap();
    table.dataset().unwrap().update(reopened);
}

#[tokio::test]
async fn mismatch_preserves_exact_search_and_bypass() {
    let table = distinct_metric_table("memory://").await;
    let cosine = search(&table).distance_type(DistanceType::Cosine);
    assert_eq!(ids(cosine.clone()).await, [1]);
    assert!(ids(cosine.clone().fast_search()).await.is_empty());

    create_indexes(&table, "vector", &[("l2", DistanceType::L2)]).await;

    assert_eq!(ids(cosine.clone()).await, [1]);
    assert_eq!(ids(cosine.clone().bypass_vector_index()).await, [1]);
    assert!(
        ids(cosine.clone().fast_search().bypass_vector_index())
            .await
            .is_empty()
    );

    let fast_cosine = cosine.fast_search();
    let message = mismatch(fast_cosine.clone()).await;
    assert!(message.contains("distance type cosine"), "{message}");
    assert!(message.contains("Covering indexes use l2"), "{message}");
    assert!(message.contains("default index metric (l2)"), "{message}");
    assert!(
        message.contains("Remove fast_search for an exact scan with cosine"),
        "{message}"
    );
    assert_eq!(ids(fast_cosine.with_fast_search(false)).await, [1]);
    assert_eq!(ids(search(&table).fast_search()).await, [0]);
    assert_eq!(
        ids(search(&table).distance_type(DistanceType::L2).fast_search()).await,
        [0]
    );
}

#[tokio::test]
async fn bypass_uses_the_metric_of_the_index() {
    for (metric, nearest) in [
        (DistanceType::L2, 0),
        (DistanceType::Cosine, 1),
        (DistanceType::Dot, 2),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let table = distinct_metric_table(dir.path().to_str().unwrap()).await;
        let exact = search(&table).bypass_vector_index();
        assert_eq!(ids(exact.clone()).await, [0]);

        create_indexes(&table, "vector", &[("first", metric)]).await;
        assert_eq!(ids(search(&table)).await, [nearest], "{metric}");
        assert_eq!(ids(exact.clone()).await, [nearest], "{metric}");
        let batch = exact.clone().add_query_vector(QUERY).unwrap();
        assert_eq!(ids(batch).await, [nearest, nearest], "{metric}");
        let l2 = exact.clone().distance_type(DistanceType::L2);
        assert_eq!(ids(l2).await, [0], "{metric}");

        // Older indexes don't have the metric in the manifest.
        revise_indices(&table, |_, indices| indices[0].index_details = None).await;
        assert_eq!(ids(exact).await, [nearest], "{metric}");
    }
}

#[tokio::test]
async fn first_default_is_usable_even_when_several_metrics_cover() {
    let dir = tempfile::tempdir().unwrap();
    let table = distinct_metric_table(dir.path().to_str().unwrap()).await;
    create_indexes(
        &table,
        "vector",
        &[("l2", DistanceType::L2), ("cosine", DistanceType::Cosine)],
    )
    .await;
    revise_indices(&table, |_, indices| {
        indices.sort_by_key(|index| index.name != "cosine")
    })
    .await;

    assert_eq!(
        ids(search(&table).distance_type(DistanceType::L2).fast_search()).await,
        [0]
    );
    assert_eq!(
        ids(search(&table)
            .distance_type(DistanceType::Cosine)
            .fast_search())
        .await,
        [1]
    );
    let dot = search(&table).distance_type(DistanceType::Dot);
    assert_eq!(ids(dot.clone()).await, [2]);
    let message = mismatch(dot.fast_search()).await;
    assert!(
        message.contains("Covering indexes use cosine, l2"),
        "{message}"
    );
    assert!(
        message.contains("default index metric (cosine)"),
        "{message}"
    );
    assert_eq!(ids(search(&table).fast_search()).await, [1]);
}

#[tokio::test]
async fn unsupported_metric_does_not_suggest_an_exact_scan() {
    let table = distinct_metric_table("memory://").await;
    create_indexes(&table, "vector", &[("l2", DistanceType::L2)]).await;

    let message = mismatch(
        search(&table)
            .distance_type(DistanceType::Hamming)
            .fast_search(),
    )
    .await;
    assert!(message.contains("distance type hamming"), "{message}");
    assert!(message.contains("default index metric (l2)"), "{message}");
    assert!(!message.contains("exact scan"), "{message}");
}

#[tokio::test]
async fn untrained_index_leaves_fast_search_empty() {
    let batch = distinct_metric_batch();
    let table = connect("memory://")
        .execute()
        .await
        .unwrap()
        .create_empty_table("untrained", batch.schema())
        .execute()
        .await
        .unwrap();
    create_indexes(&table, "vector", &[("cosine", DistanceType::Cosine)]).await;
    table.add(batch).execute().await.unwrap();
    let stats = table.index_stats("cosine").await.unwrap().unwrap();
    assert_eq!(stats.num_indexed_rows, 0);
    assert_eq!(table.count_rows(None).await.unwrap(), 8);

    assert!(
        ids(search(&table)
            .distance_type(DistanceType::Cosine)
            .fast_search())
        .await
        .is_empty()
    );
    assert!(
        ids(search(&table)
            .distance_type(DistanceType::Dot)
            .fast_search())
        .await
        .is_empty()
    );
    assert!(ids(search(&table).fast_search()).await.is_empty());
    assert_eq!(
        ids(search(&table).distance_type(DistanceType::Cosine)).await,
        [1]
    );
}

#[tokio::test]
async fn first_uncovered_match_does_not_try_a_later_match() {
    let dir = tempfile::tempdir().unwrap();
    let table = distinct_metric_table(dir.path().to_str().unwrap()).await;
    create_indexes(
        &table,
        "vector",
        &[
            ("cosine_empty", DistanceType::Cosine),
            ("cosine_full", DistanceType::Cosine),
        ],
    )
    .await;
    revise_indices(&table, |_, indices| {
        indices.sort_by_key(|index| index.name != "cosine_empty");
        indices[0].fragment_bitmap = Some(Default::default());
    })
    .await;

    let cosine = search(&table).distance_type(DistanceType::Cosine);
    let message = mismatch(cosine.clone().fast_search()).await;
    assert!(
        message.contains("first matching index 'cosine_empty' covers no current fragments"),
        "{message}"
    );
    assert!(!message.contains("Omit"), "{message}");
    assert_eq!(ids(cosine.clone()).await, [1]);

    revise_indices(&table, |_, indices| {
        indices.sort_by_key(|index| index.name != "cosine_full")
    })
    .await;
    assert_eq!(ids(cosine.fast_search()).await, [1]);
}

#[tokio::test]
async fn uncovered_default_is_not_recommended() {
    let dir = tempfile::tempdir().unwrap();
    let table = distinct_metric_table(dir.path().to_str().unwrap()).await;
    create_indexes(
        &table,
        "vector",
        &[("l2", DistanceType::L2), ("cosine", DistanceType::Cosine)],
    )
    .await;
    revise_indices(&table, |dataset, indices| {
        indices.sort_by_key(|index| index.name != "cosine");
        // A nonempty bitmap for an obsolete fragment is still no coverage.
        assert!(!dataset.fragment_bitmap().contains(42));
        indices[0].fragment_bitmap = Some(std::iter::once(42).collect());
    })
    .await;

    let dot = search(&table)
        .distance_type(DistanceType::Dot)
        .fast_search();
    let cosine = search(&table)
        .distance_type(DistanceType::Cosine)
        .fast_search();
    let message = mismatch(dot.clone()).await;
    assert!(message.contains("Covering indexes use l2"), "{message}");
    assert!(!message.contains("Omit"), "{message}");
    let message = mismatch(cosine.clone()).await;
    assert!(
        message.contains("first matching index 'cosine' covers no current fragments"),
        "{message}"
    );
    assert!(!message.contains("Omit"), "{message}");
    assert!(ids(search(&table).fast_search()).await.is_empty());

    revise_indices(&table, |_, indices| {
        indices.sort_by_key(|index| index.name != "l2")
    })
    .await;
    for query in [dot, cosine] {
        let message = mismatch(query).await;
        assert!(message.contains("default index metric (l2)"), "{message}");
    }
    assert_eq!(ids(search(&table).fast_search()).await, [0]);
}

#[tokio::test]
async fn explicit_nested_vector_column_uses_its_index() {
    let batch = distinct_metric_batch();
    let vector = batch.column(1).clone();
    let image = StructArray::from(vec![(
        Arc::new(Field::new("embedding", vector.data_type().clone(), false)),
        vector,
    )]);
    let schema = Arc::new(Schema::new(vec![
        batch.schema().field(0).clone(),
        Field::new("image", image.data_type().clone(), false),
    ]));
    let batch =
        RecordBatch::try_new(schema, vec![batch.column(0).clone(), Arc::new(image)]).unwrap();
    let table = connect("memory://")
        .execute()
        .await
        .unwrap()
        .create_table("nested_metric", batch)
        .execute()
        .await
        .unwrap();
    create_indexes(&table, "image.embedding", &[("l2", DistanceType::L2)]).await;

    let cosine = search(&table)
        .column("image.embedding")
        .distance_type(DistanceType::Cosine);
    assert_eq!(ids(cosine.clone()).await, [1]);
    let message = mismatch(cosine.fast_search()).await;
    assert!(
        message.contains("column 'image.embedding' with distance type cosine"),
        "{message}"
    );
    assert!(message.contains("Covering indexes use l2"), "{message}");
}

#[tokio::test]
async fn legacy_index_with_carried_fields_can_match() {
    let dir = tempfile::tempdir().unwrap();
    let table = distinct_metric_table(dir.path().to_str().unwrap()).await;
    create_indexes(
        &table,
        "vector",
        &[("l2", DistanceType::L2), ("cosine", DistanceType::Cosine)],
    )
    .await;
    revise_indices(&table, |dataset, indices| {
        let id = dataset.schema().field_id("id").unwrap();
        let cosine = indices
            .iter_mut()
            .find(|index| index.name == "cosine")
            .unwrap();
        // Older writers can drop the covering-field declaration while keeping
        // the carried columns. The vector key is still fields[0].
        cosine.fields.push(id);
        cosine.covering_fields.clear();
    })
    .await;
    assert_eq!(
        ids(search(&table)
            .distance_type(DistanceType::Cosine)
            .fast_search())
        .await,
        [1]
    );
}

#[tokio::test]
async fn legacy_index_file_supplies_the_metric() {
    let dir = tempfile::tempdir().unwrap();
    let table = distinct_metric_table(dir.path().to_str().unwrap()).await;
    create_indexes(
        &table,
        "vector",
        &[("l2", DistanceType::L2), ("cosine", DistanceType::Cosine)],
    )
    .await;
    revise_indices(&table, |_, indices| {
        let cosine = indices
            .iter_mut()
            .find(|index| index.name == "cosine")
            .unwrap();
        cosine.index_details = None;
    })
    .await;
    assert_eq!(
        ids(search(&table)
            .distance_type(DistanceType::Cosine)
            .fast_search())
        .await,
        [1]
    );

    // Build the listing after load_indices so inference cannot prefill it.
    // Skipping a legacy candidate here would report an L2 mismatch.
    let dataset = table.dataset().unwrap().get().await.unwrap();
    let indices = dataset.load_indices().await.unwrap();
    let l2 = indices.iter().find(|index| index.name == "l2").unwrap();
    let cosine = indices.iter().find(|index| index.name == "cosine").unwrap();
    let mut missing_details = cosine.clone();
    missing_details.index_details = None;
    let mut empty_details = cosine.clone();
    let mut details = (**cosine.index_details.as_ref().unwrap()).clone();
    details.value.clear();
    empty_details.index_details = Some(Arc::new(details));
    let mut legacy_marker = cosine.clone();
    let mut details = (**cosine.index_details.as_ref().unwrap()).clone();
    details.type_url = "/lance.table.VectorIndexDetails".to_string();
    details.value.clear();
    legacy_marker.index_details = Some(Arc::new(details));
    let (vector_type, element_type) =
        lance::index::vector::utils::get_vector_type(dataset.schema(), "vector").unwrap();
    for legacy in [missing_details, empty_details, legacy_marker] {
        super::check_index_metrics(
            &dataset,
            "vector",
            &vector_type,
            &element_type,
            DistanceType::Cosine,
            &[l2.clone(), legacy],
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn legacy_missing_fragment_bitmap_counts_as_coverage() {
    use lance::index::vector::{IndexFileVersion, VectorIndexParams};
    use lance_index::IndexType;
    use lance_linalg::distance::MetricType;

    const INDEX_NAME: &str = "legacy_ivf_pq";
    const ROWS: i32 = 128;
    const DIMENSION: i32 = 8;
    let dir = tempfile::tempdir().unwrap();
    let vectors = FixedSizeListArray::try_new_from_values(
        Float32Array::from_iter_values((0..ROWS * DIMENSION).map(|v| v as f32)),
        DIMENSION,
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "vector",
        vectors.data_type().clone(),
        false,
    )]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(vectors) as ArrayRef]).unwrap();
    let table = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap()
        .create_table("pre_bitmap_metric", batch.clone())
        .execute()
        .await
        .unwrap();
    table.add(batch.clone()).execute().await.unwrap();
    table.add(batch).execute().await.unwrap();
    let mut dataset = (*table.dataset().unwrap().get().await.unwrap()).clone();
    let mut params = VectorIndexParams::ivf_pq(1, 8, 1, MetricType::L2, 10);
    params.version(IndexFileVersion::Legacy);
    dataset
        .create_index(
            &["vector"],
            IndexType::Vector,
            Some(INDEX_NAME.to_string()),
            &params,
            true,
        )
        .await
        .unwrap();
    table.dataset().unwrap().update(dataset);
    revise_indices(&table, |_, indices| {
        indices
            .iter_mut()
            .find(|index| index.name == INDEX_NAME)
            .unwrap()
            .fragment_bitmap = None;
    })
    .await;

    let query = vec![0.0_f32; DIMENSION as usize];
    let search = table
        .vector_search(query.as_slice())
        .unwrap()
        .limit(2)
        .fast_search();
    let matched = search
        .clone()
        .distance_type(DistanceType::L2)
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(matched.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
    let message = mismatch(search.distance_type(DistanceType::Cosine)).await;
    assert!(message.contains("Covering indexes use l2"), "{message}");
}

#[tokio::test]
async fn rte_search_still_handles_mismatched_metric() {
    use crate::table::RTEWriteSpec;

    let table = distinct_metric_table("memory://").await;
    table.set_unenforced_primary_key(["id"]).await.unwrap();
    create_indexes(&table, "vector", &[("vector_idx", DistanceType::L2)]).await;
    table
        .enable_rte(RTEWriteSpec::unsharded().with_maintained_indexes(vec!["vector_idx".into()]))
        .await
        .unwrap();

    assert_eq!(
        ids(search(&table).distance_type(DistanceType::Cosine)).await,
        [1]
    );
}

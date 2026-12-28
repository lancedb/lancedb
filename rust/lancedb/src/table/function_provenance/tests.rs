// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use super::*;
use crate::table::freshness::prune_sidecars;
use arrow_array::RecordBatchIterator;
use lance::dataset::WriteParams;

async fn table(uri: &str, rows: u32, stable: bool) -> Dataset {
    let batch =
        arrow_array::record_batch!(("value", UInt32, (0..rows).collect::<Vec<_>>())).unwrap();
    let schema = batch.schema();
    Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri,
        Some(WriteParams {
            enable_stable_row_ids: stable,
            ..Default::default()
        }),
    )
    .await
    .unwrap()
}

pub fn producer(dataset: &Dataset, job: &str) -> Producer {
    Producer {
        object_id: "model".into(),
        manifest_digest: format!("digest-{job}"),
        version: job.into(),
        job_id: job.into(),
        source_version: dataset.version_id(),
        published_version: dataset.version_id() + 1,
    }
}

async fn publish(dataset: &mut Dataset, job: &str, rows: &[u64]) -> Producer {
    let producer = producer(dataset, job);
    let updates = [(producer.clone(), rows.iter().copied().collect())];
    let preparation = prepare(dataset, "value", &updates);
    fn assert_send(_: &impl Send) {}
    assert_send(&preparation);
    let (key, value) = preparation.await.unwrap();
    dataset
        .update_field_metadata()
        .update("value", [(key, value.unwrap())])
        .unwrap()
        .await
        .unwrap();
    producer
}

#[tokio::test]
async fn point_reads_use_only_selected_shards_and_preserve_snapshot_liveness() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = table(dir.path().to_str().unwrap(), 100_001, true).await;
    let first = publish(&mut dataset, "first", &[0, 1, 2, 65535, 65536, 100000]).await;
    let mut saved = dataset.clone();
    let second = publish(&mut dataset, "second", &[1]).await;
    let before = Directory::load(&saved, "value").await.unwrap();
    let after = Directory::load(&dataset, "value").await.unwrap();
    assert_ne!(before.shards[&0], after.shards[&0]);
    assert_eq!(before.shards[&1], after.shards[&1]);
    let err = lookup(&dataset, "value", None).await.unwrap_err();
    assert!(matches!(err, Error::InvalidInput { message } if message.contains("row_id")));
    let ids = [100000, 1, 2, 3, u64::MAX, 1];
    let records = lookup(&dataset, "value", Some(&ids)).await.unwrap();
    assert_eq!(records.iter().map(|r| r.row_id).collect::<Vec<_>>(), ids);
    use Attribution::*;
    assert_eq!(
        records
            .into_iter()
            .map(|r| r.attribution)
            .collect::<Vec<_>>(),
        [
            Known(first.clone()),
            Known(second.clone()),
            Known(first.clone()),
            Unknown,
            RowNotFound,
            Known(second),
        ]
    );
    dataset.delete("value = 1").await.unwrap();
    assert_eq!(
        lookup(&dataset, "value", Some(&[1])).await.unwrap()[0].attribution,
        RowNotFound
    );
    let live = lookup(&dataset, "value", None).await.unwrap();
    assert_eq!(live.len(), MAX_ROWS);
    assert!(live.iter().all(|r| r.row_id != 1));
    saved.restore().await.unwrap();
    let restored = Dataset::open(dir.path().to_str().unwrap()).await.unwrap();
    assert_eq!(
        lookup(&restored, "value", Some(&[1])).await.unwrap()[0].attribution,
        Known(first)
    );
}

#[tokio::test]
async fn preparation_is_invisible_and_pruning_follows_all_retained_directories() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = table(dir.path().to_str().unwrap(), 10, true).await;
    let pending = producer(&dataset, "abandoned");
    prepare(&dataset, "value", &[(pending, [2].into_iter().collect())])
        .await
        .unwrap();
    assert_eq!(
        lookup(&dataset, "value", Some(&[2])).await.unwrap()[0].attribution,
        Attribution::Unknown
    );
    let first = publish(&mut dataset, "first", &[2]).await;
    let saved = dataset.clone();
    let second = publish(&mut dataset, "second", &[2]).await;
    assert_eq!(prune_sidecars(&dataset, false).await.unwrap(), 0);
    assert_eq!(prune_sidecars(&dataset, true).await.unwrap(), 2);
    for (snapshot, producer) in [(&saved, first), (&dataset, second)] {
        assert_eq!(
            lookup(snapshot, "value", Some(&[2])).await.unwrap()[0].attribution,
            Attribution::Known(producer)
        );
    }
}

#[tokio::test]
async fn empty_shards_retire_without_invalidating_a_retained_clone_source() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source");
    let mut dataset = table(source.to_str().unwrap(), 65537, true).await;
    let first = publish(&mut dataset, "first", &[0, 1, 65536]).await;
    let clone = dataset
        .shallow_clone(
            dir.path().join("clone").to_str().unwrap(),
            dataset.version_id(),
            None,
        )
        .await
        .unwrap();
    dataset.delete("value < 65536").await.unwrap();
    publish(&mut dataset, "second", &[65536]).await;
    let current = Directory::load(&dataset, "value").await.unwrap();
    assert_eq!(current.shards.keys().copied().collect::<Vec<_>>(), [1]);
    // The clone has not read or cached either object before source cleanup.
    assert_eq!(prune_sidecars(&dataset, true).await.unwrap(), 0);
    assert_eq!(
        lookup(&clone, "value", Some(&[1])).await.unwrap()[0].attribution,
        Attribution::Known(first)
    );
}

#[tokio::test]
async fn input_updates_keep_the_stored_producer_until_unbinding() {
    use crate::table::computed_columns::test_support::{stamp_bindings, text_features_binding};

    let batch = arrow_array::record_batch!(
        ("title", Utf8, ["a"]),
        ("body", Utf8, ["b"]),
        ("search_text", Utf8, ["a b"]),
        ("search_token_count", Int64, [2])
    )
    .unwrap();
    let table = crate::connect("memory://")
        .execute()
        .await
        .unwrap()
        .create_table("bound", batch)
        .write_options(crate::table::WriteOptions {
            lance_write_params: Some(WriteParams {
                enable_stable_row_ids: true,
                ..Default::default()
            }),
        })
        .execute()
        .await
        .unwrap();
    stamp_bindings(&table, &[text_features_binding("")]).await;
    let native = table.as_native().unwrap();
    let mut dataset = native.dataset.get().await.unwrap().as_ref().clone();
    let output = "search_text";
    let first = producer(&dataset, "first");
    let (key, value) = prepare(
        &dataset,
        output,
        &[(first.clone(), [0].into_iter().collect())],
    )
    .await
    .unwrap();
    dataset
        .update_field_metadata()
        .update(output, [(key, value.unwrap())])
        .unwrap()
        .await
        .unwrap();
    native.dataset.update(dataset);
    table
        .update()
        .column("title", "'changed'")
        .execute()
        .await
        .unwrap();
    let current = native.dataset.get().await.unwrap();
    assert_eq!(
        lookup(&current, output, Some(&[0])).await.unwrap()[0].attribution,
        Attribution::Known(first)
    );
    let before = table.version().await.unwrap();
    table
        .drop_columns(&[output, "search_token_count"])
        .await
        .unwrap();
    let unbound = current.checkout_version(before + 1).await.unwrap();
    assert_eq!(
        lookup(&unbound, output, Some(&[0])).await.unwrap()[0].attribution,
        Attribution::Unknown
    );
}

#[tokio::test]
async fn unreadable_evidence_is_never_an_unknown_value() {
    let dir = tempfile::tempdir().unwrap();
    let mut dataset = table(dir.path().to_str().unwrap(), 65537, true).await;
    let first = publish(&mut dataset, "first", &[0, 1, 65536]).await;
    let directory = Directory::load(&dataset, "value").await.unwrap();
    let path = dir
        .path()
        .join("_computed")
        .join(format!("{}.prov", directory.shards[&1]));
    std::fs::write(path, b"broken").unwrap();
    assert_eq!(
        lookup(&dataset, "value", Some(&[0])).await.unwrap()[0].attribution,
        Attribution::Known(first)
    );
    assert!(matches!(
        lookup(&dataset, "value", Some(&[65536])).await,
        Err(Error::Runtime { .. })
    ));
    let reference = &dataset.schema().field("value").unwrap().metadata[METADATA_KEY];
    std::fs::remove_file(
        dir.path()
            .join("_computed")
            .join(format!("{}.prov", root_digest(reference).unwrap())),
    )
    .unwrap();
    assert!(prune_sidecars(&dataset, true).await.is_err());
    assert!(lookup(&dataset, "value", Some(&[0])).await.is_err());
}

#[tokio::test]
async fn legacy_addresses_are_never_interpreted_as_stable_ids() {
    let dir = tempfile::tempdir().unwrap();
    let dataset = table(dir.path().to_str().unwrap(), 4, false).await;
    assert!(
        matches!(lookup(&dataset, "value", Some(&[0])).await, Err(Error::InvalidInput { message }) if message.contains("stable row IDs"))
    );
}

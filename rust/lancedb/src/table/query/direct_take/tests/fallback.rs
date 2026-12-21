// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use super::*;

#[tokio::test]
async fn test_direct_take_duplicate_and_large_unique_memory_bounded() {
    let dir = tempdir().unwrap();
    let conn = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::LargeBinary,
        false,
    )]));
    let payload = vec![7u8; 8192];
    let payloads: Vec<&[u8]> = (0..256).map(|_| payload.as_slice()).collect();
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(LargeBinaryArray::from(payloads))]).unwrap();
    let table = conn
        .create_table("payloads", batch)
        .write_options(WriteOptions {
            lance_write_params: Some(WriteParams {
                enable_stable_row_ids: true,
                ..Default::default()
            }),
        })
        .execute()
        .await
        .unwrap();

    let options = QueryExecutionOptions {
        max_batch_length: 32,
        ..Default::default()
    };
    let mut fallback_options = options.clone();
    fallback_options.batch_readahead = Some(1);

    // Duplicate requests use DirectTakeRowsExec with single-read dedup and stay memory-bounded.
    let dup_take = table.take_row_ids(vec![0; 8192]).limit(1);
    assert!(
        dup_take
            .explain_plan(false)
            .await
            .unwrap()
            .contains("DirectTakeRowsExec")
    );
    assert!(
        dup_take
            .explain_plan_with_options(false, fallback_options.clone())
            .await
            .unwrap()
            .contains("TakeRestoreExec")
    );
    let fallback = dup_take
        .execute_with_options(fallback_options)
        .await
        .unwrap()
        .try_next()
        .await
        .unwrap()
        .unwrap();
    let direct = dup_take
        .execute_with_options(options.clone())
        .await
        .unwrap()
        .try_next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(direct.num_rows(), 1);
    assert!(
        direct.column(0).get_buffer_memory_size()
            <= fallback.column(0).get_buffer_memory_size() * 2,
        "one output row retains all duplicate payloads"
    );

    // Large unique requests on DirectTakeRowsExec fetch lazily in max_batch_length chunks.
    let unique_ids: Vec<u64> = (0..256).collect();
    let unique_take = table.take_row_ids(unique_ids).limit(1);
    assert!(
        unique_take
            .explain_plan_with_options(false, options.clone())
            .await
            .unwrap()
            .contains("DirectTakeRowsExec")
    );
    let unique_batch = unique_take
        .execute_with_options(options)
        .await
        .unwrap()
        .try_next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unique_batch.num_rows(), 1);
    // Chunk size 32 * 8192 bytes ~= 262 KB, far less than all 256 rows (~2 MB).
    assert!(
        unique_batch.column(0).get_buffer_memory_size() <= 32 * 8192 + 4096,
        "lazy chunking materialized unread rows: {} bytes",
        unique_batch.column(0).get_buffer_memory_size()
    );
}

#[tokio::test]
async fn test_direct_take_fallbacks_preserve_scanner_path() {
    let dir = tempdir().unwrap();
    let (stable_table, stable_ids) = create_take_table(&dir, true).await;

    // 1. Explicit order_by falls back.
    let ordered = stable_table
        .take_row_ids(vec![stable_ids[&4], stable_ids[&1]])
        .order_by(Some(vec![ColumnOrdering::asc_nulls_first(
            "id".to_string(),
        )]));
    assert!(
        ordered
            .explain_plan(false)
            .await
            .unwrap()
            .contains("TakeRestoreExec")
    );

    // 2. Dynamic projection falls back.
    let dynamic = stable_table
        .take_row_ids(vec![stable_ids[&4], stable_ids[&1]])
        .select(Select::dynamic(&[("doubled", "id * 2")]));
    assert!(
        dynamic
            .explain_plan(false)
            .await
            .unwrap()
            .contains("TakeRestoreExec")
    );

    // 3. Duplicate column projection falls back to Scanner and preserves its error.
    let dup_col = stable_table
        .take_row_ids(vec![stable_ids[&4]])
        .select(Select::columns(&["id", "id"]));
    let dup_err = dup_col
        .explain_plan(false)
        .await
        .expect_err("duplicate column selection must preserve Scanner validation error");
    assert!(
        dup_err.to_string().contains("Duplicate column name"),
        "unexpected error: {dup_err}"
    );

    // 4. Scan memory bounds fall back.
    let bounded = stable_table
        .take_row_ids(vec![stable_ids[&4]])
        .select(Select::columns(&["id"]));
    let bounded_plan = bounded
        .explain_plan_with_options(
            false,
            QueryExecutionOptions {
                batch_readahead: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(bounded_plan.contains("TakeRestoreExec"));

    // 5. Caller-modified filter falls back instead of ignoring the custom filter.
    let mut custom_filter = stable_table
        .take_row_ids(vec![stable_ids[&4], stable_ids[&1]])
        .select(Select::columns(&["id"]));
    custom_filter.mut_query().filter = Some(QueryFilter::Datafusion(col("id").eq(lit(4i32))));
    assert!(
        custom_filter
            .explain_plan(false)
            .await
            .unwrap()
            .contains("TakeRestoreExec")
    );
    let batches = custom_filter
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(
        actual["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[4]
    );

    // 6. Legacy (non-stable-row-ID) table falls back for take_row_ids.
    let legacy_dir = tempdir().unwrap();
    let (legacy_table, legacy_ids) = create_take_table(&legacy_dir, false).await;
    let legacy_take = legacy_table
        .take_row_ids(vec![legacy_ids[&3], legacy_ids[&0]])
        .select(Select::columns(&["id"]));
    assert!(
        legacy_take
            .explain_plan(false)
            .await
            .unwrap()
            .contains("TakeRestoreExec")
    );
}

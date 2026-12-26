// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use super::*;

#[tokio::test]
async fn test_direct_take_duplicate_row_ids_with_missing_and_deleted() {
    let dir = tempdir().unwrap();
    let (table, row_ids) = create_take_table(&dir, true).await;
    table.delete("id = 1").await.unwrap();

    let requested = vec![
        row_ids[&3],
        row_ids[&1],
        row_ids[&3],
        u64::MAX,
        row_ids[&0],
        row_ids[&0],
    ];
    for select in [Select::columns(&["id"]), Select::columns(&["id", ROW_ID])] {
        let take = table.take_row_ids(requested.clone()).select(select);
        assert!(
            take.explain_plan(false)
                .await
                .unwrap()
                .contains("DirectTakeRowsExec")
        );
        let direct_batches = take
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let fallback_batches = take
            .execute_with_options(QueryExecutionOptions {
                batch_readahead: Some(1),
                ..Default::default()
            })
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let direct = concat_batches(&direct_batches[0].schema(), &direct_batches).unwrap();
        let fallback = concat_batches(&fallback_batches[0].schema(), &fallback_batches).unwrap();
        assert_eq!(direct.schema(), fallback.schema());
        assert_eq!(
            direct["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[3, 3, 0, 0]
        );
        assert_eq!(
            direct["id"].as_primitive::<Int32Type>().values().as_ref(),
            fallback["id"].as_primitive::<Int32Type>().values().as_ref()
        );
    }
}

#[tokio::test]
async fn test_direct_take_large_distinct_duplicate_uses_chunked_dedup() {
    let dir = tempdir().unwrap();
    let conn = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let num_rows = super::super::DEDUP_ONCE_MAX_DISTINCT;
    let row_bytes = 2048usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("payload", DataType::LargeBinary, false),
    ]));
    let ids: Vec<i32> = (0..num_rows as i32).collect();
    let payload = vec![3u8; row_bytes];
    let payloads: Vec<&[u8]> = (0..num_rows).map(|_| payload.as_slice()).collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(LargeBinaryArray::from(payloads)),
        ],
    )
    .unwrap();
    let table = conn
        .create_table("many_distinct", batch)
        .write_options(WriteOptions {
            lance_write_params: Some(WriteParams {
                enable_stable_row_ids: true,
                ..Default::default()
            }),
        })
        .execute()
        .await
        .unwrap();

    let mut keys: Vec<u64> = (0..num_rows as u64).collect();
    keys.push(0);
    let opts = QueryExecutionOptions {
        max_batch_length: 32,
        ..Default::default()
    };

    let row_take = table.take_row_ids(keys.clone()).limit(1);
    let row_plan = row_take.create_plan(opts.clone()).await.unwrap();
    assert_eq!(
        row_plan.properties().emission_type,
        EmissionType::Incremental
    );
    let row_batch = row_take
        .execute_with_options(opts.clone())
        .await
        .unwrap()
        .try_next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row_batch.num_rows(), 1);
    assert!(row_batch.column(1).get_buffer_memory_size() <= 32 * row_bytes + 4096);

    let off_take = table.take_offsets(keys).preserve_order().limit(1);
    let off_plan = off_take.create_plan(opts.clone()).await.unwrap();
    assert_eq!(
        off_plan.properties().emission_type,
        EmissionType::Incremental
    );
    let off_batch = off_take
        .execute_with_options(opts)
        .await
        .unwrap()
        .try_next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(off_batch.num_rows(), 1);
    assert!(off_batch.column(1).get_buffer_memory_size() <= 32 * row_bytes + 4096);
}

#[tokio::test]
async fn test_direct_take_identity_dynamic_select_and_guards() {
    let dir = tempdir().unwrap();
    let conn = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("UserId", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![10, 20, 30])),
            Arc::new(Int32Array::from(vec![100, 200, 300])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
        ],
    )
    .unwrap();
    let table = conn
        .create_table("dyn_tbl", batch)
        .write_options(WriteOptions {
            lance_write_params: Some(WriteParams {
                enable_stable_row_ids: true,
                ..Default::default()
            }),
        })
        .execute()
        .await
        .unwrap();

    let off_dyn = table
        .take_offsets(vec![2, 0])
        .preserve_order()
        .select(Select::dynamic(&[
            ("label", "label"),
            ("UserId", "UserId"),
            (ROW_OFFSET, ROW_OFFSET),
        ]));
    assert!(
        off_dyn
            .explain_plan(false)
            .await
            .unwrap()
            .contains("DirectTakeOffsetsExec")
    );
    let out = off_dyn
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(out[0].num_rows(), 2);
    assert_eq!(
        out[0]["UserId"]
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[300, 100]
    );

    let rid_dyn = table
        .take_row_ids(vec![1, 2])
        .select(Select::dynamic(&[("id", "id"), (ROW_ID, ROW_ID)]));
    assert!(
        rid_dyn
            .explain_plan(false)
            .await
            .unwrap()
            .contains("DirectTakeRowsExec")
    );

    // `preserve_order` + explicit `order_by` preserves the fallback error.
    let bad_order = table
        .take_offsets(vec![0, 1])
        .preserve_order()
        .order_by(Some(vec![ColumnOrdering::asc_nulls_first(
            "id".to_string(),
        )]));
    let err = bad_order.explain_plan(false).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("preserve_order cannot be combined with an explicit order_by"),
        "unexpected error: {err}"
    );

    // Non-identity Select::Dynamic and ineligible system-column selections
    // fall back to `TakeRestoreExec` or planner error rather than direct take.
    for rejected in [
        Select::dynamic(&[("a", "b")]),
        Select::dynamic(&[("id", "id + 1")]),
        Select::dynamic(&[("s.a", "s.a")]),
        Select::dynamic(&[("`id`", "`id`")]),
        Select::dynamic(&[("*", "*")]),
        Select::dynamic(&[("_distance", "_distance")]),
        Select::dynamic(&[("_score", "_score")]),
        Select::dynamic(&[(ROW_ID, "20 - id")]),
        Select::dynamic(&[("id", "id"), ("id", "id")]),
        Select::columns(&["_row_created_at_version"]),
        Select::columns(&[ROW_OFFSET]),
    ] {
        let label = format!("{rejected:?}");
        let is_row_offset_only = matches!(
            &rejected,
            Select::Columns(cols) if cols.len() == 1 && cols[0] == ROW_OFFSET
        );
        let result = if is_row_offset_only {
            table
                .take_row_ids(vec![1, 2])
                .select(rejected)
                .explain_plan(false)
                .await
        } else {
            table
                .take_offsets(vec![0, 1])
                .select(rejected)
                .explain_plan(false)
                .await
        };
        match result {
            Ok(plan) => {
                assert!(
                    plan.contains("TakeRestoreExec")
                        && !plan.contains("DirectTakeOffsetsExec")
                        && !plan.contains("DirectTakeRowsExec"),
                    "expected TakeRestoreExec fallback for {label}, got:\n{plan}"
                );
            }
            Err(_) => {
                // Planner/schema validation rejected the selection on the fallback path.
            }
        }
    }
}

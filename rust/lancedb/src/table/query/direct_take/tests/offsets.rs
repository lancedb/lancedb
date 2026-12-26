// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use super::*;

#[tokio::test]
async fn test_direct_take_offsets_stable_and_non_stable_and_out_of_range() {
    for stable in [false, true] {
        let dir = tempdir().unwrap();
        let conn = connect(dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("idx", DataType::Int32, false)]));
        let opts = || WriteOptions {
            lance_write_params: Some(WriteParams {
                enable_stable_row_ids: stable,
                ..Default::default()
            }),
        };
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int32Array::from(vec![0, 1, 2, 3]))],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![4, 5, 6, 7]))])
            .unwrap();
        let table = conn
            .create_table("offsets_tbl", b1)
            .write_options(opts())
            .execute()
            .await
            .unwrap();
        table.add(b2).write_options(opts()).execute().await.unwrap();
        table.delete("idx IN (1, 6)").await.unwrap();
        // Live rows by offset: 0->0, 1->2, 2->3, 3->4, 4->5, 5->7.

        // Ordered duplicate + out-of-range regression (#6102 shape).
        let requested = vec![5, 0, 5, 2, 99, 4, 0, 5];
        let exec_opts = QueryExecutionOptions {
            max_batch_length: 3,
            ..Default::default()
        };
        let ordered = table.take_offsets(requested.clone()).preserve_order();
        let explained = ordered
            .explain_plan_with_options(false, exec_opts.clone())
            .await
            .unwrap();
        assert!(
            explained.contains("DirectTakeOffsetsExec"),
            "stable={stable}, got:\n{explained}"
        );
        let batches = ordered
            .execute_with_options(exec_opts.clone())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let sizes: Vec<usize> = batches.iter().map(RecordBatch::num_rows).collect();
        assert_eq!(sizes, vec![3, 3, 1]);
        let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
        assert_eq!(
            actual["idx"].as_primitive::<Int32Type>().values().as_ref(),
            &[7, 0, 7, 3, 5, 0, 7]
        );

        // Unordered duplicate offsets use DirectTakeOffsetsExec with Incremental emission.
        let unordered = table.take_offsets(requested.clone());
        let unordered_plan = unordered.create_plan(exec_opts.clone()).await.unwrap();
        assert_eq!(
            unordered_plan.properties().emission_type,
            EmissionType::Incremental
        );
        let unordered_explained = unordered
            .explain_plan_with_options(false, exec_opts.clone())
            .await
            .unwrap();
        assert!(unordered_explained.contains("DirectTakeOffsetsExec"));
        let unordered_batches = unordered
            .execute_with_options(exec_opts.clone())
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let unordered_combined =
            concat_batches(&unordered_batches[0].schema(), &unordered_batches).unwrap();
        let mut vals = unordered_combined["idx"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        vals.sort_unstable();
        assert_eq!(vals, vec![0, 0, 3, 5, 7, 7, 7]);

        // Offset + limit pagination matches fallback.
        let mut fallback_opts = exec_opts.clone();
        fallback_opts.batch_readahead = Some(1);
        let paged_direct = table
            .take_offsets(requested.clone())
            .preserve_order()
            .offset(2)
            .limit(3)
            .execute_with_options(exec_opts)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let paged_fallback = table
            .take_offsets(requested)
            .preserve_order()
            .offset(2)
            .limit(3)
            .execute_with_options(fallback_opts)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(
            concat_batches(&paged_direct[0].schema(), &paged_direct).unwrap()["idx"]
                .as_primitive::<Int32Type>()
                .values()
                .as_ref(),
            concat_batches(&paged_fallback[0].schema(), &paged_fallback).unwrap()["idx"]
                .as_primitive::<Int32Type>()
                .values()
                .as_ref()
        );

        // Empty and all-out-of-range offsets emit one empty batch.
        for empty_req in [vec![], vec![99, 100]] {
            let take = table
                .take_offsets(empty_req)
                .select(Select::columns(&["idx"]));
            assert!(
                take.explain_plan(false)
                    .await
                    .unwrap()
                    .contains("DirectTakeOffsetsExec")
            );
            let out = take
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            assert_eq!(out.len(), 1);
            assert_eq!(out[0].num_rows(), 0);
            assert_eq!(out[0].schema().field(0).name(), "idx");
        }
    }
}

#[tokio::test]
async fn test_direct_take_system_columns_and_row_offset_nullability() {
    let dir = tempdir().unwrap();
    let (table, row_ids) = create_take_table(&dir, true).await;

    let fallback_opts = QueryExecutionOptions {
        batch_readahead: Some(1),
        ..Default::default()
    };

    // `_rowoffset` only take is direct and matches fallback nullability.
    let offset_only = table
        .take_offsets(vec![4, 1, 99, 4])
        .preserve_order()
        .select(Select::columns(&[ROW_OFFSET]));
    assert!(
        offset_only
            .explain_plan(false)
            .await
            .unwrap()
            .contains("DirectTakeOffsetsExec")
    );
    let plan = offset_only.create_plan(Default::default()).await.unwrap();
    let direct_batches = offset_only
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let fallback_batches = offset_only
        .execute_with_options(fallback_opts)
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let direct = concat_batches(&direct_batches[0].schema(), &direct_batches).unwrap();
    let fallback = concat_batches(&fallback_batches[0].schema(), &fallback_batches).unwrap();
    assert_eq!(plan.schema(), direct.schema());
    assert_eq!(direct.schema(), fallback.schema());
    assert!(direct.schema().field(0).is_nullable());
    assert_eq!(
        direct[ROW_OFFSET]
            .as_primitive::<UInt64Type>()
            .values()
            .as_ref(),
        &[4, 1, 4]
    );

    // Explicit metadata keeps its requested position even when scan memory
    // bounds switch execution from direct take to the scanner.
    for selection in [
        Select::columns(&[ROW_ID, "id"]),
        Select::dynamic(&[(ROW_ID, ROW_ID), ("id", "id")]),
    ] {
        let take = table
            .take_offsets(vec![2, 0])
            .preserve_order()
            .select(selection)
            .with_row_id();
        let schema = take.output_schema().await.unwrap();
        assert_eq!(schema.field(0).name(), ROW_ID);
        assert_eq!(schema.field(1).name(), "id");
        assert!(
            take.explain_plan(false)
                .await
                .unwrap()
                .contains("DirectTakeOffsetsExec")
        );
        let direct = take
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let scanner = take
            .execute_with_options(QueryExecutionOptions {
                batch_readahead: Some(1),
                ..Default::default()
            })
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        for batch in direct.iter().chain(&scanner) {
            assert_eq!(batch.schema(), schema);
        }
        assert_eq!(
            concat_batches(&schema, &direct).unwrap(),
            concat_batches(&schema, &scanner).unwrap()
        );
    }

    // `_rowid` moves to the end on `take_row_ids` when `with_row_id()` is also set.
    let rids_rid = table
        .take_row_ids(vec![row_ids[&2], row_ids[&0]])
        .select(Select::columns(&[ROW_ID, "id"]))
        .with_row_id();
    assert!(
        rids_rid
            .explain_plan(false)
            .await
            .unwrap()
            .contains("DirectTakeRowsExec")
    );
    let rids_rid_batches = rids_rid
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        rids_rid_batches[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["id", ROW_ID]
    );

    // Explicit `_rowaddr` with `with_row_address = true` does not duplicate `_rowaddr`.
    let mut with_addr = table
        .take_offsets(vec![1])
        .select(Select::columns(&[ROW_OFFSET, ROW_ADDR, "id"]));
    with_addr.mut_query().with_row_address = true;
    assert!(
        with_addr
            .explain_plan(false)
            .await
            .unwrap()
            .contains("DirectTakeOffsetsExec")
    );
    let addr_batches = with_addr
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(
        addr_batches[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec![ROW_OFFSET, ROW_ADDR, "id"]
    );
}

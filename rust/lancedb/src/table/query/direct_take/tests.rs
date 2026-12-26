// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow::compute::concat_batches;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{
    Array, Int32Array, LargeBinaryArray, RecordBatch, RecordBatchIterator, StringArray, StructArray,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use datafusion_expr::{col, lit};
use datafusion_physical_plan::execution_plan::EmissionType;
use futures::TryStreamExt;
use lance::dataset::WriteParams;
use lance_arrow::ARROW_EXT_NAME_KEY;
use lance_arrow::json::ARROW_JSON_EXT_NAME;
use lance_core::{ROW_ADDR, ROW_ID, ROW_OFFSET};
use tempfile::tempdir;

use crate::connect;
use crate::query::{
    ColumnOrdering, ExecutableQuery, HasQuery, QueryBase, QueryExecutionOptions, QueryFilter,
    Select,
};
use crate::table::{OptimizeAction, WriteOptions};

pub mod duplicates;
pub mod fallback;
pub mod offsets;

async fn create_take_table(
    dir: &tempfile::TempDir,
    stable: bool,
) -> (crate::Table, HashMap<i32, u64>) {
    let conn = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("id", DataType::Int32, false),
            Field::new("label", DataType::Utf8, false),
            Field::new("source", DataType::Utf8, false),
        ],
        HashMap::from([("table_meta".into(), "kept".into())]),
    ));
    let make_batch = |ids: &[i32]| {
        let labels: Vec<String> = ids.iter().map(|i| format!("lbl_{i}")).collect();
        let sources: Vec<String> = ids.iter().map(|i| format!("src_{i}")).collect();
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(ids.to_vec())),
                Arc::new(StringArray::from(labels)),
                Arc::new(StringArray::from(sources)),
            ],
        )
        .unwrap()
    };
    let opts = || WriteOptions {
        lance_write_params: Some(WriteParams {
            enable_stable_row_ids: stable,
            ..Default::default()
        }),
    };
    let r1: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
        vec![Ok(make_batch(&[0, 1, 2]))],
        schema.clone(),
    ));
    let table = conn
        .create_table("items", r1)
        .write_options(opts())
        .execute()
        .await
        .unwrap();
    let r2: Box<dyn arrow_array::RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
        vec![Ok(make_batch(&[3, 4, 5]))],
        schema.clone(),
    ));
    table.add(r2).write_options(opts()).execute().await.unwrap();

    let batches = table
        .query()
        .select(Select::columns(&["id"]))
        .with_row_id()
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let combined = concat_batches(&batches[0].schema(), &batches).unwrap();
    let map = combined["id"]
        .as_primitive::<Int32Type>()
        .values()
        .iter()
        .copied()
        .zip(
            combined[ROW_ID]
                .as_primitive::<UInt64Type>()
                .values()
                .iter()
                .copied(),
        )
        .collect();
    (table, map)
}

#[rstest::rstest]
#[tokio::test]
async fn test_direct_take_preserves_table_metadata(
    #[values(false, true)] by_row_id: bool,
    #[values(false, true)] duplicate: bool,
) {
    let dir = tempdir().unwrap();
    let (table, row_ids) = create_take_table(&dir, true).await;
    let mut keys = vec![4, 1];
    if duplicate {
        keys.push(4);
    }
    let (take, name) = if by_row_id {
        (
            table.take_row_ids(keys.iter().map(|k| row_ids[k]).collect()),
            "DirectTakeRowsExec",
        )
    } else {
        (
            table
                .take_offsets(keys.into_iter().map(|k| k as u64).collect())
                .preserve_order(),
            "DirectTakeOffsetsExec",
        )
    };
    let take = take.select(Select::columns(&["label", "id"]));
    let plan = take.create_plan(Default::default()).await.unwrap();
    assert_eq!(plan.name(), name);
    assert_eq!(
        plan.schema()
            .metadata()
            .get("table_meta")
            .map(String::as_str),
        Some("kept")
    );
    let batches = take
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert!(!batches.is_empty());
    for batch in batches {
        assert_eq!(batch.schema(), plan.schema());
    }
}

#[tokio::test]
async fn test_direct_take_plan_projection_order_and_metadata_columns() {
    let dir = tempdir().unwrap();
    let (table, row_ids) = create_take_table(&dir, true).await;

    let requested = vec![row_ids[&4], row_ids[&1], u64::MAX, row_ids[&0]];
    let mut take = table
        .take_row_ids(requested)
        .select(Select::columns(&["source", "label"]))
        .with_row_id();
    take.mut_query().with_row_address = true;

    let explained = take.explain_plan(false).await.unwrap();
    assert!(
        explained.contains("DirectTakeRowsExec"),
        "expected DirectTakeRowsExec, got:\n{explained}"
    );
    assert!(!explained.contains("TakeRestoreExec"));

    let analyzed = take.analyze_plan().await.unwrap();
    assert!(analyzed.contains("DirectTakeRowsExec"));
    assert!(analyzed.contains("output_rows=3"));

    let plan = take.create_plan(Default::default()).await.unwrap();
    let batches = take
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(actual.schema(), plan.schema());
    assert_eq!(
        actual
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["source", "label", ROW_ID, ROW_ADDR]
    );
    assert_eq!(
        actual["source"]
            .as_string::<i32>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some("src_4"), Some("src_1"), Some("src_0")]
    );
    assert_eq!(
        actual["label"]
            .as_string::<i32>()
            .iter()
            .collect::<Vec<_>>(),
        vec![Some("lbl_4"), Some("lbl_1"), Some("lbl_0")]
    );
    assert_eq!(
        actual[ROW_ID]
            .as_primitive::<UInt64Type>()
            .values()
            .as_ref(),
        &[row_ids[&4], row_ids[&1], row_ids[&0]]
    );
    assert_eq!(actual[ROW_ADDR].len(), 3);
}

#[tokio::test]
async fn test_direct_take_after_delete_compaction_and_historical_checkout() {
    let dir = tempdir().unwrap();
    let (table, row_ids) = create_take_table(&dir, true).await;
    let v_before_delete = table.version().await.unwrap();

    table.delete("id = 1").await.unwrap();
    table.optimize(OptimizeAction::All).await.unwrap();

    let take = table
        .take_row_ids(vec![row_ids[&5], row_ids[&1], row_ids[&2]])
        .select(Select::columns(&["id"]));
    assert!(
        take.explain_plan(false)
            .await
            .unwrap()
            .contains("DirectTakeRowsExec")
    );
    let batches = take
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let actual = concat_batches(&batches[0].schema(), &batches).unwrap();
    assert_eq!(
        actual["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[5, 2]
    );

    // Historical snapshot still sees the row deleted in a later version.
    table.checkout(v_before_delete).await.unwrap();
    let hist_take = table
        .take_row_ids(vec![row_ids[&1], row_ids[&5]])
        .select(Select::columns(&["id"]));
    assert!(
        hist_take
            .explain_plan(false)
            .await
            .unwrap()
            .contains("DirectTakeRowsExec")
    );
    let hist_batches = hist_take
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let hist_actual = concat_batches(&hist_batches[0].schema(), &hist_batches).unwrap();
    assert_eq!(
        hist_actual["id"]
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[1, 5]
    );
}

#[tokio::test]
async fn test_direct_take_all_missing_returns_single_empty_batch() {
    let dir = tempdir().unwrap();
    let (table, _) = create_take_table(&dir, true).await;

    let take = table
        .take_row_ids(vec![u64::MAX, u64::MAX - 1])
        .select(Select::columns(&["label", "id"]));
    assert!(
        take.explain_plan(false)
            .await
            .unwrap()
            .contains("DirectTakeRowsExec")
    );
    let batches = take
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].num_rows(), 0);
    assert_eq!(
        batches[0]
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        vec!["label", "id"]
    );
}

#[tokio::test]
async fn test_direct_take_rejects_invalid_filter() {
    let dir = tempdir().unwrap();
    let (table, ids) = create_take_table(&dir, true).await;
    let take = table
        .take_row_ids(vec![ids[&1]])
        .only_if("id = 'unterminated");
    assert!(take.current_request().check_filter().is_err());

    assert!(
        take.explain_plan(false).await.is_err(),
        "explain_plan must reject invalid filter"
    );
    assert!(
        take.create_plan(Default::default()).await.is_err(),
        "create_plan must reject invalid filter"
    );
    let direct = match take.execute().await {
        Err(err) => Err(err),
        Ok(stream) => stream.try_collect::<Vec<_>>().await,
    };
    assert!(
        direct.is_err(),
        "direct execution accepted invalid filter: {direct:?}"
    );
}

#[tokio::test]
async fn test_direct_take_blob_and_json_schema_match_output() {
    // Top-level blob column falls back so advertised schema matches descriptor batch.
    let dir = tempdir().unwrap();
    let conn = connect(dir.path().to_str().unwrap())
        .execute()
        .await
        .unwrap();
    let blob_schema = Arc::new(Schema::new(vec![
        Field::new("payload", DataType::LargeBinary, false).with_metadata(HashMap::from([(
            "lance-encoding:blob".into(),
            "true".into(),
        )])),
    ]));
    let blob_batch = RecordBatch::try_new(
        blob_schema,
        vec![Arc::new(LargeBinaryArray::from(vec![b"abc".as_slice()]))],
    )
    .unwrap();
    let blob_table = conn
        .create_table("blob_v1", blob_batch)
        .write_options(WriteOptions {
            lance_write_params: Some(WriteParams {
                enable_stable_row_ids: true,
                ..Default::default()
            }),
        })
        .execute()
        .await
        .unwrap();
    let blob_take = blob_table.take_row_ids(vec![0]);
    let blob_plan = blob_take.create_plan(Default::default()).await.unwrap();
    let blob_batches = blob_take
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(blob_plan.schema(), blob_batches[0].schema());

    // Top-level and nested JSON columns fall back so advertised schema matches output.
    let json_field = Field::new("payload", DataType::Utf8, false).with_metadata(HashMap::from([(
        ARROW_EXT_NAME_KEY.into(),
        ARROW_JSON_EXT_NAME.into(),
    )]));
    let nested_fields = Fields::from(vec![json_field.clone()]);
    let json_schema = Arc::new(Schema::new(vec![
        json_field,
        Field::new("wrapped", DataType::Struct(nested_fields.clone()), false),
    ]));
    let json_arr = Arc::new(StringArray::from(vec![r#"{"a":1}"#]));
    let struct_arr = Arc::new(StructArray::new(
        nested_fields,
        vec![json_arr.clone()],
        None,
    ));
    let json_batch = RecordBatch::try_new(json_schema, vec![json_arr, struct_arr]).unwrap();
    let json_table = conn
        .create_table("json_schema", json_batch)
        .write_options(WriteOptions {
            lance_write_params: Some(WriteParams {
                enable_stable_row_ids: true,
                ..Default::default()
            }),
        })
        .execute()
        .await
        .unwrap();
    for selection in [
        Select::All,
        Select::columns(&["payload"]),
        Select::columns(&["wrapped"]),
    ] {
        let take = json_table.take_row_ids(vec![0]).select(selection);
        let plan = take.create_plan(Default::default()).await.unwrap();
        let batches = take
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(plan.schema(), batches[0].schema());
    }
}

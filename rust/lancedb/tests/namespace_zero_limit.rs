// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;

use arrow_array::{RecordBatch, record_batch};
use futures::TryStreamExt;
use lancedb::connection::NamespaceClientPushdownOperation;
use lancedb::query::{ExecutableQuery, QueryBase, Select};

#[tokio::test]
async fn namespace_plain_scan_preserves_explicit_zero_limit() {
    let root = tempfile::tempdir().unwrap();
    let properties = HashMap::from([("root".to_string(), root.path().display().to_string())]);
    let local = lancedb::connect_namespace("dir", properties.clone())
        .execute()
        .await
        .unwrap();
    let pushed = lancedb::connect_namespace("dir", properties)
        .pushdown_operation(NamespaceClientPushdownOperation::QueryTable)
        .execute()
        .await
        .unwrap();
    let local = local
        .create_table(
            "items",
            record_batch!(("id", Int32, [0, 1, 2, 3, 4, 5])).unwrap(),
        )
        .execute()
        .await
        .unwrap();
    let pushed = pushed.open_table("items").execute().await.unwrap();

    async fn count(table: &lancedb::Table, limit: Option<usize>, offset: usize) -> usize {
        let mut query = table
            .query()
            .only_if("id >= 2")
            .select(Select::columns(&["id"]))
            .offset(offset);
        if let Some(limit) = limit {
            query = query.limit(limit);
        }
        let batches = query
            .execute()
            .await
            .unwrap()
            .try_collect::<Vec<RecordBatch>>()
            .await
            .unwrap();
        batches.iter().map(RecordBatch::num_rows).sum()
    }

    assert_eq!(count(&local, None, 0).await, 4);
    assert_eq!(count(&pushed, None, 0).await, 4);
    assert_eq!(count(&local, Some(1), 1).await, 1);
    assert_eq!(count(&pushed, Some(1), 1).await, 1);
    assert_eq!(count(&local, Some(0), 0).await, 0);
    assert_eq!(count(&local, Some(0), 1).await, 0);
    assert_eq!(
        [
            count(&pushed, Some(0), 0).await,
            count(&pushed, Some(0), 1).await
        ],
        [0, 0]
    );
}

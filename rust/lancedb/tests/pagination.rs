// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use arrow_array::ArrayRef;
use lancedb::query::{ExecutableQuery, QueryBase, Select};
use lancedb::{Connection, Table};

// --8<-- [start:read_ids]
use arrow_array::{Int32Array, RecordBatch};

fn batch_ids(batches: &[RecordBatch]) -> Vec<i32> {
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
// --8<-- [end:read_ids]

async fn ordered_pages(table: &Table) -> lancedb::Result<Vec<Vec<i32>>> {
    // --8<-- [start:ordered]
    use lancedb::query::{ColumnOrdering, ExecutableQuery, QueryBase, Select};

    let mut token = None;
    let mut pages = Vec::new();
    loop {
        let mut query = table
            .query()
            .only_if("tenant = 7")
            .order_by(Some(vec![ColumnOrdering::asc_nulls_last("score".into())]))
            .select(Select::columns(&["id"]))
            .paginate(2)
            .max_results(3);
        if let Some(previous) = token {
            query = query.page_token(previous);
        }
        let page = query.execute_page().await?;
        pages.push(batch_ids(&page.batches));
        token = page.next_page_token;
        if token.is_none() {
            break;
        }
    }
    // --8<-- [end:ordered]
    Ok(pages)
}

async fn check_pagination(db: &Connection) -> lancedb::Result<()> {
    let name = format!("pagination_{}", uuid::Uuid::new_v4().simple());
    let data = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
        ),
        (
            "tenant",
            Arc::new(Int32Array::from(vec![8, 7, 7, 7, 7])) as ArrayRef,
        ),
        (
            "score",
            Arc::new(Int32Array::from(vec![
                Some(1),
                Some(20),
                Some(10),
                None,
                Some(20),
            ])) as ArrayRef,
        ),
    ])?;
    let table = db.create_table(&name, data).execute().await?;
    let pages = async {
        let first_scan = table
            .query()
            .select(Select::columns(&["id"]))
            .paginate(2)
            .execute_page()
            .await?;
        assert_eq!(batch_ids(&first_scan.batches), [1, 2]);
        let token = first_scan
            .next_page_token
            .expect("two of five rows must have a continuation token");
        let scan = table
            .query()
            .select(Select::columns(&["id"]))
            .paginate(3)
            .page_token(token)
            .execute_page()
            .await?;
        let ordered = ordered_pages(&table).await?;
        let capped = table
            .query()
            .only_if("tenant = 7")
            .select(Select::columns(&["id"]))
            .paginate(10)
            .max_results(1)
            .execute_page()
            .await?;
        Ok::<_, lancedb::Error>((scan, ordered, capped))
    }
    .await;
    db.drop_table(&name, &[]).await?;
    let (scan, ordered, capped) = pages?;
    assert_eq!(batch_ids(&scan.batches), [3, 4, 5]);
    assert!(!scan.has_more());
    assert_eq!(ordered, [vec![3, 2], vec![5]]);
    assert_eq!(batch_ids(&capped.batches), [2]);
    assert!(!capped.has_more());
    Ok(())
}

#[tokio::test]
async fn embedded_cursor_conformance() -> lancedb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await?;
    check_pagination(&db).await
}

#[cfg(feature = "remote")]
#[tokio::test]
#[ignore = "requires an isolated Sophon server on LANCEDB_PAGINATION_TEST_PORT"]
async fn enterprise_cursor_conformance() -> lancedb::Result<()> {
    let port: u16 = std::env::var("LANCEDB_PAGINATION_TEST_PORT")
        .unwrap()
        .parse()
        .unwrap();
    let db = lancedb::connect("db://dev")
        .api_key("sk_localtest")
        .region("us-east-1")
        .host_override(&format!("http://127.0.0.1:{port}"))
        .execute()
        .await?;
    check_pagination(&db).await
}

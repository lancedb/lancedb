// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use arrow_array::{ArrayRef, FixedSizeListArray, types::Float32Type};
use lancedb::query::{ExecutableQuery, PaginationError, QueryBase, Select};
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

fn vector_batch(rows: &[(i32, i32, f32)]) -> lancedb::Result<RecordBatch> {
    let ids = Int32Array::from_iter_values(rows.iter().map(|row| row.0));
    let tenants = Int32Array::from_iter_values(rows.iter().map(|row| row.1));
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        rows.iter().map(|row| Some([Some(row.2), Some(0.0)])),
        2,
    );
    Ok(RecordBatch::try_from_iter([
        ("id", Arc::new(ids) as ArrayRef),
        ("tenant", Arc::new(tenants) as ArrayRef),
        ("vector", Arc::new(vectors) as ArrayRef),
    ])?)
}

async fn check_flat_vector_pagination(db: &Connection) -> lancedb::Result<()> {
    let name = format!("vector_pagination_{}", uuid::Uuid::new_v4().simple());
    let mut rows = vec![
        (99, 8, 0.0),
        (80, 7, 2.0),
        (90, 7, 1.0),
        (20, 7, -2.0),
        (70, 7, 4.0),
        (60, 7, 3.0),
    ];
    rows.extend((5..=11).map(|id| (id, 7, id as f32)));
    let table = db
        .create_table(&name, vector_batch(&rows)?)
        .execute()
        .await?;
    let result = async {
        // --8<-- [start:flat_vector]
        use lancedb::DistanceType;
        use lancedb::query::{ExecutableQuery, QueryBase, Select};

        let vector_query = |vector: &[f32]| -> lancedb::Result<_> {
            Ok(table
                .query()
                .nearest_to(vector)?
                .column("vector")
                .distance_type(DistanceType::L2)
                .bypass_vector_index()
                .only_if("tenant = 7"))
        };
        let query_vector = [0.0_f32, 0.0];
        let first = vector_query(&query_vector)?
            .select(Select::columns(&["id"]))
            .paginate(2)
            .execute_page()
            .await?;
        // --8<-- [end:flat_vector]
        assert_eq!(batch_ids(&first.batches), [90, 80]);
        let token = first.next_page_token.expect("ten rows remain");

        table.add(vector_batch(&[(77, 7, 2.5)])?).execute().await?;
        let fresh = vector_query(&query_vector)?
            .select(Select::columns(&["id"]))
            .paginate(10)
            .max_results(4)
            .execute_page()
            .await?;
        assert_eq!(batch_ids(&fresh.batches), [90, 80, 20, 77]);
        assert!(!fresh.has_more());

        let mismatch = vector_query(&[1.0, 0.0])?
            .paginate(10)
            .page_token(token.clone())
            .execute_page()
            .await
            .unwrap_err();
        assert!(matches!(
            mismatch.pagination_error(),
            Some(PaginationError::QueryMismatch { .. })
        ));
        let unsupported = vector_query(&query_vector)?
            .postfilter()
            .paginate(2)
            .execute_page()
            .await
            .unwrap_err();
        assert!(matches!(
            unsupported.pagination_error(),
            Some(PaginationError::Unsupported { .. })
        ));

        let last = vector_query(&query_vector)?
            .select(Select::columns(&["id", "tenant"]))
            .paginate(10)
            .page_token(token)
            .execute_page()
            .await?;
        assert_eq!(
            batch_ids(&last.batches),
            [20, 60, 70, 5, 6, 7, 8, 9, 10, 11]
        );
        assert!(
            last.batches[0]
                .schema()
                .column_with_name("tenant")
                .is_some()
        );
        assert!(last.next_page_token.is_none());
        Ok(())
    }
    .await;
    db.drop_table(&name, &[]).await?;
    result
}

#[tokio::test]
async fn embedded_cursor_conformance() -> lancedb::Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let db = lancedb::connect(dir.path().to_str().unwrap())
        .execute()
        .await?;
    check_pagination(&db).await?;
    check_flat_vector_pagination(&db).await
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
    check_pagination(&db).await?;
    check_flat_vector_pagination(&db).await
}

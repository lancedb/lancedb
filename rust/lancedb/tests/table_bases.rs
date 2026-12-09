// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use lance::dataset::{WriteMode, WriteParams};
use lancedb::{BasePath, Error, Result, connect, connect_namespace, table::WriteOptions};
use tempfile::tempdir;
use url::Url;

fn empty_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]))
}

fn file_uri(path: &std::path::Path) -> String {
    Url::from_file_path(path)
        .unwrap_or_else(|_| panic!("not an absolute path: {}", path.display()))
        .to_string()
}

#[tokio::test]
async fn test_list_bases_follows_the_checked_out_version() -> Result<()> {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().join("db").to_str().unwrap())
        .execute()
        .await?;
    let table = db.create_empty_table("t", empty_schema()).execute().await?;
    let media = tmp.path().join("media");
    let parent = tmp.path().join("parent");
    std::fs::create_dir_all(&media).unwrap();
    std::fs::create_dir_all(&parent).unwrap();

    let initial_version = table.version().await?;
    assert!(table.list_bases().await?.is_empty());
    table
        .add_bases(vec![
            BasePath::new(0, file_uri(&media), Some("media".into()), false),
            BasePath::new(0, file_uri(&parent), Some("parent".into()), true),
        ])
        .await?;
    let mut bases = table.list_bases().await?;
    bases.sort_unstable_by_key(|base| base.id);
    assert_eq!(bases.len(), 2);
    assert!(bases.iter().all(|base| base.id != 0));
    assert_ne!(bases[0].id, bases[1].id);
    for (path, name, is_root) in [(&media, "media", false), (&parent, "parent", true)] {
        let base = bases
            .iter()
            .find(|base| base.path == file_uri(path))
            .unwrap();
        assert_eq!(base.name.as_deref(), Some(name));
        assert_eq!(base.is_dataset_root, is_root);
    }

    table.checkout(initial_version).await?;
    assert!(table.list_bases().await?.is_empty());
    table.checkout_latest().await?;
    let mut latest_bases = table.list_bases().await?;
    latest_bases.sort_unstable_by_key(|base| base.id);
    for (latest, original) in latest_bases.iter().zip(&bases) {
        assert_eq!(latest.id, original.id);
        assert_eq!(latest.path, original.path);
    }
    assert_eq!(latest_bases.len(), bases.len());
    Ok(())
}

#[tokio::test]
async fn test_add_bases_accepts_two_unnamed_paths() -> Result<()> {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().join("db").to_str().unwrap())
        .execute()
        .await?;
    let table = db.create_empty_table("t", empty_schema()).execute().await?;
    let media = tmp.path().join("media");
    let other = tmp.path().join("other");
    std::fs::create_dir_all(&media).unwrap();
    std::fs::create_dir_all(&other).unwrap();
    table
        .add_bases(vec![
            BasePath::new(0, file_uri(&media), None, false),
            BasePath::new(0, file_uri(&other), None, false),
        ])
        .await
}

#[tokio::test]
async fn test_add_bases_rejects_empty_path_without_committing() -> Result<()> {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().join("db").to_str().unwrap())
        .execute()
        .await?;
    let table = db.create_empty_table("t", empty_schema()).execute().await?;
    let initial_version = table.version().await?;
    let media = tmp.path().join("media");
    std::fs::create_dir(&media).unwrap();

    let error = table
        .add_bases(vec![
            BasePath::new(0, file_uri(&media), Some("media".into()), false),
            BasePath::new(0, String::new(), None, false),
        ])
        .await
        .unwrap_err();
    assert!(matches!(
        error,
        Error::InvalidInput { message } if message.contains("path must not be empty")
    ));

    let reopened = db.open_table("t").execute().await?;
    assert_eq!(reopened.version().await?, initial_version);
    let dataset = reopened.dataset().unwrap().get().await?;
    assert!(dataset.manifest().base_paths.is_empty());
    Ok(())
}

#[tokio::test]
async fn test_add_bases_write_and_read_through_registered_base() -> Result<()> {
    let tmp = tempdir().unwrap();
    let db = connect(tmp.path().join("db").to_str().unwrap())
        .execute()
        .await?;
    let table = db.create_empty_table("t", empty_schema()).execute().await?;
    let media = tmp.path().join("media");
    std::fs::create_dir_all(&media).unwrap();
    let media_uri = file_uri(&media);
    table
        .add_bases(vec![BasePath::new(0, media_uri.clone(), None, false)])
        .await?;

    let batch = RecordBatch::try_new(
        empty_schema(),
        vec![Arc::new(Int64Array::from(vec![1, 2, 3]))],
    )
    .unwrap();
    table
        .add(batch)
        .write_options(WriteOptions {
            lance_write_params: Some(WriteParams {
                mode: WriteMode::Append,
                target_base_names_or_paths: Some(vec![media_uri.clone()]),
                ..Default::default()
            }),
        })
        .execute()
        .await?;

    assert_eq!(table.count_rows(None).await?, 3);

    let dataset = table.dataset().unwrap().get().await?;
    let registered = dataset
        .manifest()
        .base_paths
        .values()
        .find(|base| base.path == media_uri)
        .expect("registered base");
    assert_ne!(registered.id, 0);
    assert!(registered.name.is_none());
    assert!(
        dataset.get_fragments().iter().any(|fragment| {
            fragment
                .metadata()
                .files
                .iter()
                .any(|file| file.base_id == Some(registered.id))
        }),
        "written fragment should reference the registered base"
    );
    assert!(
        std::fs::read_dir(&media)
            .unwrap()
            .filter_map(|entry| entry.ok())
            .any(|entry| entry.path().extension().is_some_and(|ext| ext == "lance")),
        "data file should land under the registered base"
    );
    Ok(())
}

#[tokio::test]
async fn test_memory_add_bases_accepts_a_file_uri() -> Result<()> {
    let tmp = tempdir().unwrap();
    let db = connect("memory://").execute().await?;
    let table = db.create_empty_table("t", empty_schema()).execute().await?;
    let media = tmp.path().join("media");
    std::fs::create_dir_all(&media).unwrap();
    table
        .add_bases(vec![BasePath::new(0, file_uri(&media), None, false)])
        .await
}

#[tokio::test]
async fn test_namespace_add_bases_accepts_a_file_uri() -> Result<()> {
    let tmp = tempdir().unwrap();
    let mut properties = std::collections::HashMap::new();
    properties.insert("root".to_string(), tmp.path().to_str().unwrap().to_string());
    let db = connect_namespace("dir", properties).execute().await?;
    let table = db.create_empty_table("t", empty_schema()).execute().await?;
    let media = tmp.path().join("media");
    std::fs::create_dir_all(&media).unwrap();
    table
        .add_bases(vec![BasePath::new(0, file_uri(&media), None, false)])
        .await
}

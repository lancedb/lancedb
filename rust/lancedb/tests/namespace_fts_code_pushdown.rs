// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lancedb::connection::NamespaceClientPushdownOperation;
use lancedb::index::Index;
use lancedb::index::scalar::{FtsIndexBuilder, FullTextSearchQuery, PhraseQuery};
use lancedb::query::{ExecutableQuery, QueryBase};
use lancedb::{Error, Table};

fn sample_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("text", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec![
                "foo123 bar_baz running the api2endpoint",
                "bar456 Alpha beta running",
                "running quickly",
                "unrelated document",
            ])),
        ],
    )
    .unwrap()
}

async fn connect_pair() -> (lancedb::Connection, lancedb::Connection, tempfile::TempDir) {
    let root = tempfile::tempdir().unwrap();
    let properties = HashMap::from([("root".to_string(), root.path().display().to_string())]);
    let embedded = lancedb::connect_namespace("dir", properties.clone())
        .execute()
        .await
        .unwrap();
    let pushed = lancedb::connect_namespace("dir", properties)
        .pushdown_operation(NamespaceClientPushdownOperation::CreateTableIndex)
        .execute()
        .await
        .unwrap();
    (embedded, pushed, root)
}

async fn fts_ids(table: &Table, query: FullTextSearchQuery) -> Vec<i32> {
    let batches = table
        .query()
        .full_text_search(query)
        .execute()
        .await
        .unwrap()
        .try_collect::<Vec<RecordBatch>>()
        .await
        .unwrap();
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column_by_name("id")
                .unwrap()
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied()
        })
        .collect();
    ids.sort_unstable();
    ids
}

async fn create_pair(
    embedded: &lancedb::Connection,
    pushed: &lancedb::Connection,
    name: &str,
) -> (Table, Table) {
    let embedded_name = format!("{name}_embedded");
    let pushed_name = format!("{name}_pushed");
    let embedded_table = embedded
        .create_table(&embedded_name, sample_batch())
        .execute()
        .await
        .unwrap();
    let pushed_table = pushed
        .create_table(&pushed_name, sample_batch())
        .execute()
        .await
        .unwrap();
    (embedded_table, pushed_table)
}

#[tokio::test]
async fn namespace_pushdown_fts_code_matches_embedded() {
    let (embedded, pushed, _root) = connect_pair().await;

    let cases: Vec<(&str, bool, FtsIndexBuilder)> = vec![
        (
            "analyzer_code",
            false,
            FtsIndexBuilder::default().analyzer("code").unwrap(),
        ),
        (
            "base_tokenizer_code",
            true,
            FtsIndexBuilder::default().base_tokenizer("code".to_string()),
        ),
        ("builder_code", false, FtsIndexBuilder::code()),
    ];

    for (name, use_async, config) in cases {
        let (embedded_table, pushed_table) = create_pair(&embedded, &pushed, name).await;
        let index_name = format!("{name}_idx");
        let version_before = pushed_table.version().await.unwrap();

        embedded_table
            .create_index(&["text"], Index::FTS(config.clone()))
            .name(index_name.clone())
            .execute()
            .await
            .unwrap();

        let builder = pushed_table
            .create_index(&["text"], Index::FTS(config))
            .name(index_name.clone());
        if use_async {
            builder.execute_async().await.unwrap().wait().await.unwrap();
        } else {
            builder.execute().await.unwrap();
        }

        let version_after = pushed_table.version().await.unwrap();
        assert!(
            version_after > version_before,
            "{name}: version must advance"
        );

        let embedded_indices: Vec<_> = embedded_table
            .list_indices()
            .await
            .unwrap()
            .into_iter()
            .map(|idx| (idx.name, idx.index_type, idx.columns, idx.index_details))
            .collect();
        let pushed_indices: Vec<_> = pushed_table
            .list_indices()
            .await
            .unwrap()
            .into_iter()
            .map(|idx| (idx.name, idx.index_type, idx.columns, idx.index_details))
            .collect();
        assert!(
            embedded_indices
                .iter()
                .all(|(_, _, _, details)| details.is_some()),
            "{name}: expected index_details"
        );
        assert_eq!(pushed_indices, embedded_indices, "{name}: list_indices");

        let embedded_stats = embedded_table
            .index_stats(&index_name)
            .await
            .unwrap()
            .unwrap();
        let pushed_stats = pushed_table
            .index_stats(&index_name)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            pushed_stats.index_type, embedded_stats.index_type,
            "{name}: index_type"
        );
        assert_eq!(
            pushed_stats.num_indexed_rows, embedded_stats.num_indexed_rows,
            "{name}: num_indexed_rows"
        );

        for (term, expected) in [
            ("bar_baz", vec![1]), // code tokenizer preserves underscores
            ("baz", vec![]),      // simple would split bar_baz into bar and baz
            ("foo123", vec![1]),  // alphanumeric identifier kept intact (split_identifiers = false)
            ("the", vec![1]),     // remove_stop_words = false
            ("running", vec![1, 2, 3]),
            ("run", vec![]), // stem = false
        ] {
            let embedded_ids =
                fts_ids(&embedded_table, FullTextSearchQuery::new(term.to_string())).await;
            let pushed_ids =
                fts_ids(&pushed_table, FullTextSearchQuery::new(term.to_string())).await;
            assert_eq!(embedded_ids, expected, "{name} embedded term={term}");
            assert_eq!(pushed_ids, embedded_ids, "{name} pushed term={term}");
        }
    }
}

#[tokio::test]
async fn namespace_pushdown_fts_code_honors_supported_overrides() {
    let (embedded, pushed, _root) = connect_pair().await;
    let (embedded_table, pushed_table) = create_pair(&embedded, &pushed, "code_overrides").await;

    let config = FtsIndexBuilder::default()
        .base_tokenizer("code".to_string())
        .stem(true)
        .with_position(true)
        .lower_case(false);

    embedded_table
        .create_index(&["text"], Index::FTS(config.clone()))
        .name("override_idx".to_string())
        .execute()
        .await
        .unwrap();
    pushed_table
        .create_index(&["text"], Index::FTS(config))
        .name("override_idx".to_string())
        .execute()
        .await
        .unwrap();

    let embedded_indices: Vec<_> = embedded_table
        .list_indices()
        .await
        .unwrap()
        .into_iter()
        .map(|idx| (idx.name, idx.index_type, idx.columns, idx.index_details))
        .collect();
    let pushed_indices: Vec<_> = pushed_table
        .list_indices()
        .await
        .unwrap()
        .into_iter()
        .map(|idx| (idx.name, idx.index_type, idx.columns, idx.index_details))
        .collect();
    assert!(
        embedded_indices
            .iter()
            .all(|(_, _, _, details)| details.is_some()),
        "override_idx: expected index_details"
    );
    assert_eq!(
        pushed_indices, embedded_indices,
        "override_idx: list_indices"
    );

    for (term, expected) in [
        ("run", vec![1, 2, 3]), // stem = true
        ("Alpha", vec![2]),     // lower_case = false
        ("alpha", vec![]),      // lower_case = false
    ] {
        let embedded_ids =
            fts_ids(&embedded_table, FullTextSearchQuery::new(term.to_string())).await;
        let pushed_ids = fts_ids(&pushed_table, FullTextSearchQuery::new(term.to_string())).await;
        assert_eq!(embedded_ids, expected, "embedded term={term}");
        assert_eq!(pushed_ids, embedded_ids, "pushed term={term}");
    }

    let phrase = PhraseQuery::new("Alpha beta".to_string());
    let embedded_ids = fts_ids(
        &embedded_table,
        FullTextSearchQuery::new_query(phrase.clone().into()),
    )
    .await;
    let pushed_ids = fts_ids(&pushed_table, FullTextSearchQuery::new_query(phrase.into())).await;
    assert_eq!(embedded_ids, vec![2], "embedded phrase");
    assert_eq!(pushed_ids, embedded_ids, "pushed phrase");
}

#[tokio::test]
async fn namespace_pushdown_fts_code_accepts_inert_false_flags_and_matches_embedded() {
    let (embedded, pushed, _root) = connect_pair().await;
    let (embedded_table, pushed_table) =
        create_pair(&embedded, &pushed, "code_inert_false_flags").await;
    let version_before = pushed_table.version().await.unwrap();

    let config = FtsIndexBuilder::default()
        .base_tokenizer("code".to_string())
        .split_on_numerics(false)
        .preserve_original(false);

    embedded_table
        .create_index(&["text"], Index::FTS(config.clone()))
        .name("inert_flags_idx".to_string())
        .execute()
        .await
        .unwrap();
    pushed_table
        .create_index(&["text"], Index::FTS(config))
        .name("inert_flags_idx".to_string())
        .execute()
        .await
        .unwrap();

    assert!(
        pushed_table.version().await.unwrap() > version_before,
        "version must advance"
    );

    // Compare name/type/columns rather than index_details: the server stores
    // code's true/true defaults while Embedded stores false/false, and both
    // flags are inert when split_identifiers is false.
    let embedded_indices: Vec<_> = embedded_table
        .list_indices()
        .await
        .unwrap()
        .into_iter()
        .map(|idx| (idx.name, idx.index_type, idx.columns))
        .collect();
    let pushed_indices: Vec<_> = pushed_table
        .list_indices()
        .await
        .unwrap()
        .into_iter()
        .map(|idx| (idx.name, idx.index_type, idx.columns))
        .collect();
    assert_eq!(pushed_indices, embedded_indices, "list_indices");

    let embedded_stats = embedded_table
        .index_stats("inert_flags_idx")
        .await
        .unwrap()
        .unwrap();
    let pushed_stats = pushed_table
        .index_stats("inert_flags_idx")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        pushed_stats.index_type, embedded_stats.index_type,
        "index_type"
    );
    assert_eq!(
        pushed_stats.num_indexed_rows, embedded_stats.num_indexed_rows,
        "num_indexed_rows"
    );

    for (term, expected) in [
        ("bar_baz", vec![1]),
        ("baz", vec![]),
        ("foo123", vec![1]),
        ("the", vec![1]),
        ("running", vec![1, 2, 3]),
        ("run", vec![]),
    ] {
        let embedded_ids =
            fts_ids(&embedded_table, FullTextSearchQuery::new(term.to_string())).await;
        let pushed_ids = fts_ids(&pushed_table, FullTextSearchQuery::new(term.to_string())).await;
        assert_eq!(embedded_ids, expected, "embedded term={term}");
        assert_eq!(pushed_ids, embedded_ids, "pushed term={term}");
    }
}

#[tokio::test]
async fn namespace_pushdown_fts_code_rejects_split_on_numerics_false() {
    let (_embedded, pushed, _root) = connect_pair().await;
    let table = pushed
        .create_table("reject_split_on_numerics_false", sample_batch())
        .execute()
        .await
        .unwrap();
    let version = table.version().await.unwrap();

    let err = table
        .create_index(
            &["text"],
            Index::FTS(
                FtsIndexBuilder::default()
                    .base_tokenizer("code".to_string())
                    .split_on_numerics(false),
            ),
        )
        .execute()
        .await
        .unwrap_err();
    match err {
        Error::NotSupported { message } => {
            assert!(
                message.contains("split_on_numerics"),
                "expected 'split_on_numerics' in '{message}'"
            );
        }
        other => panic!("expected NotSupported, got {other:?}"),
    }
    assert_eq!(table.version().await.unwrap(), version, "version");
    assert!(table.list_indices().await.unwrap().is_empty(), "indices");
}

#[tokio::test]
async fn namespace_pushdown_fts_rejects_unsupported_code_and_simple_options() {
    let (_embedded, pushed, _root) = connect_pair().await;
    let table = pushed
        .create_table("unsupported_opts", sample_batch())
        .execute()
        .await
        .unwrap();
    let version = table.version().await.unwrap();

    let rejected: Vec<(&str, FtsIndexBuilder, &str)> = vec![
        (
            "code preserve_original=false",
            FtsIndexBuilder::default()
                .base_tokenizer("code".to_string())
                .preserve_original(false),
            "preserve_original",
        ),
        (
            "code split_identifiers=true",
            FtsIndexBuilder::default()
                .base_tokenizer("code".to_string())
                .split_identifiers(true),
            "split_identifiers",
        ),
        (
            "code index_operators=true",
            FtsIndexBuilder::default()
                .base_tokenizer("code".to_string())
                .index_operators(true),
            "index_operators",
        ),
        (
            "code max_token_length=None",
            FtsIndexBuilder::default()
                .base_tokenizer("code".to_string())
                .max_token_length(None),
            "unlimited max_token_length",
        ),
        (
            "code block_size=256",
            FtsIndexBuilder::default()
                .base_tokenizer("code".to_string())
                .block_size(256)
                .unwrap(),
            "block_size",
        ),
        (
            "simple split_on_numerics=true",
            FtsIndexBuilder::default()
                .base_tokenizer("simple".to_string())
                .split_on_numerics(true),
            "split_on_numerics",
        ),
        (
            "ngram min_ngram_length=2",
            FtsIndexBuilder::default()
                .base_tokenizer("ngram".to_string())
                .ngram_min_length(2),
            "min_ngram_length",
        ),
    ];

    let mut failures = Vec::new();
    for (label, config, expected_fragment) in rejected {
        match table
            .create_index(&["text"], Index::FTS(config))
            .execute()
            .await
        {
            Err(Error::NotSupported { message }) => {
                if !message.contains(expected_fragment) {
                    failures.push(format!(
                        "{label}: expected '{expected_fragment}' in '{message}'"
                    ));
                }
            }
            Err(other) => failures.push(format!("{label}: expected NotSupported, got {other:?}")),
            Ok(_) => failures.push(format!("{label}: expected NotSupported, got Ok")),
        }
        let current_version = table.version().await.unwrap();
        if current_version != version {
            failures.push(format!(
                "{label}: version changed from {version} to {current_version}"
            ));
        }
        if !table.list_indices().await.unwrap().is_empty() {
            failures.push(format!("{label}: unexpected index created"));
        }
    }
    assert!(
        failures.is_empty(),
        "rejected option mismatches:\n{}",
        failures.join("\n")
    );

    // Default ngram tokenizer matches its own defaults and succeeds.
    table
        .create_index(
            &["text"],
            Index::FTS(FtsIndexBuilder::default().base_tokenizer("ngram".to_string())),
        )
        .name("ngram_idx".to_string())
        .execute()
        .await
        .unwrap();
    assert!(table.version().await.unwrap() > version);
    assert_eq!(table.list_indices().await.unwrap().len(), 1);
}

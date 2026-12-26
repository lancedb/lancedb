// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashSet;

use lance::Dataset;
use lance::index::DatasetIndexExt;
use lance::index::scalar::{fetch_index_details, load_segment_params};
use lance_index::IndexCriteria;
use lance_index::pbold::InvertedIndexDetails;
use lance_index::scalar::inverted::is_inverted_details_type;
use lance_index::scalar::inverted::query::FtsQuery;
use lance_index::scalar::inverted::tokenizer::{
    DocumentGranularity, LANCE_LANGUAGE_MODEL_HOME_ENV_KEY,
};

use crate::Result;
use crate::index::tokenizer_model::Model;
use crate::utils::{public_fts_field_path_by_id, resolve_lance_fts_field_path};

// A reader may open an index created on a different machine.
pub(super) async fn prepare(dataset: &Dataset, query: &FtsQuery) -> Result<()> {
    if std::env::var_os(LANCE_LANGUAGE_MODEL_HOME_ENV_KEY).is_some() {
        return Ok(());
    }
    let mut seen = HashSet::new();
    let indices = dataset.load_indices().await?;
    for index in indices.iter() {
        let [field] = index.keyed_fields() else {
            continue;
        };
        if index
            .index_details
            .as_ref()
            .is_some_and(|d| !is_inverted_details_type(&d.type_url))
            || !seen.insert(&index.name)
        {
            continue;
        }
        let Ok(column) = public_fts_field_path_by_id(dataset.schema(), *field) else {
            continue;
        };
        let matches_column = |name: Option<&str>| {
            name.is_none_or(|name| {
                name == column
                    || resolve_lance_fts_field_path(dataset.schema(), name)
                        .is_ok_and(|f| f.canonical_path == column)
            })
        };
        if !targets(query, &|name, _| matches_column(name)) {
            continue;
        }
        let details = fetch_index_details(dataset, &column, index).await?;
        if !is_inverted_details_type(&details.type_url) {
            continue;
        }
        let details =
            details
                .to_msg::<InvertedIndexDetails>()
                .map_err(|err| crate::Error::Runtime {
                    message: format!("Invalid FTS index details for '{}': {err}", index.name),
                })?;
        let model = match details.base_tokenizer.as_deref() {
            Some(name) => Model::for_name(name),
            // Older manifests store the tokenizer options only in the index file.
            None => Model::for_params(&load_segment_params(dataset, index).await?)?,
        };
        let Some(model) = model else { continue };
        let granularity = DocumentGranularity::try_from(details.document_granularity)?;
        if !targets(query, &|name, requested| {
            matches_column(name)
                && requested.is_none_or(|g| g == granularity)
                && (name.is_some() || granularity == DocumentGranularity::Row)
        }) {
            continue;
        }
        // Several named indexes can cover the same column. Follow the scanner's
        // choice before installing a dictionary for this index.
        let selected = dataset
            .load_scalar_index(
                IndexCriteria::default()
                    .for_column(&column)
                    .supports_fts()
                    .with_fts_document_granularity(granularity),
            )
            .await?;
        if selected.is_some_and(|selected| selected.name == index.name) {
            model.ensure_async().await?;
        }
    }
    Ok(())
}

pub fn targets(
    query: &FtsQuery,
    matches: &impl Fn(Option<&str>, Option<DocumentGranularity>) -> bool,
) -> bool {
    match query {
        FtsQuery::Match(q) => matches(q.column.as_deref(), q.document_granularity),
        FtsQuery::Phrase(q) => matches(q.column.as_deref(), q.document_granularity),
        FtsQuery::MultiMatch(q) => q
            .match_queries
            .iter()
            .any(|q| matches(q.column.as_deref(), q.document_granularity)),
        FtsQuery::CombinedFields(q) => q
            .column_names()
            .any(|c| matches(Some(c), Some(DocumentGranularity::Row))),
        FtsQuery::Boost(q) => targets(&q.positive, matches) || targets(&q.negative, matches),
        FtsQuery::Boolean(q) => q
            .must
            .iter()
            .chain(&q.should)
            .chain(&q.must_not)
            .any(|q| targets(q, matches)),
    }
}

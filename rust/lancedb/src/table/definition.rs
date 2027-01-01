// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use arrow_schema::SchemaRef;
use serde::{Deserialize, Serialize};

use crate::embeddings::EmbeddingDefinition;
use crate::error::{Error, Result};

pub(super) const COLUMN_DEFINITIONS_META_KEY: &str = "lancedb::column_definitions";

/// Defines the type of column
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ColumnKind {
    /// Columns populated by data from the user (this is the most common case)
    Physical,
    /// Columns populated by applying an embedding function to the input
    Embedding(EmbeddingDefinition),
}

/// Defines a column in a table
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ColumnDefinition {
    /// The source of the column data
    pub kind: ColumnKind,
}

#[derive(Debug, Clone)]
pub struct TableDefinition {
    pub column_definitions: Vec<ColumnDefinition>,
    pub schema: SchemaRef,
}

impl TableDefinition {
    pub fn new(schema: SchemaRef, column_definitions: Vec<ColumnDefinition>) -> Self {
        Self {
            column_definitions,
            schema,
        }
    }

    pub fn new_from_schema(schema: SchemaRef) -> Self {
        let column_definitions = schema
            .fields()
            .iter()
            .map(|_| ColumnDefinition {
                kind: ColumnKind::Physical,
            })
            .collect();
        Self::new(schema, column_definitions)
    }

    pub fn try_from_rich_schema(schema: SchemaRef) -> Result<Self> {
        let column_definitions = schema.metadata.get(COLUMN_DEFINITIONS_META_KEY);
        if let Some(column_definitions) = column_definitions {
            let column_definitions: Vec<ColumnDefinition> =
                serde_json::from_str(column_definitions).map_err(|e| Error::Runtime {
                    message: format!("Failed to deserialize column definitions: {}", e),
                })?;
            Ok(Self::new(schema, column_definitions))
        } else {
            let column_definitions = schema
                .fields()
                .iter()
                .map(|_| ColumnDefinition {
                    kind: ColumnKind::Physical,
                })
                .collect();
            Ok(Self::new(schema, column_definitions))
        }
    }

    pub fn into_rich_schema(self) -> SchemaRef {
        // We have full control over the structure of column definitions.  This should
        // not fail, except for a bug
        let lancedb_metadata = serde_json::to_string(&self.column_definitions).unwrap();
        let mut schema_with_metadata = (*self.schema).clone();
        schema_with_metadata
            .metadata
            .insert(COLUMN_DEFINITIONS_META_KEY.to_string(), lancedb_metadata);
        Arc::new(schema_with_metadata)
    }
}

/// The source and vector columns of an embedding, by their top-level names.
#[derive(Debug, Deserialize)]
pub(super) struct EmbeddingColumns {
    #[serde(alias = "sourceColumn")]
    pub source_column: String,
    #[serde(alias = "vectorColumn", alias = "dest_column", alias = "destColumn")]
    pub vector_column: String,
}

/// The columns of every embedding that the schema metadata defines, whichever
/// SDK stored it. Does not load the embedding functions.
pub(super) fn embedding_columns(schema: &SchemaRef) -> Result<Vec<EmbeddingColumns>> {
    let mut embeddings = match schema.metadata.get("embedding_functions") {
        Some(raw) => parse_embedding_functions(raw).map_err(|error| Error::InvalidInput {
            message: format!("Invalid embedding_functions metadata: {error}"),
        })?,
        None => Vec::new(),
    };
    let definition = TableDefinition::try_from_rich_schema(schema.clone())?;
    embeddings.extend(
        definition
            .column_definitions
            .into_iter()
            .filter_map(|column| {
                let ColumnKind::Embedding(embedding) = column.kind else {
                    return None;
                };
                Some(EmbeddingColumns {
                    vector_column: embedding.dest_name(),
                    source_column: embedding.source_column,
                })
            }),
    );
    Ok(embeddings)
}

fn parse_embedding_functions(raw: &str) -> serde_json::Result<Vec<EmbeddingColumns>> {
    match serde_json::from_str(raw)? {
        // Old Python tables can store an empty object for no embeddings.
        serde_json::Value::Object(entries) if entries.is_empty() => Ok(Vec::new()),
        entries => serde_json::from_value(entries),
    }
}

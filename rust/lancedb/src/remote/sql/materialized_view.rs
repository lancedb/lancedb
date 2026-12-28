// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::Arc;

use futures::TryStreamExt;

use super::receipt::ReceiptRow;
use super::{SqlClient, SqlSubmission, objects::description};
use crate::database::ExecuteQueryRequest;
use crate::error::{Error, Result};
use crate::listing::{ListingOptions, ListingPage};
use crate::materialized_view::{MaterializedViewDefinition, MaterializedViewInfo};
use crate::sql::Query;
use crate::utils::{validate_namespace, validate_table_name};

pub(in crate::remote) fn quote_identifier(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[derive(serde::Deserialize)]
pub struct MaterializedViewMetadata {
    query: String,
}

pub(in crate::remote) enum MaterializedViewJobSubmission {
    AlreadyExists,
    Registry { job_id: String },
    Query(Arc<Query>),
}

impl SqlClient {
    pub(in crate::remote) async fn submit_materialized_view_job(
        &self,
        statement: String,
        namespace: Vec<String>,
    ) -> Result<MaterializedViewJobSubmission> {
        let submitted = self
            .execute_with_submission(
                ExecuteQueryRequest {
                    query: statement,
                    default_namespace_path: namespace,
                    parameters: None,
                    options: Default::default(),
                },
                SqlSubmission::MaterializedViewJob,
            )
            .await?;
        if !submitted.materialized_view_job_handle_supported {
            return Ok(MaterializedViewJobSubmission::Query(Arc::new(
                submitted.query,
            )));
        }
        let row = ReceiptRow::read(&submitted.query)
            .await?
            .ok_or_else(|| Error::Runtime {
                message: "materialized-view submission must return exactly one status row".into(),
            })?;
        let already_exists = is_already_exists_status(&row)?;
        match row.job_id()? {
            Some(id) => Ok(MaterializedViewJobSubmission::Registry {
                job_id: id.to_owned(),
            }),
            None if already_exists => Ok(MaterializedViewJobSubmission::AlreadyExists),
            None => Err(Error::Runtime {
                message:
                    "server acknowledged an early materialized-view handle but returned no job_id"
                        .into(),
            }),
        }
    }

    pub(in crate::remote) async fn describe_materialized_view(
        &self,
        name: &str,
        namespace: &[String],
    ) -> Result<MaterializedViewInfo> {
        validate_table_name(name)?;
        validate_namespace(namespace)?;
        let query = self
            .execute(ExecuteQueryRequest {
                query: format!(
                    "DESCRIBE MATERIALIZED VIEW {} FORMAT JSON",
                    quote_identifier(name)
                ),
                default_namespace_path: namespace.to_vec(),
                parameters: None,
                options: Default::default(),
            })
            .await?;
        let reader = query.reader().await?;
        let metadata: MaterializedViewMetadata =
            description(reader.try_collect::<Vec<_>>().await?)?;
        let definition_sql = metadata.query;
        let parsed_definition = MaterializedViewDefinition::from_sql(&definition_sql).ok();
        Ok(MaterializedViewInfo {
            definition_sql,
            parsed_definition,
        })
    }

    pub(in crate::remote) async fn list_materialized_views(
        &self,
        namespace: &[String],
        options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        self.list_names("SHOW MATERIALIZED VIEWS", namespace, options)
            .await
    }
}

pub fn is_already_exists_status(row: &ReceiptRow) -> Result<bool> {
    Ok(row
        .utf8_value("status", "materialized-view submission status is not UTF-8")?
        .flatten()
        == Some("already_exists"))
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        ArrayRef, Int64Array, LargeStringArray, RecordBatch, StringArray, StringViewArray,
    };

    use super::*;

    fn receipt_with_column(name: &str, array: ArrayRef) -> ReceiptRow {
        ReceiptRow::from_batch(RecordBatch::try_from_iter([(name, array)]).unwrap())
    }

    fn utf8_arrays(value: Option<&str>) -> [ArrayRef; 3] {
        [
            Arc::new(StringArray::from(vec![value])),
            Arc::new(LargeStringArray::from(vec![value])),
            Arc::new(StringViewArray::from(vec![value])),
        ]
    }

    #[test]
    fn status_already_exists_accepts_all_utf8_representations() {
        for array in utf8_arrays(Some("already_exists")) {
            let row = receipt_with_column("status", array);
            assert!(is_already_exists_status(&row).unwrap());
        }
    }

    #[test]
    fn status_non_matching_utf8_and_null_return_false() {
        for value in [Some("submitted"), Some(""), Some(" \t "), None] {
            for array in utf8_arrays(value) {
                let row = receipt_with_column("status", array);
                assert!(!is_already_exists_status(&row).unwrap());
            }
        }
    }

    #[test]
    fn status_absent_column_returns_false() {
        let row = receipt_with_column("other", Arc::new(StringArray::from(vec!["x"])));
        assert!(!is_already_exists_status(&row).unwrap());
    }

    #[test]
    fn status_non_utf8_returns_error() {
        let row = receipt_with_column("status", Arc::new(Int64Array::from(vec![42])));
        let err = is_already_exists_status(&row).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Runtime error: materialized-view submission status is not UTF-8"
        );
    }
}

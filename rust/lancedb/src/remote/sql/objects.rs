// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use super::{SqlClient, materialized_view::quote_identifier};
use crate::{
    database::ExecuteQueryRequest,
    error::{Error, Result},
    job::Job,
    listing::{ListingOptions, ListingPage},
    utils::validate_namespace,
};
use arrow_array::{
    Array, GenericListArray, LargeListArray, LargeStringArray, ListArray, OffsetSizeTrait,
    RecordBatch, StringArray, StringViewArray,
};
use arrow_schema::DataType;
use futures::TryStreamExt;
use serde::{Serialize, de::DeserializeOwned};
use std::sync::Arc;

pub const DEFAULT_SQL_LISTING_LIMIT: u32 = 1_000;
pub const MAX_SQL_LISTING_LIMIT: u32 = 10_000;
pub const NEXT_PAGE_TOKEN_METADATA_KEY: &str = "lancedb.next_page_token";

impl SqlClient {
    pub(in crate::remote) async fn listing_page(
        &self,
        statement: &str,
        namespace: &[String],
        options: ListingOptions,
    ) -> Result<(Vec<RecordBatch>, Option<String>)> {
        validate_namespace(namespace)?;
        let limit = options.page_limit.unwrap_or(DEFAULT_SQL_LISTING_LIMIT);
        if limit > MAX_SQL_LISTING_LIMIT {
            return Err(Error::InvalidInput {
                message: format!("page limit must be between 0 and {MAX_SQL_LISTING_LIMIT}"),
            });
        }
        if options.page_token.as_ref().is_some_and(String::is_empty) {
            return Err(Error::InvalidInput {
                message: "page token must not be empty".into(),
            });
        }
        if limit == 0 {
            return Ok((Vec::new(), None));
        }
        let schema = if namespace.is_empty() {
            "public".to_owned()
        } else {
            namespace.join("$")
        };
        let mut statement = format!("{statement} IN {} LIMIT {limit}", quote_identifier(&schema));
        if let Some(token) = options.page_token {
            statement.push_str(&format!(" FROM {}", literal(&token)));
        }
        let query = self
            .execute(ExecuteQueryRequest {
                query: statement,
                default_namespace_path: namespace.to_vec(),
                parameters: None,
                options: Default::default(),
            })
            .await?;
        let reader = query.reader().await?;
        let token = reader
            .schema()
            .metadata()
            .get(NEXT_PAGE_TOKEN_METADATA_KEY)
            .cloned()
            .filter(|token| !token.is_empty());
        let batches = reader.try_collect::<Vec<_>>().await?;
        if batches.iter().map(RecordBatch::num_rows).sum::<usize>() > limit as usize {
            return Err(Error::Runtime {
                message: "SQL listing exceeded its requested page size".into(),
            });
        }
        Ok((batches, token))
    }

    pub(in crate::remote) async fn list_names(
        &self,
        statement: &str,
        namespace: &[String],
        options: ListingOptions,
    ) -> Result<ListingPage<String>> {
        let (batches, page_token) = self.listing_page(statement, namespace, options).await?;
        Ok(ListingPage {
            items: strings(&batches, "name")?,
            page_token,
        })
    }
}

pub(super) fn literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
pub fn is_string_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

pub fn extend_string_array(
    column: &dyn Array,
    result: &mut Vec<String>,
    non_string_message: impl FnOnce() -> String,
    null_message: impl FnOnce() -> String,
) -> Result<()> {
    if column.null_count() != 0 {
        return Err(Error::Runtime {
            message: null_message(),
        });
    }
    if let Some(values) = column.as_any().downcast_ref::<StringArray>() {
        result.extend(values.iter().map(|value| value.unwrap().to_owned()));
    } else if let Some(values) = column.as_any().downcast_ref::<LargeStringArray>() {
        result.extend(values.iter().map(|value| value.unwrap().to_owned()));
    } else if let Some(values) = column.as_any().downcast_ref::<StringViewArray>() {
        result.extend(values.iter().map(|value| value.unwrap().to_owned()));
    } else {
        return Err(Error::Runtime {
            message: non_string_message(),
        });
    }
    Ok(())
}

pub fn extend_string_list_column<O: OffsetSizeTrait>(
    lists: &GenericListArray<O>,
    name: &str,
    values: &mut Vec<String>,
) -> Result<()> {
    if !is_string_type(&lists.value_type()) {
        return Err(Error::Runtime {
            message: format!("SQL result column '{name}' contains a non-string value"),
        });
    }
    for index in 0..lists.len() {
        if lists.is_null(index) {
            return Err(Error::Runtime {
                message: format!("SQL result contains null '{name}'"),
            });
        }
        let list = lists.value(index);
        extend_string_array(
            list.as_ref(),
            values,
            || format!("SQL result column '{name}' contains a non-string value"),
            || format!("SQL result column '{name}' contains null values"),
        )?;
    }
    Ok(())
}

pub(super) fn strings(batches: &[RecordBatch], name: &str) -> Result<Vec<String>> {
    let mut result = Vec::new();
    for batch in batches {
        let column = batch.column_by_name(name).ok_or_else(|| Error::Runtime {
            message: format!("SQL result is missing string column '{name}'"),
        })?;
        extend_string_array(
            column.as_ref(),
            &mut result,
            || format!("SQL result column '{name}' is not a string"),
            || format!("SQL result contains null '{name}'"),
        )?;
    }
    Ok(result)
}

/// Read an optional string-list column (`List<Utf8|LargeUtf8|Utf8View>` or
/// `LargeList<...>`). Older servers do not return the column, so a missing
/// column means no warnings rather than a bad result.
pub(super) fn string_lists(batches: &[RecordBatch], name: &str) -> Result<Vec<String>> {
    let mut values = Vec::new();
    for batch in batches {
        let Some(column) = batch.column_by_name(name) else {
            continue;
        };
        if let Some(lists) = column.as_any().downcast_ref::<ListArray>() {
            extend_string_list_column(lists, name, &mut values)?;
        } else if let Some(lists) = column.as_any().downcast_ref::<LargeListArray>() {
            extend_string_list_column(lists, name, &mut values)?;
        } else {
            return Err(Error::Runtime {
                message: format!("SQL result column '{name}' is not a string list"),
            });
        }
    }
    Ok(values)
}

pub(in crate::remote) fn description<T: DeserializeOwned>(batches: Vec<RecordBatch>) -> Result<T> {
    if batches.iter().map(RecordBatch::num_rows).sum::<usize>() != 1 {
        return Err(Error::Runtime {
            message: "DESCRIBE FORMAT JSON must return exactly one document".into(),
        });
    }
    for batch in &batches {
        if batch.num_columns() != 1
            || batch
                .schema()
                .metadata()
                .get("lancedb.describe.format")
                .map(String::as_str)
                != Some("json")
            || !batch
                .column_by_name("description")
                .is_some_and(|column| is_string_type(column.data_type()))
        {
            return Err(Error::Runtime { message: "DESCRIBE FORMAT JSON requires one UTF8 description column with JSON format metadata".into() });
        }
    }
    let mut documents = strings(&batches, "description")?;
    let document: serde_json::Value =
        serde_json::from_str(&documents.remove(0)).map_err(|error| Error::Runtime {
            message: format!("Invalid DESCRIBE JSON document: {error}"),
        })?;
    if !document.is_object() {
        return Err(Error::Runtime {
            message: "DESCRIBE FORMAT JSON requires an object document".into(),
        });
    }
    serde_json::from_value(document).map_err(|error| Error::Runtime {
        message: format!("Invalid DESCRIBE metadata: {error}"),
    })
}

pub(super) fn definition<T: DeserializeOwned>(batches: Vec<RecordBatch>) -> Result<T> {
    let values = strings(&batches, "definition")?;
    let [value]: [String; 1] = values.try_into().map_err(|_| Error::Runtime {
        message: "SQL definition command must return exactly one row".into(),
    })?;
    serde_json::from_str(&value).map_err(|error| Error::Runtime {
        message: format!("invalid SQL definition: {error}"),
    })
}
impl SqlClient {
    pub(super) async fn object_job<T, F>(
        &self,
        request: ExecuteQueryRequest,
        decode: F,
    ) -> Result<Job<T>>
    where
        T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
        F: FnOnce(Vec<RecordBatch>) -> Result<T> + Send + 'static,
    {
        Ok(Self::object_job_from_query(
            self.execute(request).await?,
            decode,
        ))
    }

    pub(super) fn object_job_from_query<T, F>(query: crate::sql::Query, decode: F) -> Job<T>
    where
        T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
        F: FnOnce(Vec<RecordBatch>) -> Result<T> + Send + 'static,
    {
        let query = Arc::new(query);
        let id = query.id();
        let execution = query.clone();
        let task = tokio::spawn(async move {
            let reader = execution.reader().await?;
            decode(reader.try_collect().await?)
        });
        Job::from_query_task(id, task, move || {
            let query = query.clone();
            async move { query.cancel().await }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{string_lists, strings};
    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_array::{ArrayRef, LargeStringArray, RecordBatch, StringArray, StringViewArray};
    use arrow_schema::{DataType, Field, Schema};
    use std::sync::Arc;

    fn warning_schema() -> Arc<Schema> {
        Arc::new(Schema::new(vec![Field::new(
            "warnings",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        )]))
    }

    #[test]
    fn listing_strings_accept_all_arrow_string_representations() {
        for values in [
            Arc::new(StringArray::from(vec!["a", "z"])) as ArrayRef,
            Arc::new(LargeStringArray::from(vec!["a", "z"])) as ArrayRef,
            Arc::new(StringViewArray::from(vec!["a", "z"])) as ArrayRef,
        ] {
            let batch = RecordBatch::try_from_iter(vec![("name", values)]).unwrap();
            assert_eq!(strings(&[batch], "name").unwrap(), ["a", "z"]);
        }
        let batch = RecordBatch::try_from_iter(vec![(
            "name",
            Arc::new(StringViewArray::from(vec![Some("a"), None])) as ArrayRef,
        )])
        .unwrap();
        assert!(strings(&[batch], "name").is_err());
    }

    #[test]
    fn reads_warnings_after_an_empty_first_batch() {
        let schema = warning_schema();
        let empty = RecordBatch::new_empty(schema.clone());
        let mut builder = ListBuilder::new(StringBuilder::new());
        builder.values().append_value(
            "materialized view \"pinned\" references Function \"embed\" version \"1\"",
        );
        builder.append(true);
        let non_empty =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish()) as ArrayRef])
                .unwrap();

        assert_eq!(
            string_lists(&[empty, non_empty], "warnings").unwrap(),
            ["materialized view \"pinned\" references Function \"embed\" version \"1\""]
        );
    }

    #[test]
    fn missing_warning_column_remains_an_empty_result() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "status",
            DataType::Utf8,
            false,
        )]));
        let batch = RecordBatch::new_empty(schema);

        assert_eq!(
            string_lists(&[batch], "warnings").unwrap(),
            Vec::<String>::new()
        );
    }

    #[test]
    fn null_or_non_list_warning_values_are_rejected() {
        let mut builder = ListBuilder::new(StringBuilder::new());
        builder.append(false);
        let null_list = RecordBatch::try_new(
            warning_schema(),
            vec![Arc::new(builder.finish()) as ArrayRef],
        )
        .unwrap();
        assert!(string_lists(&[null_list], "warnings").is_err());

        let non_list_schema = Arc::new(Schema::new(vec![Field::new(
            "warnings",
            DataType::Utf8,
            false,
        )]));
        let non_list = RecordBatch::new_empty(non_list_schema);
        assert!(string_lists(&[non_list], "warnings").is_err());
    }

    #[test]
    fn string_lists_accept_large_lists_and_all_arrow_string_representations() {
        use arrow_array::{LargeListArray, ListArray};
        use arrow_buffer::OffsetBuffer;

        for (element_type, values) in [
            (
                DataType::Utf8,
                Arc::new(StringArray::from(vec!["w1", "w2"])) as ArrayRef,
            ),
            (
                DataType::LargeUtf8,
                Arc::new(LargeStringArray::from(vec!["w1", "w2"])) as ArrayRef,
            ),
            (
                DataType::Utf8View,
                Arc::new(StringViewArray::from(vec!["w1", "w2"])) as ArrayRef,
            ),
        ] {
            let item_field = Arc::new(Field::new("item", element_type, true));
            let offsets = OffsetBuffer::from_lengths([2]);
            let list_array = Arc::new(ListArray::new(
                item_field.clone(),
                offsets.clone(),
                values.clone(),
                None,
            )) as ArrayRef;
            let large_list_array = Arc::new(LargeListArray::new(
                item_field,
                OffsetBuffer::from_lengths([2]),
                values,
                None,
            )) as ArrayRef;

            for array in [list_array, large_list_array] {
                let batch = RecordBatch::try_from_iter(vec![("warnings", array)]).unwrap();
                assert_eq!(string_lists(&[batch], "warnings").unwrap(), ["w1", "w2"]);
            }
        }
    }
}

#[cfg(test)]
mod description_tests {
    use super::*;

    #[test]
    fn descriptions_require_one_explicit_json_document() {
        let document = serde_json::json!({"name":"saved", "schema":{"fields":[]}, "nullable":null});
        let batch = RecordBatch::try_new(
            Arc::new(
                arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "description",
                    arrow_schema::DataType::Utf8,
                    false,
                )])
                .with_metadata(std::collections::HashMap::from([(
                    "lancedb.describe.format".into(),
                    "json".into(),
                )])),
            ),
            vec![Arc::new(StringArray::from(vec![document.to_string()]))],
        )
        .unwrap();
        assert_eq!(
            description::<serde_json::Value>(vec![batch.clone()]).unwrap(),
            document
        );
        assert!(description::<serde_json::Value>(vec![]).is_err());
        assert!(description::<serde_json::Value>(vec![batch.clone(), batch.clone()]).is_err());
        let invalid = RecordBatch::try_new(
            batch.schema(),
            vec![Arc::new(StringArray::from(vec!["View\nname: saved"]))],
        )
        .unwrap();
        assert!(description::<serde_json::Value>(vec![invalid]).is_err());
        let text = RecordBatch::try_new(
            Arc::new(batch.schema().as_ref().clone().with_metadata(
                std::collections::HashMap::from([(
                    "lancedb.describe.format".into(),
                    "text".into(),
                )]),
            )),
            batch.columns().to_vec(),
        )
        .unwrap();
        assert!(description::<serde_json::Value>(vec![text]).is_err());
        for value in ["[]", "null", "1", "\"text\""] {
            let scalar = RecordBatch::try_new(
                batch.schema(),
                vec![Arc::new(StringArray::from(vec![value]))],
            )
            .unwrap();
            assert!(description::<serde_json::Value>(vec![scalar]).is_err());
        }
        let null = RecordBatch::try_new(
            Arc::new(
                arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                    "description",
                    arrow_schema::DataType::Utf8,
                    true,
                )])
                .with_metadata(batch.schema().metadata().clone()),
            ),
            vec![Arc::new(StringArray::from(vec![None::<&str>]))],
        )
        .unwrap();
        assert!(description::<serde_json::Value>(vec![null]).is_err());
    }

    #[test]
    fn descriptions_accept_large_and_view_string_columns() {
        use arrow_array::ArrayRef;
        let document = serde_json::json!({"name":"saved", "schema":{"fields":[]}, "nullable":null});
        let doc_str = document.to_string();
        for (data_type, values) in [
            (
                arrow_schema::DataType::LargeUtf8,
                Arc::new(LargeStringArray::from(vec![doc_str.as_str()])) as ArrayRef,
            ),
            (
                arrow_schema::DataType::Utf8View,
                Arc::new(StringViewArray::from(vec![doc_str.as_str()])) as ArrayRef,
            ),
        ] {
            let batch = RecordBatch::try_new(
                Arc::new(
                    arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                        "description",
                        data_type,
                        false,
                    )])
                    .with_metadata(std::collections::HashMap::from([(
                        "lancedb.describe.format".into(),
                        "json".into(),
                    )])),
                ),
                vec![values],
            )
            .unwrap();
            assert_eq!(
                description::<serde_json::Value>(vec![batch]).unwrap(),
                document
            );
        }
    }
}

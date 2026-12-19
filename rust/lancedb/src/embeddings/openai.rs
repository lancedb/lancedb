// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{borrow::Cow, fmt::Formatter, str::FromStr, sync::Arc};

use arrow::array::{AsArray, Float32Builder};
use arrow_array::{Array, ArrayRef, FixedSizeListArray, Float32Array};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use async_openai::{
    Client,
    config::OpenAIConfig,
    types::{CreateEmbeddingRequest, Embedding, EmbeddingInput, EncodingFormat},
};
use tokio::{
    runtime::{Handle, RuntimeFlavor},
    task,
};

use crate::{Error, Result};

use super::EmbeddingFunction;

#[derive(Debug)]
pub enum EmbeddingModel {
    TextEmbeddingAda002,
    TextEmbedding3Small,
    TextEmbedding3Large,
}

impl EmbeddingModel {
    fn ndims(&self) -> usize {
        match self {
            Self::TextEmbeddingAda002 => 1536,
            Self::TextEmbedding3Small => 1536,
            Self::TextEmbedding3Large => 3072,
        }
    }
}

impl FromStr for EmbeddingModel {
    type Err = Error;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "text-embedding-ada-002" => Ok(Self::TextEmbeddingAda002),
            "text-embedding-3-small" => Ok(Self::TextEmbedding3Small),
            "text-embedding-3-large" => Ok(Self::TextEmbedding3Large),
            _ => Err(Error::InvalidInput {
                message: "Invalid input. Available models are: 'text-embedding-3-small', 'text-embedding-ada-002', 'text-embedding-3-large' ".to_string()
            }),
        }
    }
}

impl std::fmt::Display for EmbeddingModel {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        match self {
            Self::TextEmbeddingAda002 => write!(f, "text-embedding-ada-002"),
            Self::TextEmbedding3Small => write!(f, "text-embedding-3-small"),
            Self::TextEmbedding3Large => write!(f, "text-embedding-3-large"),
        }
    }
}

impl TryFrom<&str> for EmbeddingModel {
    type Error = Error;

    fn try_from(value: &str) -> std::result::Result<Self, Self::Error> {
        value.parse()
    }
}

/// Computes source and query embeddings with the OpenAI API.
///
/// Direct calls require an active multithreaded Tokio runtime and return
/// [`Error::Runtime`] otherwise. Single-column embedding writes also work on
/// a current-thread runtime because LanceDB runs them on a blocking worker.
pub struct OpenAIEmbeddingFunction {
    model: EmbeddingModel,
    api_key: String,
    api_base: Option<String>,
    org_id: Option<String>,
}

impl std::fmt::Debug for OpenAIEmbeddingFunction {
    fn fmt(&self, f: &mut Formatter) -> std::fmt::Result {
        // let's be safe and not print the full API key
        let char_count = self.api_key.chars().count();
        let creds_display = if char_count > 6 {
            let prefix = self.api_key.chars().take(2).collect::<String>();
            let suffix = self
                .api_key
                .chars()
                .skip(char_count - 4)
                .collect::<String>();
            format!("{prefix}***{suffix}")
        } else {
            "[INVALID]".to_string()
        };

        f.debug_struct("OpenAI")
            .field("model", &self.model)
            .field("api_key", &creds_display)
            .field("api_base", &self.api_base)
            .field("org_id", &self.org_id)
            .finish()
    }
}

impl OpenAIEmbeddingFunction {
    /// Create a new OpenAIEmbeddingFunction
    pub fn new<A: Into<String>>(api_key: A) -> Self {
        Self::new_impl(api_key.into(), EmbeddingModel::TextEmbeddingAda002)
    }

    pub fn new_with_model<A: Into<String>, M: TryInto<EmbeddingModel>>(
        api_key: A,
        model: M,
    ) -> crate::Result<Self>
    where
        M::Error: Into<crate::Error>,
    {
        Ok(Self::new_impl(
            api_key.into(),
            model.try_into().map_err(|e| e.into())?,
        ))
    }

    /// concrete implementation to reduce monomorphization
    fn new_impl(api_key: String, model: EmbeddingModel) -> Self {
        Self {
            model,
            api_key,
            api_base: None,
            org_id: None,
        }
    }

    /// To use a API base url different from default "https://api.openai.com/v1"
    pub fn api_base<S: Into<String>>(mut self, api_base: S) -> Self {
        self.api_base = Some(api_base.into());
        self
    }

    /// To use a different OpenAI organization id other than default
    pub fn org_id<S: Into<String>>(mut self, org_id: S) -> Self {
        self.org_id = Some(org_id.into());
        self
    }
}

impl EmbeddingFunction for OpenAIEmbeddingFunction {
    fn name(&self) -> &str {
        "openai"
    }

    fn source_type(&self) -> Result<Cow<'_, DataType>> {
        Ok(Cow::Owned(DataType::Utf8))
    }

    fn dest_type(&self) -> Result<Cow<'_, DataType>> {
        let n_dims = self.model.ndims();
        Ok(Cow::Owned(DataType::new_fixed_size_list(
            DataType::Float32,
            n_dims as i32,
            false,
        )))
    }

    fn compute_source_embeddings(&self, source: ArrayRef) -> crate::Result<ArrayRef> {
        let len = source.len();
        let n_dims = self.model.ndims();
        let inner = self.compute_inner(source)?;

        let fsl = DataType::new_fixed_size_list(DataType::Float32, n_dims as i32, false);

        // We can't use the FixedSizeListBuilder here because it always adds a null bitmap
        // and we want to explicitly work with non-nullable arrays.
        let array_data = ArrayData::builder(fsl)
            .len(len)
            .add_child_data(inner.into_data())
            .build()?;

        Ok(Arc::new(FixedSizeListArray::from(array_data)))
    }

    fn compute_query_embeddings(&self, input: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
        let arr = self.compute_inner(input)?;
        Ok(Arc::new(arr))
    }
}

impl OpenAIEmbeddingFunction {
    fn compute_inner(&self, source: Arc<dyn Array>) -> Result<Float32Array> {
        // OpenAI only supports non-nullable string arrays
        if source.is_nullable() {
            return Err(crate::Error::InvalidInput {
                message: "Expected non-nullable data type".to_string(),
            });
        }

        // OpenAI only supports string arrays
        if !matches!(source.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
            return Err(crate::Error::InvalidInput {
                message: "Expected Utf8 data type".to_string(),
            });
        };

        // The synchronous embedding methods use block_in_place to call the async client.
        let handle = Handle::try_current().map_err(|e| Error::Runtime {
            message: format!("OpenAI embeddings require an active Tokio runtime: {e}"),
        })?;
        if handle.runtime_flavor() == RuntimeFlavor::CurrentThread
            && crate::data::scannable::BLOCKING_EMBEDDING_WRITE
                .try_with(|_| ())
                .is_err()
        {
            return Err(Error::Runtime {
                message: "Direct OpenAI embedding calls require a multi-threaded Tokio runtime"
                    .to_string(),
            });
        }

        let mut creds = OpenAIConfig::new().with_api_key(self.api_key.clone());

        if let Some(api_base) = &self.api_base {
            creds = creds.with_api_base(api_base.clone());
        }
        if let Some(org_id) = &self.org_id {
            creds = creds.with_org_id(org_id.clone());
        }

        let input = match source.data_type() {
            DataType::Utf8 => {
                let array = source
                    .as_string::<i32>()
                    .into_iter()
                    .map(|s| {
                        s.expect("we already asserted that the array is non-nullable")
                            .to_string()
                    })
                    .collect::<Vec<String>>();
                EmbeddingInput::StringArray(array)
            }
            DataType::LargeUtf8 => {
                let array = source
                    .as_string::<i64>()
                    .into_iter()
                    .map(|s| {
                        s.expect("we already asserted that the array is non-nullable")
                            .to_string()
                    })
                    .collect::<Vec<String>>();
                EmbeddingInput::StringArray(array)
            }
            _ => unreachable!("This should not happen. We already checked the data type."),
        };

        let expected_count = source.len();
        let n_dims = self.model.ndims();
        let client = Client::with_config(creds);
        let embed = client.embeddings();
        let req = CreateEmbeddingRequest {
            model: self.model.to_string(),
            input,
            encoding_format: Some(EncodingFormat::Float),
            user: None,
            dimensions: None,
        };

        // TODO: request batching and retry logic
        task::block_in_place(move || {
            handle.block_on(async {
                let res = embed.create(req).await.map_err(|e| crate::Error::Runtime {
                    message: format!("OpenAI embed request failed: {e}"),
                })?;

                ordered_embedding_values(&res.data, expected_count, n_dims)
            })
        })
    }
}

fn ordered_embedding_values(
    embeddings: &[Embedding],
    expected_count: usize,
    n_dims: usize,
) -> Result<Float32Array> {
    if embeddings.len() != expected_count {
        return Err(Error::Runtime {
            message: format!(
                "OpenAI embedding response count {} does not match {expected_count} inputs",
                embeddings.len()
            ),
        });
    }

    let mut ordered = vec![None; expected_count];
    for Embedding {
        index, embedding, ..
    } in embeddings
    {
        let slot = ordered
            .get_mut(*index as usize)
            .ok_or_else(|| Error::Runtime {
                message: format!("OpenAI returned an out-of-range embedding index {index}"),
            })?;
        if slot.is_some() {
            return Err(Error::Runtime {
                message: format!("OpenAI returned a duplicate embedding index {index}"),
            });
        }
        if embedding.len() != n_dims {
            return Err(Error::Runtime {
                message: format!(
                    "OpenAI embedding at index {index} has width {}; expected {n_dims}",
                    embedding.len()
                ),
            });
        }
        *slot = Some(embedding.as_slice());
    }

    let mut builder = Float32Builder::new();
    // The count, bounds and uniqueness checks ensure that every slot has a value.
    for embedding in ordered.into_iter().flatten() {
        builder.append_slice(embedding);
    }
    Ok(builder.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::StringArray;

    fn response_embedding(index: u32, embedding: &[f32]) -> Embedding {
        Embedding {
            index,
            object: "embedding".into(),
            embedding: embedding.to_vec(),
        }
    }

    #[test]
    fn response_embeddings_follow_input_order() {
        let response = [
            response_embedding(1, &[20.0, 21.0]),
            response_embedding(0, &[10.0, 11.0]),
        ];
        let values = ordered_embedding_values(&response, 2, 2).unwrap();
        assert_eq!(values.values().as_ref(), &[10.0, 11.0, 20.0, 21.0]);
    }

    #[test]
    fn response_embeddings_reject_incorrect_count() {
        let response = [response_embedding(0, &[10.0, 11.0])];
        for expected_count in [0, 2] {
            let err = ordered_embedding_values(&response, expected_count, 2).unwrap_err();
            assert!(
                matches!(err, Error::Runtime { message } if message.contains("response count 1")),
                "{expected_count}"
            );
        }
    }

    #[test]
    fn response_embeddings_reject_invalid_indices() {
        for (index, expected) in [(0, "duplicate"), (2, "out-of-range")] {
            let response = [
                response_embedding(0, &[10.0, 11.0]),
                response_embedding(index, &[20.0, 21.0]),
            ];
            let err = ordered_embedding_values(&response, 2, 2).unwrap_err();
            assert!(
                matches!(err, Error::Runtime { message } if message.contains(expected)),
                "{expected}"
            );
        }
    }

    #[test]
    fn response_embeddings_validate_each_width() {
        // In total these contain the expected four values, but flattening
        // before validating would give the first row part of the second vector.
        let response = [
            response_embedding(0, &[10.0]),
            response_embedding(1, &[20.0, 21.0, 22.0]),
        ];
        let err = ordered_embedding_values(&response, 2, 2).unwrap_err();
        assert!(
            matches!(err, Error::Runtime { message } if message.contains("index 0 has width 1") && message.contains("expected 2"))
        );
    }

    #[test]
    fn debug_masks_unicode_api_keys() {
        for (api_key, expected) in [
            ("🔥abcdef", "api_key: \"🔥a***cdef\""),
            ("\u{201c}sk-abc123\u{201d}", "api_key: \"“s***123”\""),
            ("sk-abcdefgh", "api_key: \"sk***efgh\""),
            ("short!", "api_key: \"[INVALID]\""),
        ] {
            let function = OpenAIEmbeddingFunction::new(api_key);
            let rendered = format!("{function:?}");
            assert!(rendered.contains(expected), "{rendered}");
            assert!(!rendered.contains(api_key), "{rendered}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn single_column_write_on_current_thread_reaches_openai_client() {
        use crate::data::scannable::{Scannable, WithEmbeddingsScannable};
        use crate::embeddings::EmbeddingDefinition;
        use arrow_array::RecordBatch;
        use futures::TryStreamExt;

        let input = Arc::new(StringArray::from(vec!["hello"])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("text", input)]).unwrap();
        let def = EmbeddingDefinition::new("text", "openai", Some("vector"));
        let func = OpenAIEmbeddingFunction::new("test").api_base("invalid://offline");
        let mut scan =
            WithEmbeddingsScannable::try_new(Box::new(batch), vec![(def, Arc::new(func))]).unwrap();

        let err = scan.scan_as_stream().try_next().await.unwrap_err();
        assert!(
            err.to_string().contains("OpenAI embed request failed"),
            "{err}"
        );
    }

    #[test]
    fn source_embeddings_without_runtime_return_error() {
        let input = Arc::new(StringArray::from(vec!["hello"]));
        let err = OpenAIEmbeddingFunction::new("test")
            .api_base("invalid://offline")
            .compute_source_embeddings(input)
            .unwrap_err();
        assert!(matches!(err, Error::Runtime { message } if message.contains("Tokio runtime")));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn query_embeddings_on_current_thread_return_error() {
        let input = Arc::new(StringArray::from(vec!["hello"]));
        let err = OpenAIEmbeddingFunction::new("test")
            .api_base("invalid://offline")
            .compute_query_embeddings(input)
            .unwrap_err();
        assert!(
            matches!(err, Error::Runtime { message } if message.contains("multi-threaded Tokio runtime"))
        );
    }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use aws_sdk_bedrockruntime::Client as BedrockClient;
use std::{borrow::Cow, fmt::Formatter, str::FromStr, sync::Arc};

use arrow::array::{AsArray, Float32Builder};
use arrow_array::{Array, ArrayRef, FixedSizeListArray, Float32Array};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use serde_json::{Value, json};

use super::EmbeddingFunction;
use crate::{Error, Result};

use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::task::block_in_place;

#[derive(Debug)]
pub enum BedrockEmbeddingModel {
    TitanEmbedding,
    CohereLarge,
}

#[derive(Clone, Copy)]
enum EmbeddingInput {
    Document,
    Query,
}

impl BedrockEmbeddingModel {
    fn ndims(&self) -> usize {
        match self {
            Self::TitanEmbedding => 1536,
            Self::CohereLarge => 1024,
        }
    }

    fn model_id(&self) -> &str {
        match self {
            Self::TitanEmbedding => "amazon.titan-embed-text-v1",
            Self::CohereLarge => "cohere.embed-english-v3",
        }
    }

    fn request_body(&self, text: &str, input: EmbeddingInput) -> Result<Vec<u8>> {
        let body = match self {
            Self::TitanEmbedding => json!({"inputText": text}),
            Self::CohereLarge => {
                let input_type = match input {
                    EmbeddingInput::Document => "search_document",
                    EmbeddingInput::Query => "search_query",
                };
                json!({"texts": [text], "input_type": input_type})
            }
        };
        serde_json::to_vec(&body).map_err(|e| Error::Runtime {
            message: format!("Failed to serialize Bedrock request: {e}"),
        })
    }
}

impl FromStr for BedrockEmbeddingModel {
    type Err = Error;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s {
            "titan-embed-text-v1" => Ok(Self::TitanEmbedding),
            "cohere-embed-english-v3" => Ok(Self::CohereLarge),
            _ => Err(Error::InvalidInput {
                message: "Invalid model. Available models are: 'titan-embed-text-v1', 'cohere-embed-english-v3'".to_string()
            }),
        }
    }
}

pub struct BedrockEmbeddingFunction {
    model: BedrockEmbeddingModel,
    client: BedrockClient,
}

impl BedrockEmbeddingFunction {
    pub fn new(client: BedrockClient) -> Self {
        Self {
            model: BedrockEmbeddingModel::TitanEmbedding,
            client,
        }
    }

    pub fn with_model(client: BedrockClient, model: BedrockEmbeddingModel) -> Self {
        Self { model, client }
    }
}

impl EmbeddingFunction for BedrockEmbeddingFunction {
    fn name(&self) -> &str {
        "bedrock"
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

    fn compute_source_embeddings(&self, source: ArrayRef) -> Result<ArrayRef> {
        let len = source.len();
        let n_dims = self.model.ndims();
        let inner = self.compute_inner(source, EmbeddingInput::Document)?;

        let fsl = DataType::new_fixed_size_list(DataType::Float32, n_dims as i32, false);

        let array_data = ArrayData::builder(fsl)
            .len(len)
            .add_child_data(inner.into_data())
            .build()?;

        Ok(Arc::new(FixedSizeListArray::from(array_data)))
    }

    fn compute_query_embeddings(&self, input: Arc<dyn Array>) -> Result<Arc<dyn Array>> {
        let arr = self.compute_inner(input, EmbeddingInput::Query)?;
        Ok(Arc::new(arr))
    }
}

impl std::fmt::Debug for BedrockEmbeddingFunction {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BedrockEmbeddingFunction")
            .field("model", &self.model)
            // Skip client field as it doesn't implement Debug
            .finish()
    }
}

impl BedrockEmbeddingFunction {
    fn compute_inner(&self, source: Arc<dyn Array>, input: EmbeddingInput) -> Result<Float32Array> {
        if source.is_nullable() {
            return Err(Error::InvalidInput {
                message: "Expected non-nullable data type".to_string(),
            });
        }

        if !matches!(source.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
            return Err(Error::InvalidInput {
                message: "Expected Utf8 data type".to_string(),
            });
        }

        let texts = match source.data_type() {
            DataType::Utf8 => source
                .as_string::<i32>()
                .into_iter()
                .map(|s| s.expect("array is non-nullable").to_string())
                .collect::<Vec<String>>(),
            DataType::LargeUtf8 => source
                .as_string::<i64>()
                .into_iter()
                .map(|s| s.expect("array is non-nullable").to_string())
                .collect::<Vec<String>>(),
            _ => unreachable!(),
        };

        let mut builder = Float32Builder::with_capacity(texts.len() * self.model.ndims());

        // Bedrock's SDK is async but this trait method is synchronous, so we
        // bridge with `block_in_place` + `block_on`. That requires a
        // multi-threaded Tokio runtime; return a typed error instead of
        // panicking when no compatible runtime is available.
        let handle = current_multi_thread_handle()?;

        for (index, text) in texts.into_iter().enumerate() {
            let body = self.model.request_body(&text, input)?;
            let client = self.client.clone();
            let model_id = self.model.model_id().to_string();

            let response = block_in_place(|| {
                handle.block_on(async move {
                    client
                        .invoke_model()
                        .model_id(model_id)
                        .body(aws_sdk_bedrockruntime::primitives::Blob::new(body))
                        .send()
                        .await
                        .map_err(|e| Error::Runtime {
                            message: format!("Bedrock invoke_model request failed: {e}"),
                        })
                })
            })?;

            let response_json: Value =
                serde_json::from_slice(response.body.as_ref()).map_err(|e| Error::Runtime {
                    message: format!("Failed to parse response: {}", e),
                })?;

            let embedding = parse_bedrock_embedding(&self.model, &response_json, index)?;

            builder.append_slice(&embedding);
        }

        Ok(builder.finish())
    }
}

/// Returns a handle to the current multi-threaded Tokio runtime, or a typed
/// [`Error::Runtime`] when called outside a runtime or on the current-thread
/// runtime. This keeps the synchronous-over-async bridge in
/// [`BedrockEmbeddingFunction::compute_inner`] from panicking on runtime
/// configurations that cannot support `block_in_place`.
fn current_multi_thread_handle() -> Result<Handle> {
    let handle = Handle::try_current().map_err(|e| Error::Runtime {
        message: format!("Bedrock embedding must be called from within a Tokio runtime: {e}"),
    })?;
    if handle.runtime_flavor() == RuntimeFlavor::CurrentThread
        && crate::data::scannable::BLOCKING_EMBEDDING_WRITE
            .try_with(|_| ())
            .is_err()
    {
        return Err(Error::Runtime {
            message: "Bedrock embedding requires a multi-threaded Tokio runtime; the \
                      current-thread runtime cannot use `block_in_place`"
                .to_string(),
        });
    }
    Ok(handle)
}

fn parse_bedrock_embedding(
    model: &BedrockEmbeddingModel,
    response_json: &Value,
    index: usize,
) -> Result<Vec<f32>> {
    let embedding = match model {
        BedrockEmbeddingModel::TitanEmbedding => {
            json_array_to_f32(&response_json["embedding"], "embedding")?
        }
        BedrockEmbeddingModel::CohereLarge => {
            json_array_to_f32(&response_json["embeddings"][0], "embeddings")?
        }
    };
    let expected_dims = model.ndims();
    if embedding.len() != expected_dims {
        return Err(Error::Runtime {
            message: format!(
                "Bedrock '{}' embedding at index {index} has width {}; expected {expected_dims}",
                model.model_id(),
                embedding.len(),
            ),
        });
    }
    Ok(embedding)
}

/// Converts a JSON value expected to be an array of numbers into `Vec<f32>`.
///
/// Returns a typed [`Error::Runtime`] (rather than panicking) when the value is
/// not a non-empty array of numbers or a number is non-finite after conversion
/// to `f32`, so malformed provider responses degrade gracefully.
fn json_array_to_f32(value: &Value, field: &str) -> Result<Vec<f32>> {
    let arr = value.as_array().ok_or_else(|| Error::Runtime {
        message: format!("Missing or non-array '{field}' field in Bedrock response"),
    })?;
    if arr.is_empty() {
        return Err(Error::Runtime {
            message: format!("Empty '{field}' array in Bedrock response"),
        });
    }
    arr.iter()
        .map(|v| {
            let value = v.as_f64().ok_or_else(|| Error::Runtime {
                message: format!("Non-numeric value in Bedrock '{field}' embedding: {v}"),
            })? as f32;
            if !value.is_finite() {
                return Err(Error::Runtime {
                    message: format!(
                        "Non-finite value in Bedrock '{field}' embedding after f32 conversion: {v}"
                    ),
                });
            }
            Ok(value)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cohere_document_request_uses_search_document() {
        let body = BedrockEmbeddingModel::CohereLarge
            .request_body("test", EmbeddingInput::Document)
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"texts": ["test"], "input_type": "search_document"})
        );
    }

    #[test]
    fn cohere_query_request_uses_search_query() {
        let body = BedrockEmbeddingModel::CohereLarge
            .request_body("test", EmbeddingInput::Query)
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&body).unwrap(),
            json!({"texts": ["test"], "input_type": "search_query"})
        );
    }

    #[test]
    fn titan_requests_contain_only_input_text() {
        for input in [EmbeddingInput::Document, EmbeddingInput::Query] {
            let body = BedrockEmbeddingModel::TitanEmbedding
                .request_body("test", input)
                .unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&body).unwrap(),
                json!({"inputText": "test"})
            );
        }
    }

    #[test]
    fn json_array_to_f32_parses_numbers() {
        let v = json!([1.0, 2, -3.5]);
        let out = json_array_to_f32(&v, "embedding").unwrap();
        assert_eq!(out, vec![1.0_f32, 2.0, -3.5]);
    }

    #[test]
    fn json_array_to_f32_rejects_non_array() {
        // Missing field indexes to `Value::Null`; a malformed payload should be
        // a typed error, not a panic.
        let v = json!({"unexpected": "shape"});
        let err = json_array_to_f32(&v["embedding"], "embedding").unwrap_err();
        assert!(matches!(err, Error::Runtime { .. }), "got {err:?}");
    }

    #[test]
    fn json_array_to_f32_rejects_non_numeric_element() {
        let v = json!([1.0, "not-a-number", 3.0]);
        let err = json_array_to_f32(&v, "embedding").unwrap_err();
        assert!(matches!(err, Error::Runtime { .. }), "got {err:?}");
    }

    #[test]
    fn json_array_to_f32_rejects_empty_array() {
        let err = json_array_to_f32(&json!([]), "embedding").unwrap_err();
        assert!(
            matches!(err, Error::Runtime { ref message } if message.contains("'embedding'")),
            "got {err:?}"
        );
    }

    #[test]
    fn json_array_to_f32_rejects_values_out_of_f32_range() {
        for value in [1e39, -1e39] {
            let err = json_array_to_f32(&json!([value]), "embedding").unwrap_err();
            assert!(
                matches!(err, Error::Runtime { ref message } if message.contains("'embedding'")),
                "got {err:?}"
            );
        }
    }

    #[test]
    fn handle_errors_without_runtime() {
        // No Tokio runtime in scope -> typed error instead of a panic.
        let err = current_multi_thread_handle().unwrap_err();
        assert!(matches!(err, Error::Runtime { .. }), "got {err:?}");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn handle_errors_on_current_thread_runtime() {
        let err = current_multi_thread_handle().unwrap_err();
        assert!(matches!(err, Error::Runtime { .. }), "got {err:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn handle_ok_on_multi_thread_runtime() {
        current_multi_thread_handle().expect("multi-threaded runtime should be accepted");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn handle_ok_on_current_thread_inside_blocking_write() {
        tokio::task::spawn_blocking(|| {
            crate::data::scannable::BLOCKING_EMBEDDING_WRITE
                .sync_scope((), current_multi_thread_handle)
        })
        .await
        .unwrap()
        .expect("current-thread runtime inside blocking embedding write should be accepted");
    }

    #[test]
    fn parse_bedrock_embedding_accepts_expected_dimensions() {
        let titan_vec = vec![0.25_f32; BedrockEmbeddingModel::TitanEmbedding.ndims()];
        let titan_parsed = parse_bedrock_embedding(
            &BedrockEmbeddingModel::TitanEmbedding,
            &json!({"embedding": titan_vec}),
            0,
        )
        .unwrap();
        assert_eq!(titan_parsed.len(), 1536);

        let cohere_vec = vec![0.5_f32; BedrockEmbeddingModel::CohereLarge.ndims()];
        let cohere_parsed = parse_bedrock_embedding(
            &BedrockEmbeddingModel::CohereLarge,
            &json!({"embeddings": [cohere_vec]}),
            2,
        )
        .unwrap();
        assert_eq!(cohere_parsed.len(), 1024);
    }

    #[test]
    fn parse_bedrock_embedding_rejects_mismatched_dimensions() {
        for (model, bad_len) in [
            (BedrockEmbeddingModel::TitanEmbedding, 512),
            (BedrockEmbeddingModel::TitanEmbedding, 1537),
            (BedrockEmbeddingModel::CohereLarge, 512),
            (BedrockEmbeddingModel::CohereLarge, 1025),
        ] {
            let values = vec![1.0_f32; bad_len];
            let payload = match model {
                BedrockEmbeddingModel::TitanEmbedding => json!({"embedding": values}),
                BedrockEmbeddingModel::CohereLarge => json!({"embeddings": [values]}),
            };
            let err = parse_bedrock_embedding(&model, &payload, 1).unwrap_err();
            let expected = model.ndims();
            assert!(
                matches!(
                    err,
                    Error::Runtime { ref message }
                        if message.contains(model.model_id())
                            && message.contains("index 1")
                            && message.contains(&format!("width {bad_len}"))
                            && message.contains(&format!("expected {expected}"))
                ),
                "unexpected error: {err:?}"
            );
        }
    }
}

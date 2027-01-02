// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{borrow::Cow, fmt::Formatter, str::FromStr, sync::Arc};

use arrow::array::{AsArray, Float32Builder};
use arrow_array::{Array, ArrayRef, FixedSizeListArray, Float32Array};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use backoff::backoff::Backoff;
use serde::{Deserialize, Serialize};
use tokio::{
    runtime::{Handle, RuntimeFlavor},
    task,
};

use crate::{Error, Result};

use super::{EmbeddingFunction, embed_present_texts};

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
/// Texts are sent in requests of at most 2,048 inputs and 300,000 tokens each, OpenAI's limits
/// for one request. Each text must stay within the model's own limit of 8,192 tokens.
///
/// Source rows with a null or empty text aren't sent, because OpenAI refuses them, and get a
/// null vector.
///
/// Direct calls require an active multithreaded Tokio runtime and return
/// [`Error::Runtime`] otherwise. Embedding writes also work on a
/// current-thread runtime because LanceDB runs them on a blocking worker.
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
        embed_present_texts(self, source, true, |source| {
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
        })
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

        let texts: Vec<&str> = match source.data_type() {
            DataType::Utf8 => source
                .as_string::<i32>()
                .into_iter()
                .map(|s| s.expect("we already asserted that the array is non-nullable"))
                .collect(),
            DataType::LargeUtf8 => source
                .as_string::<i64>()
                .into_iter()
                .map(|s| s.expect("we already asserted that the array is non-nullable"))
                .collect(),
            _ => unreachable!("This should not happen. We already checked the data type."),
        };

        let n_dims = self.model.ndims();
        let model = self.model.to_string();
        let client = reqwest::Client::builder().build().map_err(request_error)?;
        let base = self
            .api_base
            .as_deref()
            .unwrap_or("https://api.openai.com/v1");
        let url = format!("{}/embeddings", base.trim_end_matches('/'));
        let sizes = request_sizes(texts.iter().map(|text| text.len()));

        task::block_in_place(move || {
            handle.block_on(async {
                let mut values = Float32Builder::with_capacity(texts.len() * n_dims);
                let mut remaining = texts.as_slice();
                for size in sizes {
                    let (input, rest) = remaining.split_at(size);
                    remaining = rest;
                    let request = EmbeddingRequest {
                        model: &model,
                        input,
                        encoding_format: "float",
                    };
                    let data = self.request_embeddings(&client, &url, &request).await?;
                    let embeddings = ordered_embedding_values(&data, size, n_dims)?;
                    values.append_slice(embeddings.values());
                }
                Ok(values.finish())
            })
        })
    }

    async fn request_embeddings(
        &self,
        client: &reqwest::Client,
        url: &str,
        request: &EmbeddingRequest<'_>,
    ) -> Result<Vec<Embedding>> {
        let mut backoff = backoff::ExponentialBackoff::default();
        loop {
            let mut req = client.post(url).bearer_auth(&self.api_key).json(request);
            if let Some(org) = self.org_id.as_deref().filter(|id| !id.is_empty()) {
                req = req.header("OpenAI-Organization", org);
            }
            let response = req.send().await.map_err(request_error)?;
            let status = response.status();
            if status.is_success() {
                return Ok(response
                    .json::<EmbeddingResponse>()
                    .await
                    .map_err(request_error)?
                    .data);
            }

            let Ok(ApiErrorResponse { error }) = response.json().await else {
                return Err(request_error(status));
            };
            // OpenAI uses 429 for both temporary rate limits and exhausted billing quotas.
            if status == reqwest::StatusCode::TOO_MANY_REQUESTS
                && error.r#type.as_deref() != Some("insufficient_quota")
                && let Some(delay) = backoff.next_backoff()
            {
                tokio::time::sleep(delay).await;
                continue;
            }
            return Err(request_error(format_args!("{status}: {}", error.message)));
        }
    }
}

fn request_error(error: impl std::fmt::Display) -> Error {
    Error::Runtime {
        message: format!("OpenAI embed request failed: {error}"),
    }
}

#[derive(Serialize)]
struct EmbeddingRequest<'a> {
    model: &'a str,
    input: &'a [&'a str],
    encoding_format: &'a str,
}

#[derive(Deserialize)]
struct EmbeddingResponse {
    data: Vec<Embedding>,
}

#[derive(Deserialize)]
struct Embedding {
    index: u32,
    embedding: Vec<f32>,
}

#[derive(Deserialize)]
struct ApiErrorResponse {
    error: ApiError,
}

#[derive(Deserialize)]
struct ApiError {
    message: String,
    r#type: Option<String>,
}

/// The most inputs that one embedding request may hold.
const MAX_INPUTS_PER_REQUEST: usize = 2048;
/// The most tokens that one embedding request may hold, summed over its inputs.
const MAX_TOKENS_PER_REQUEST: usize = 300_000;
/// The most tokens of one input, for every OpenAI embedding model.
const MAX_TOKENS_PER_INPUT: usize = 8192;

/// How many of the texts with the given byte lengths go into each request, in order, so that
/// each request stays within OpenAI's limits.
///
/// A text has at most as many tokens as bytes, and more than [`MAX_TOKENS_PER_INPUT`] only if
/// OpenAI refuses it anyway. Its byte length, capped at that limit, bounds its tokens without a
/// tokenizer. This can send smaller requests than counting the tokens would.
fn request_sizes(byte_lengths: impl IntoIterator<Item = usize>) -> Vec<usize> {
    let mut sizes = Vec::new();
    let (mut count, mut tokens) = (0, 0);
    for len in byte_lengths {
        let bound = len.min(MAX_TOKENS_PER_INPUT);
        if count > 0 && (count == MAX_INPUTS_PER_REQUEST || tokens + bound > MAX_TOKENS_PER_REQUEST)
        {
            sizes.push(count);
            (count, tokens) = (0, 0);
        }
        count += 1;
        tokens += bound;
    }
    if count > 0 {
        sizes.push(count);
    }
    sizes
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
    for Embedding { index, embedding } in embeddings {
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
        if !embedding.iter().all(|v| v.is_finite()) {
            return Err(Error::Runtime {
                message: format!("OpenAI embedding at index {index} contains non-finite values"),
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
    use crate::test_utils::embeddings::first_values;
    use arrow_array::{LargeStringArray, StringArray};

    fn response_embedding(index: u32, embedding: &[f32]) -> Embedding {
        Embedding {
            index,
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
    fn response_embeddings_reject_non_finite_values() {
        for bad_value in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
            let response = [response_embedding(0, &[10.0, bad_value])];
            let err = ordered_embedding_values(&response, 1, 2).unwrap_err();
            assert!(
                matches!(err, Error::Runtime { message } if message.contains("non-finite")),
                "{bad_value}"
            );
        }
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

    #[test]
    fn requests_stay_within_openai_limits() {
        assert!(request_sizes([]).is_empty());
        assert_eq!(request_sizes([5; 2048]), [2048]);
        assert_eq!(request_sizes([5; 4097]), [2048, 2048, 1]);
        // 50 texts of 6,000 bytes fill the token budget exactly.
        assert_eq!(request_sizes([6000; 51]), [50, 1]);
        // A longer text counts as 8,192 tokens, the most that OpenAI accepts.
        assert_eq!(request_sizes([1_000_000; 37]), [36, 1]);
        // 36 such texts leave room for 5,088 more tokens.
        assert_eq!(request_sizes([vec![8192; 36], vec![5088]].concat()), [37]);
        assert_eq!(
            request_sizes([vec![8192; 36], vec![5089]].concat()),
            [36, 1]
        );
    }

    /// Answers embedding requests like OpenAI on a local port, until the test ends. Each vector
    /// starts with the number that its text starts with. Returns the API base and the number of
    /// inputs of each request so far.
    fn fake_openai() -> (String, Arc<std::sync::Mutex<Vec<usize>>>) {
        fake_openai_with_limit(None)
    }

    fn fake_openai_with_limit(
        mut first_error: Option<&'static str>,
    ) -> (String, Arc<std::sync::Mutex<Vec<usize>>>) {
        use std::io::{BufRead, BufReader, Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let api_base = format!("http://{}/v1", listener.local_addr().unwrap());
        let counts = Arc::new(std::sync::Mutex::new(Vec::new()));
        let seen = counts.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut reader = BufReader::new(stream.unwrap());
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert_eq!(line.trim(), "POST /v1/embeddings HTTP/1.1");
                let mut authorized = false;
                let mut organization = false;
                let mut content_length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    let line = line.to_ascii_lowercase();
                    if line == "\r\n" {
                        break;
                    }
                    authorized |= line.trim() == "authorization: bearer test";
                    organization |= line.trim() == "openai-organization: org-test";
                    if let Some(value) = line.strip_prefix("content-length:") {
                        content_length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; content_length];
                reader.read_exact(&mut body).unwrap();
                let request: serde_json::Value = serde_json::from_slice(&body).unwrap();
                assert!(authorized);
                assert_eq!(request["model"], "text-embedding-ada-002");
                assert_eq!(request["encoding_format"], "float");
                let inputs = request["input"].as_array().unwrap();
                seen.lock().unwrap().push(inputs.len());

                if let Some(kind) = first_error.take() {
                    assert!(organization);
                    let body =
                        serde_json::json!({"error": {"message": "limit reached", "type": kind}})
                            .to_string();
                    write!(reader.into_inner(), "HTTP/1.1 429 Too Many Requests\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).unwrap();
                    continue;
                }

                let data = inputs
                    .iter()
                    .enumerate()
                    .map(|(index, text)| {
                        let row = text.as_str().unwrap().split(' ').next().unwrap();
                        let mut embedding = vec![0.0f32; 1536];
                        embedding[0] = row.parse().unwrap();
                        serde_json::json!({
                            "object": "embedding",
                            "index": index,
                            "embedding": embedding,
                        })
                    })
                    .collect::<Vec<_>>();
                let response = serde_json::json!({
                    "object": "list",
                    "model": "text-embedding-ada-002",
                    "data": data,
                    "usage": {"prompt_tokens": 0, "total_tokens": 0},
                })
                .to_string();
                let mut stream = reader.into_inner();
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
                )
                .unwrap();
                write!(stream, "Content-Length: {}\r\n", response.len()).unwrap();
                write!(stream, "Connection: close\r\n\r\n{response}").unwrap();
            }
        });
        (api_base, counts)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn query_retries_rate_limits_but_not_exhausted_quota() {
        for kind in ["rate_limit_exceeded", "insufficient_quota"] {
            let (base, counts) = fake_openai_with_limit(Some(kind));
            let result = OpenAIEmbeddingFunction::new("test")
                .api_base(base)
                .org_id("org-test")
                .compute_query_embeddings(Arc::new(StringArray::from(vec!["7 query"])));
            if kind == "insufficient_quota" {
                assert!(
                    matches!(result, Err(Error::Runtime { message }) if message.contains("429") && message.contains("limit reached"))
                );
                assert_eq!(*counts.lock().unwrap(), [1]);
            } else {
                assert_eq!(
                    result
                        .unwrap()
                        .as_primitive::<arrow_array::types::Float32Type>()
                        .value(0),
                    7.0
                );
                assert_eq!(*counts.lock().unwrap(), [1, 1]);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn source_embeddings_are_split_into_requests_in_order() {
        let (api_base, counts) = fake_openai();
        // 51 texts of 6,000 bytes are more than one request may hold.
        let texts = (0..51)
            .map(|row| format!("{row:<6000}"))
            .collect::<Vec<_>>();
        let output = OpenAIEmbeddingFunction::new("test")
            .api_base(api_base)
            .compute_source_embeddings(Arc::new(StringArray::from(texts)))
            .unwrap();

        assert_eq!(*counts.lock().unwrap(), [50, 1]);
        let output = output.as_fixed_size_list();
        assert_eq!(output.len(), 51);
        for row in 0..51 {
            let vector = output.value(row);
            assert_eq!(
                vector
                    .as_primitive::<arrow_array::types::Float32Type>()
                    .value(0),
                row as f32
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn null_and_empty_texts_are_not_sent_and_get_null_vectors() {
        let texts = [Some("1 a"), None, Some(""), Some("4 b")];
        let sources: [ArrayRef; 2] = [
            Arc::new(StringArray::from(texts.to_vec())),
            Arc::new(LargeStringArray::from(texts.to_vec())),
        ];
        for source in sources {
            let (api_base, counts) = fake_openai();
            let function = OpenAIEmbeddingFunction::new("test").api_base(api_base);
            let output = function.compute_source_embeddings(source).unwrap();

            assert_eq!(*counts.lock().unwrap(), [2]);
            assert_eq!(output.data_type(), function.dest_type().unwrap().as_ref());
            assert_eq!(first_values(&output), [Some(1.0), None, None, Some(4.0)]);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn no_request_is_sent_without_texts() {
        let function = OpenAIEmbeddingFunction::new("test").api_base("invalid://offline");
        for texts in [vec![], vec![None, Some("")]] {
            let source = Arc::new(StringArray::from(texts.clone()));
            let output = function.compute_source_embeddings(source).unwrap();
            assert_eq!(output.data_type(), function.dest_type().unwrap().as_ref());
            assert_eq!(first_values(&output), vec![None; texts.len()]);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn null_queries_are_rejected() {
        let query = Arc::new(StringArray::from(vec![Some("1 a"), None]));
        let err = OpenAIEmbeddingFunction::new("test")
            .api_base("invalid://offline")
            .compute_query_embeddings(query)
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rows_without_text_are_written_with_null_vectors() {
        use crate::embeddings::EmbeddingDefinition;
        use crate::query::ExecutableQuery;
        use arrow_array::RecordBatch;
        use futures::TryStreamExt;

        let (api_base, _) = fake_openai();
        let function = OpenAIEmbeddingFunction::new("test").api_base(api_base);
        let db = crate::connect("memory://").execute().await.unwrap();
        db.embedding_registry()
            .register("openai", Arc::new(function))
            .unwrap();
        let batch = |texts: Vec<Option<&str>>| {
            let texts = Arc::new(StringArray::from(texts)) as ArrayRef;
            RecordBatch::try_from_iter_with_nullable([("text", texts, true)]).unwrap()
        };

        let table = db
            .create_table("docs", batch(vec![Some("1 a"), None]))
            .add_embedding(EmbeddingDefinition::new("text", "openai", Some("vector")))
            .unwrap()
            .execute()
            .await
            .unwrap();
        table
            .add(batch(vec![Some(""), Some("4 b"), None]))
            .execute()
            .await
            .unwrap();

        let batches: Vec<RecordBatch> = table
            .query()
            .execute()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let vectors: Vec<_> = batches
            .iter()
            .flat_map(|batch| first_values(&batch["vector"]))
            .collect();
        assert_eq!(vectors, [Some(1.0), None, None, Some(4.0), None]);
    }
}

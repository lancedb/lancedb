// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::{
    borrow::Cow,
    path::{Path, PathBuf},
    sync::Arc,
};

use super::{EmbeddingFunction, embed_present_texts};
use arrow::{
    array::{AsArray, PrimitiveBuilder},
    datatypes::{
        ArrowPrimitiveType, Float16Type, Float32Type, Float64Type, Int64Type, UInt8Type, UInt32Type,
    },
};
use arrow_array::{Array, FixedSizeListArray, PrimitiveArray};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use candle_core::{CpuStorage, Device, Layout, Storage, Tensor};
use candle_nn::VarBuilder;
use candle_transformers::models::bert::{BertModel, Config, DTYPE};
use hf_hub::{
    Repo, RepoType,
    api::sync::{Api, ApiError},
};
use tokenizers::{Encoding, PaddingParams, TruncationParams, tokenizer::Tokenizer};

/// Compute embeddings using huggingface sentence-transformers.
///
/// Source rows with a null text get a null vector.
///
/// Stable releases up to 0.43.0 and previews up to 0.43.0-beta.15 averaged in the padding that
/// the tokenizer adds (the default model's tokenizer pads every text to 128 tokens) and ignored
/// `normalize`. Embeddings from those versions differ from the ones this version computes, also
/// with `normalize(false)`. Before you search a table filled by one of those versions, or add
/// rows to it, recompute its embeddings with this version.
///
/// The previews 0.43.0-beta.16 to 0.43.0-beta.18 cut texts at the limit in `tokenizer.json`
/// instead of the model's `max_seq_length`: at 128 tokens instead of 256 with the default model.
/// In tables filled by them, recompute the embeddings of texts longer than the smaller of the two
/// limits.
///
/// The Python and TypeScript SDKs don't run this function. To search a table filled by this
/// version from them, use query vectors that match the table's: with the default model and
/// `normalize(true)`, the Python SDK's `sentence-transformers` function computes the same vectors
/// as this version.
pub struct SentenceTransformersEmbeddingsBuilder {
    /// The sentence-transformers model to use.
    /// Defaults to 'all-MiniLM-L6-v2'
    model: Option<String>,
    /// The device to use for computation.
    /// Defaults to 'cpu'
    device: Option<Device>,
    /// Defaults to true
    normalize: bool,
    n_dims: Option<usize>,
    revision: Option<String>,
    /// path to configuration file.
    /// Defaults to `config.json`
    config_path: Option<String>,
    /// path to tokenizer file.
    /// Defaults to `tokenizer.json`
    tokenizer_path: Option<String>,
    /// path to model file.
    /// Defaults to `model.safetensors`
    model_path: Option<String>,
    /// Padding parameters for the tokenizer.
    padding: Option<PaddingParams>,
}

pub struct SentenceTransformersEmbeddings {
    model: BertModel,
    tokenizer: Tokenizer,
    device: Device,
    normalize: bool,
    n_dims: Option<usize>,
}

impl std::fmt::Debug for SentenceTransformersEmbeddings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SentenceTransformersEmbeddings")
            .field("tokenizer", &self.tokenizer)
            .field("device", &self.device)
            .field("normalize", &self.normalize)
            .field("n_dims", &self.n_dims)
            .finish()
    }
}

impl Default for SentenceTransformersEmbeddingsBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl SentenceTransformersEmbeddingsBuilder {
    pub fn new() -> Self {
        Self {
            model: None,
            device: None,
            normalize: true,
            n_dims: None,
            revision: None,
            config_path: None,
            tokenizer_path: None,
            model_path: None,
            padding: None,
        }
    }

    /// Set the Hugging Face model to use, such as `intfloat/e5-small-v2`.
    /// Defaults to `all-MiniLM-L6-v2`
    ///
    /// A name without an organization is looked up under `sentence-transformers/`.
    ///
    /// Texts longer than the model's `max_seq_length` are cut off, as in the Python package.
    ///
    /// Note: the model has to be a BERT model that averages its token embeddings (mean pooling).
    /// The pooling set in the model's repository is not read.
    pub fn model<S: Into<String>>(mut self, name: S) -> Self {
        self.model = Some(name.into());
        self
    }

    /// The Hugging Face repository to load the model from.
    fn repo_id(&self) -> String {
        let name = self.model.as_deref().unwrap_or("all-MiniLM-L6-v2");
        if name.contains('/') {
            name.to_string()
        } else {
            format!("sentence-transformers/{}", name)
        }
    }

    pub fn device<D: Into<Device>>(mut self, device: D) -> Self {
        self.device = Some(device.into());
        self
    }

    /// Whether to scale each embedding to unit length.
    /// Defaults to true.
    pub fn normalize(mut self, normalize: bool) -> Self {
        self.normalize = normalize;
        self
    }

    /// If you know the number of dimensions of the embeddings, you can set it here.
    /// This will avoid a call to the model to determine the number of dimensions.
    pub fn ndims(mut self, n_dims: usize) -> Self {
        self.n_dims = Some(n_dims);
        self
    }

    /// If you want to use a specific revision of the model, you can set it here.
    pub fn revision<S: Into<String>>(mut self, revision: S) -> Self {
        self.revision = Some(revision.into());
        self
    }

    /// Set the path to the configuration file.
    /// Defaults to `config.json`
    ///
    /// Note: this is the path inside the huggingface repo, **NOT the path on disk**.
    pub fn config_path<S: Into<String>>(mut self, config: S) -> Self {
        self.config_path = Some(config.into());
        self
    }

    /// Set the path to the tokenizer file.
    /// Defaults to `tokenizer.json`
    ///
    /// Note: this is the path inside the huggingface repo, **NOT the path on disk**.
    pub fn tokenizer_path<S: Into<String>>(mut self, tokenizer: S) -> Self {
        self.tokenizer_path = Some(tokenizer.into());
        self
    }

    /// Set the path inside the huggingface repo to the model file.
    /// Defaults to `model.safetensors`
    ///
    /// Note: this is the path inside the huggingface repo, **NOT the path on disk**.
    ///
    /// Note: we currently only support a single model file.
    pub fn model_path<S: Into<String>>(mut self, model: S) -> Self {
        self.model_path = Some(model.into());
        self
    }

    pub fn build(mut self) -> crate::Result<SentenceTransformersEmbeddings> {
        let model_id = self.repo_id();
        let config = self.config_path.as_deref().unwrap_or("config.json");
        let tokenizer = self.tokenizer_path.as_deref().unwrap_or("tokenizer.json");
        let model_path = self.model_path.as_deref().unwrap_or("model.safetensors");
        let device = self.device.unwrap_or(Device::Cpu);

        let repo = if let Some(revision) = self.revision {
            Repo::with_revision(model_id.clone(), RepoType::Model, revision)
        } else {
            Repo::new(model_id.clone(), RepoType::Model)
        };

        let (config_filename, tokenizer_filename, weights_filename, max_seq_length) = {
            let hub = Api::new()?;
            let api = hub.repo(repo);
            let config_filename = api.get(config)?;
            let tokenizer = api.get(tokenizer)?;
            let weights = api.get(model_path)?;
            let max_seq_length = max_seq_length(&hub, &model_id, &config_filename, config)?;

            (config_filename, tokenizer, weights, max_seq_length)
        };

        let config: Config = std::fs::read_to_string(config_filename)
            .map_err(|e| crate::Error::Runtime {
                message: format!("Error reading config file: {}", e),
            })
            .and_then(|s| {
                serde_json::from_str(&s).map_err(|e| crate::Error::Runtime {
                    message: format!("Error deserializing config file: {}", e),
                })
            })?;
        let mut tokenizer =
            Tokenizer::from_file(tokenizer_filename).map_err(|e| crate::Error::Runtime {
                message: format!("Error loading tokenizer: {}", e),
            })?;
        if self.padding.is_some() {
            tokenizer.with_padding(self.padding.take());
        }
        limit_tokens(
            &mut tokenizer,
            max_seq_length,
            config.max_position_embeddings,
        )?;

        let vb =
            unsafe { VarBuilder::from_mmaped_safetensors(&[weights_filename], DTYPE, &device)? };
        let model = BertModel::load(vb, &config)?;
        Ok(SentenceTransformersEmbeddings {
            model,
            tokenizer,
            device,
            normalize: self.normalize,
            n_dims: self.n_dims,
        })
    }
}

const SENTENCE_CONFIG: &str = "sentence_bert_config.json";

/// The commit that `cached_file` comes from, its folder `snapshots/<commit>` in the cache, and
/// the file that marks `SENTENCE_CONFIG` as missing from it. The marker is the one that Python's
/// `huggingface_hub` uses: `.no_exist/<commit>/<file>`, next to `snapshots`.
fn cached_commit<'a>(cached_file: &'a Path, name: &str) -> Option<(&'a str, &'a Path, PathBuf)> {
    let snapshot = cached_file
        .ancestors()
        .nth(Path::new(name).components().count())?;
    let commit = snapshot.file_name()?.to_str()?;
    let model_dir = snapshot.ancestors().nth(2)?;
    let missing = model_dir
        .join(".no_exist")
        .join(commit)
        .join(SENTENCE_CONFIG);
    Some((commit, snapshot, missing))
}

/// The model's `max_seq_length`, which sentence-transformers keeps in its own config file.
///
/// It comes from the commit that `config_file` was cached from, so that a 404 holds for exactly
/// that commit. hf-hub doesn't cache that a file is missing, so the 404 is recorded for later
/// offline builds.
fn max_seq_length(
    hub: &Api,
    model_id: &str,
    config_file: &Path,
    config_name: &str,
) -> crate::Result<Option<usize>> {
    let (commit, snapshot, missing) =
        cached_commit(config_file, config_name).ok_or_else(|| crate::Error::Runtime {
            message: format!(
                "Unexpected path of a cached file: {}",
                config_file.display()
            ),
        })?;
    let cached = snapshot.join(SENTENCE_CONFIG);
    let path = if cached.exists() {
        cached
    } else if missing.exists() {
        return Ok(None);
    } else {
        let repo = Repo::with_revision(model_id.to_string(), RepoType::Model, commit.to_string());
        match hub.repo(repo).get(SENTENCE_CONFIG) {
            Ok(path) => path,
            // Any other 404, such as RepoNotFound, says nothing about the file.
            Err(ApiError::RequestError(e))
                if matches!(&*e, ureq::Error::Status(404, r)
                    if r.header("x-error-code") == Some("EntryNotFound")) =>
            {
                if let Err(e) = std::fs::create_dir_all(missing.parent().unwrap_or(&missing))
                    .and_then(|_| std::fs::write(&missing, ""))
                {
                    log::warn!("Could not cache that {} is missing: {}", SENTENCE_CONFIG, e);
                }
                return Ok(None);
            }
            Err(e) => return Err(e.into()),
        }
    };
    let config: serde_json::Value = std::fs::read_to_string(path)
        .map_err(|e| crate::Error::Runtime {
            message: format!("Error reading sentence-transformers config file: {}", e),
        })
        .and_then(|s| {
            serde_json::from_str(&s).map_err(|e| crate::Error::Runtime {
                message: format!(
                    "Error deserializing sentence-transformers config file: {}",
                    e
                ),
            })
        })?;
    Ok(config["max_seq_length"].as_u64().map(|n| n as usize))
}

/// Cut texts at `max_seq_length` tokens, or at the tokenizer's own limit if the model sets none,
/// and never beyond the positions the model has embeddings for.
fn limit_tokens(
    tokenizer: &mut Tokenizer,
    max_seq_length: Option<usize>,
    max_positions: usize,
) -> crate::Result<()> {
    let truncation = tokenizer.get_truncation().cloned();
    let max_length = max_seq_length
        .or(truncation.as_ref().map(|t| t.max_length))
        .map_or(max_positions, |n| n.min(max_positions));
    tokenizer
        .with_truncation(Some(TruncationParams {
            max_length,
            ..truncation.unwrap_or_default()
        }))
        .map_err(|e| crate::Error::Runtime {
            message: format!("Error limiting texts to {} tokens: {}", max_length, e),
        })?;
    Ok(())
}

impl SentenceTransformersEmbeddings {
    pub fn builder() -> SentenceTransformersEmbeddingsBuilder {
        SentenceTransformersEmbeddingsBuilder::new()
    }

    fn ndims(&self) -> crate::Result<usize> {
        if let Some(n_dims) = self.n_dims {
            Ok(n_dims)
        } else {
            Ok(self.compute_ndims_and_dtype()?.0)
        }
    }

    fn compute_ndims_and_dtype(&self) -> crate::Result<(usize, DataType)> {
        let token = self.tokenizer.encode("hello", true).unwrap();
        let token = token.get_ids().to_vec();
        let input_ids = Tensor::new(vec![token], &self.device)?;

        let token_type_ids = input_ids.zeros_like()?;

        let embeddings = self
            .model
            .forward(&input_ids, &token_type_ids, None)
            // TODO: it'd be nice to support other devices
            .and_then(|output| output.to_device(&Device::Cpu))?;

        let (_, _, n_dims) = embeddings.dims3().unwrap();
        let (storage, _) = embeddings.storage_and_layout();
        let dtype = match &*storage {
            Storage::Cpu(CpuStorage::U8(_)) => DataType::UInt8,
            Storage::Cpu(CpuStorage::U32(_)) => DataType::UInt32,
            Storage::Cpu(CpuStorage::I64(_)) => DataType::Int64,
            Storage::Cpu(CpuStorage::F16(_)) => DataType::Float16,
            Storage::Cpu(CpuStorage::F32(_)) => DataType::Float32,
            Storage::Cpu(CpuStorage::F64(_)) => DataType::Float64,
            Storage::Cpu(CpuStorage::BF16(_)) => {
                return Err(crate::Error::Runtime {
                    message: "unsupported data type".to_string(),
                });
            }
            _ => unreachable!("we already moved the tensor to the CPU device"),
        };
        Ok((n_dims, dtype))
    }

    /// Token ids and attention mask of one text, padded to `target_len` when
    /// the tokenizer does not apply batch padding itself. The mask is 0 for padding.
    fn token_tensors(
        &self,
        encoding: &Encoding,
        target_len: usize,
        pad_id: u32,
    ) -> crate::Result<(Tensor, Tensor)> {
        let ids = encoding.get_ids();
        let mask = encoding.get_attention_mask();
        if ids.len() >= target_len {
            return Ok((
                Tensor::new(ids, &self.device)?,
                Tensor::new(mask, &self.device)?,
            ));
        }
        let mut padded_ids = Vec::with_capacity(target_len);
        padded_ids.extend_from_slice(ids);
        padded_ids.resize(target_len, pad_id);
        let mut padded_mask = Vec::with_capacity(target_len);
        padded_mask.extend_from_slice(mask);
        padded_mask.resize(target_len, 0);
        Ok((
            Tensor::new(padded_ids.as_slice(), &self.device)?,
            Tensor::new(padded_mask.as_slice(), &self.device)?,
        ))
    }

    /// Mean of each text's token embeddings, leaving out padding.
    fn embed_tokens(
        &self,
        token_ids: &[Tensor],
        attention_masks: &[Tensor],
    ) -> candle_core::Result<Tensor> {
        let token_ids = Tensor::stack(token_ids, 0)?;
        let attention_mask = Tensor::stack(attention_masks, 0)?;
        let token_type_ids = token_ids.zeros_like()?;
        let hidden = self
            .model
            .forward(&token_ids, &token_type_ids, Some(&attention_mask))?;

        let mask = attention_mask.to_dtype(hidden.dtype())?.unsqueeze(2)?;
        let n_tokens = mask.sum(1)?.maximum(1e-9)?;
        let mean = hidden
            .broadcast_mul(&mask)?
            .sum(1)?
            .broadcast_div(&n_tokens)?;
        if !self.normalize {
            return Ok(mean);
        }
        let norm = mean.sqr()?.sum_keepdim(1)?.sqrt()?.maximum(1e-12)?;
        mean.broadcast_div(&norm)
    }

    fn compute_inner(&self, source: Arc<dyn Array>) -> crate::Result<(Arc<dyn Array>, DataType)> {
        if source.is_nullable() {
            return Err(crate::Error::InvalidInput {
                message: "Expected non-nullable data type".to_string(),
            });
        }
        if !matches!(source.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
            return Err(crate::Error::InvalidInput {
                message: "Expected Utf8 data type".to_string(),
            });
        }
        let check_nulls = |source: &dyn Array| {
            if source.null_count() > 0 {
                return Err(crate::Error::Runtime {
                    message: "null values not supported".to_string(),
                });
            }
            Ok(())
        };
        let texts: Vec<&str> = match source.data_type() {
            DataType::Utf8 => {
                check_nulls(&*source)?;
                source
                    .as_string::<i32>()
                    .into_iter()
                    .map(|v| v.unwrap())
                    .collect()
            }
            DataType::LargeUtf8 => {
                check_nulls(&*source)?;
                source
                    .as_string::<i64>()
                    .into_iter()
                    .map(|v| v.unwrap())
                    .collect()
            }
            DataType::Utf8View => {
                return Err(crate::Error::Runtime {
                    message: "Utf8View not yet implemented".to_string(),
                });
            }
            _ => {
                return Err(crate::Error::Runtime {
                    message: "invalid type".to_string(),
                });
            }
        };
        if texts.is_empty() {
            let (_, dtype) = self.compute_ndims_and_dtype()?;
            return Ok((arrow_array::new_empty_array(&dtype), dtype));
        }
        let encodings =
            self.tokenizer
                .encode_batch(texts, true)
                .map_err(|e| crate::Error::Runtime {
                    message: format!("failed to encode batch: {}", e),
                })?;
        let max_len = encodings.iter().map(Encoding::len).max().unwrap_or(0);
        let pad_id = self.tokenizer.get_padding().map_or(0, |p| p.pad_id);
        let (token_ids, attention_masks): (Vec<_>, Vec<_>) = encodings
            .iter()
            .map(|encoding| self.token_tensors(encoding, max_len, pad_id))
            .collect::<crate::Result<(Vec<_>, Vec<_>)>>()?;

        let embeddings = self
            .embed_tokens(&token_ids, &attention_masks)
            // TODO: it'd be nice to support other devices
            .and_then(|embeddings| embeddings.to_device(&Device::Cpu))
            .map_err(|e| crate::Error::Runtime {
                message: format!("failed to compute embeddings: {}", e),
            })?;
        let dims = embeddings.shape().dims().len();
        let (arr, dtype): (Arc<dyn Array>, DataType) = match dims {
            2 => {
                let (d1, d2) = embeddings.dims2().map_err(|e| crate::Error::Runtime {
                    message: format!("failed to get embeddings dimensions: {}", e),
                })?;
                let (storage, layout) = embeddings.storage_and_layout();
                match &*storage {
                    Storage::Cpu(CpuStorage::U8(data)) => {
                        let data: &[u8] = data.as_slice();
                        let arr = from_cpu_storage::<UInt8Type>(data, layout, &embeddings, d1, d2);

                        (Arc::new(arr), DataType::UInt8)
                    }
                    Storage::Cpu(CpuStorage::U32(data)) => (
                        Arc::new(from_cpu_storage::<UInt32Type>(
                            data,
                            layout,
                            &embeddings,
                            d1,
                            d2,
                        )),
                        DataType::UInt32,
                    ),
                    Storage::Cpu(CpuStorage::I64(data)) => (
                        Arc::new(from_cpu_storage::<Int64Type>(
                            data,
                            layout,
                            &embeddings,
                            d1,
                            d2,
                        )),
                        DataType::Int64,
                    ),
                    Storage::Cpu(CpuStorage::F16(data)) => (
                        Arc::new(from_cpu_storage::<Float16Type>(
                            data,
                            layout,
                            &embeddings,
                            d1,
                            d2,
                        )),
                        DataType::Float16,
                    ),
                    Storage::Cpu(CpuStorage::F32(data)) => (
                        Arc::new(from_cpu_storage::<Float32Type>(
                            data,
                            layout,
                            &embeddings,
                            d1,
                            d2,
                        )),
                        DataType::Float32,
                    ),
                    Storage::Cpu(CpuStorage::F64(data)) => (
                        Arc::new(from_cpu_storage::<Float64Type>(
                            data,
                            layout,
                            &embeddings,
                            d1,
                            d2,
                        )),
                        DataType::Float64,
                    ),
                    Storage::Cpu(CpuStorage::BF16(_)) => {
                        panic!("Unsupported storage type: BF16")
                    }
                    _ => unreachable!("Only CPU storage currently supported"),
                }
            }
            n_dims => todo!("Only 2 dimensions supported, got {}", n_dims),
        };
        Ok((arr, dtype))
    }
}

impl EmbeddingFunction for SentenceTransformersEmbeddings {
    fn name(&self) -> &str {
        "sentence-transformers"
    }

    fn source_type(&self) -> crate::Result<std::borrow::Cow<'_, arrow_schema::DataType>> {
        Ok(Cow::Owned(DataType::Utf8))
    }

    fn dest_type(&self) -> crate::Result<std::borrow::Cow<'_, arrow_schema::DataType>> {
        let (n_dims, dtype) = self.compute_ndims_and_dtype()?;
        Ok(Cow::Owned(DataType::new_fixed_size_list(
            dtype,
            n_dims as i32,
            false,
        )))
    }

    fn compute_source_embeddings(&self, source: Arc<dyn Array>) -> crate::Result<Arc<dyn Array>> {
        embed_present_texts(self, source, false, |source| {
            let len = source.len();
            let n_dims = self.ndims()?;
            let (inner, dtype) = self.compute_inner(source)?;

            let fsl = DataType::new_fixed_size_list(dtype, n_dims as i32, false);

            // We can't use the FixedSizeListBuilder here because it always adds a null bitmap
            // and we want to explicitly work with non-nullable arrays.
            let array_data = ArrayData::builder(fsl)
                .len(len)
                .add_child_data(inner.into_data())
                .build()?;

            Ok(Arc::new(FixedSizeListArray::from(array_data)))
        })
    }

    fn compute_query_embeddings(&self, input: Arc<dyn Array>) -> crate::Result<Arc<dyn Array>> {
        let (arr, _) = self.compute_inner(input)?;
        Ok(arr)
    }
}

fn from_cpu_storage<T: ArrowPrimitiveType>(
    buffer: &[T::Native],
    layout: &Layout,
    embeddings: &Tensor,
    dim1: usize,
    dim2: usize,
) -> PrimitiveArray<T> {
    let mut builder = PrimitiveBuilder::<T>::with_capacity(dim1 * dim2);

    match layout.contiguous_offsets() {
        Some((o1, o2)) => {
            let data = &buffer[o1..o2];
            builder.append_slice(data);
            builder.finish()
        }
        None => {
            let mut src_index = embeddings.strided_index();

            for _idx_row in 0..dim1 {
                let row = (0..dim2)
                    .map(|_| buffer[src_index.next().unwrap()])
                    .collect::<Vec<_>>();
                builder.append_slice(&row);
            }
            builder.finish()
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
    };

    use super::*;
    use arrow_array::StringArray;
    use candle_nn::VarMap;
    use hf_hub::{Cache, api::sync::ApiBuilder};
    use tokenizers::{
        PaddingStrategy, models::wordlevel::WordLevel, pre_tokenizers::whitespace::Whitespace,
    };

    /// A small randomly initialized model. Instances that share `weights` differ
    /// only in padding and normalization.
    fn test_model(
        weights: &VarMap,
        padded_len: usize,
        normalize: bool,
    ) -> SentenceTransformersEmbeddings {
        let vocab = ["[PAD]", "[UNK]", "red", "apple"]
            .into_iter()
            .zip(0u32..)
            .map(|(word, id)| (word.to_string(), id))
            .collect();
        let words = WordLevel::builder()
            .vocab(vocab)
            .unk_token("[UNK]".to_string())
            .build()
            .unwrap();
        let mut tokenizer = Tokenizer::new(words);
        tokenizer.with_pre_tokenizer(Whitespace {});
        tokenizer.with_padding(Some(PaddingParams {
            strategy: PaddingStrategy::Fixed(padded_len),
            ..Default::default()
        }));

        let config = Config {
            vocab_size: 4,
            hidden_size: 8,
            num_hidden_layers: 1,
            num_attention_heads: 2,
            intermediate_size: 16,
            max_position_embeddings: 16,
            ..Default::default()
        };
        let vb = VarBuilder::from_varmap(weights, DTYPE, &Device::Cpu);
        SentenceTransformersEmbeddings {
            model: BertModel::load(vb, &config).unwrap(),
            tokenizer,
            device: Device::Cpu,
            normalize,
            n_dims: None,
        }
    }

    fn embed(model: &SentenceTransformersEmbeddings, text: &str) -> Vec<f32> {
        let source = Arc::new(StringArray::from(vec![text]));
        let embedding = model.compute_query_embeddings(source).unwrap();
        embedding.as_primitive::<Float32Type>().values().to_vec()
    }

    fn assert_close(actual: &[f32], expected: &[f32]) {
        assert_eq!(actual.len(), expected.len());
        for (a, e) in actual.iter().zip(expected) {
            assert!((a - e).abs() < 1e-5, "{actual:?} != {expected:?}");
        }
    }

    #[test]
    fn model_name_with_organization_is_used_as_is() {
        for name in [
            "sentence-transformers/all-MiniLM-L6-v2",
            "intfloat/e5-small-v2",
        ] {
            let builder = SentenceTransformersEmbeddings::builder().model(name);
            assert_eq!(builder.repo_id(), name);
        }
    }

    #[test]
    fn model_name_without_organization_uses_sentence_transformers() {
        let builder = SentenceTransformersEmbeddings::builder();
        assert_eq!(builder.repo_id(), "sentence-transformers/all-MiniLM-L6-v2");
        assert_eq!(
            builder.model("paraphrase-MiniLM-L6-v2").repo_id(),
            "sentence-transformers/paraphrase-MiniLM-L6-v2"
        );
    }

    #[test]
    fn padding_does_not_change_embeddings() {
        let weights = VarMap::new();
        let unpadded = embed(&test_model(&weights, 2, false), "red apple");
        let padded = embed(&test_model(&weights, 16, false), "red apple");
        assert_close(&padded, &unpadded);
    }

    #[test]
    fn normalize_scales_embeddings_to_unit_length() {
        let weights = VarMap::new();
        let raw = embed(&test_model(&weights, 16, false), "red apple");
        let normalized = embed(&test_model(&weights, 16, true), "red apple");

        let norm = raw.iter().map(|v| v * v).sum::<f32>().sqrt();
        assert!(
            (norm - 1.0).abs() > 1e-3,
            "raw embedding already has unit length"
        );
        let expected = raw.iter().map(|v| v / norm).collect::<Vec<_>>();
        assert_close(&normalized, &expected);
    }

    #[test]
    fn variable_length_batch_succeeds_with_batch_longest_and_unpadded_tokenizers() {
        let weights = VarMap::new();
        let mut batch_longest = test_model(&weights, 2, false);
        batch_longest.tokenizer.with_padding(Some(PaddingParams {
            strategy: PaddingStrategy::BatchLongest,
            ..Default::default()
        }));

        let mut unpadded = test_model(&weights, 2, false);
        unpadded.tokenizer.with_padding(None);

        let expected_first = embed(&unpadded, "red");
        let expected_second = embed(&unpadded, "red apple");

        for model in [&batch_longest, &unpadded] {
            let batch = Arc::new(StringArray::from(vec!["red", "red apple"]));
            let output = model.compute_source_embeddings(batch).unwrap();
            let list = output.as_fixed_size_list();
            assert_eq!(list.len(), 2);
            let first = list.value(0);
            let second = list.value(1);
            assert_close(
                first.as_primitive::<Float32Type>().values(),
                &expected_first,
            );
            assert_close(
                second.as_primitive::<Float32Type>().values(),
                &expected_second,
            );
        }
    }

    #[test]
    fn long_texts_are_cut_at_the_token_limit() {
        let weights = VarMap::new();
        // The test model has 16 positions. "red apple" is two tokens.
        for (max_seq_length, tokenizer_limit, expected) in [
            (None, None, 16),
            (None, Some(8), 8),
            (Some(12), Some(8), 12),
            (Some(4), None, 4),
            (Some(64), None, 16),
        ] {
            let mut model = test_model(&weights, 2, false);
            model
                .tokenizer
                .with_truncation(tokenizer_limit.map(|max_length| TruncationParams {
                    max_length,
                    ..Default::default()
                }))
                .unwrap();
            limit_tokens(&mut model.tokenizer, max_seq_length, 16).unwrap();

            let long = embed(&model, &"red apple ".repeat(20));
            let cut = embed(&model, &"red apple ".repeat(expected / 2));
            assert_close(&long, &cut);
            let shorter = embed(&model, &"red apple ".repeat(expected / 2 - 1));
            assert!(long != shorter, "cut before {expected} tokens");
        }
    }

    /// A cache with these files of `org/model`, whose `main` was at commit `aaa`.
    fn cached_model(files: &[(&str, &str)]) -> (tempfile::TempDir, PathBuf) {
        let cache = tempfile::tempdir().unwrap();
        let model_dir = cache.path().join("models--org--model");
        for (file, content) in [("refs/main", "aaa")].iter().chain(files) {
            let file = model_dir.join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, content).unwrap();
        }
        (cache, model_dir)
    }

    fn hub(cache: &tempfile::TempDir, endpoint: String) -> Api {
        ApiBuilder::from_cache(Cache::new(cache.path().into()))
            .with_endpoint(endpoint)
            .build()
            .unwrap()
    }

    #[test]
    fn missing_sentence_config_is_remembered_offline() {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let (cache, model_dir) = cached_model(&[("snapshots/aaa/sub/config.json", "{}")]);
        let hub = hub(&cache, format!("http://{}", server.local_addr().unwrap()));
        let config = hub
            .model("org/model".into())
            .get("sub/config.json")
            .unwrap();
        let limit = || max_seq_length(&hub, "org/model", &config, "sub/config.json");
        let missing = model_dir.join(".no_exist/aaa/sentence_bert_config.json");

        // The server closes this connection without an answer, which says nothing about the file.
        let failing = std::thread::spawn(move || {
            drop(server.accept().unwrap());
            server
        });
        assert!(limit().is_err());
        assert!(!missing.exists());

        let server = failing.join().unwrap();
        let not_found = |server: TcpListener, code: &'static str| {
            std::thread::spawn(move || {
                let (mut stream, _) = server.accept().unwrap();
                let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
                let request = lines.next().unwrap().unwrap();
                while !lines.next().unwrap().unwrap().is_empty() {}
                write!(
                    stream,
                    "HTTP/1.1 404 Not Found\r\nX-Error-Code: {code}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .unwrap();
                (server, request)
            })
        };
        // Without access to the repository, the file may still exist.
        let no_access = not_found(server, "RepoNotFound");
        assert!(limit().is_err());
        assert!(!missing.exists());

        let (server, _) = no_access.join().unwrap();
        let no_file = not_found(server, "EntryNotFound");
        assert_eq!(limit().unwrap(), None);
        // The 404 is about the cached commit, not about whatever `main` is now.
        let (server, request) = no_file.join().unwrap();
        drop(server);
        assert!(request.contains("/org/model/resolve/aaa/sentence_bert_config.json"));
        assert!(missing.exists());

        // The server is gone now.
        assert_eq!(limit().unwrap(), None);
        std::fs::remove_file(&missing).unwrap();
        assert!(limit().is_err());
    }

    #[test]
    fn cached_sentence_config_is_read_offline() {
        let (cache, _) = cached_model(&[
            ("snapshots/aaa/config.json", "{}"),
            (
                "snapshots/aaa/sentence_bert_config.json",
                r#"{"max_seq_length": 256}"#,
            ),
        ]);
        let gone = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let hub = hub(&cache, format!("http://{gone}"));
        let config = hub.model("org/model".into()).get("config.json").unwrap();
        assert_eq!(
            max_seq_length(&hub, "org/model", &config, "config.json").unwrap(),
            Some(256)
        );
    }

    #[test]
    fn empty_input_returns_empty_embeddings() {
        let weights = VarMap::new();
        let model = test_model(&weights, 2, false);
        let empty = Arc::new(StringArray::from(Vec::<&str>::new()));

        let source_out = model.compute_source_embeddings(empty.clone()).unwrap();
        assert_eq!(source_out.len(), 0);
        assert_eq!(source_out.data_type(), model.dest_type().unwrap().as_ref());

        let query_out = model.compute_query_embeddings(empty).unwrap();
        assert_eq!(query_out.len(), 0);
        assert_eq!(query_out.data_type(), &DataType::Float32);
    }

    #[test]
    fn null_texts_get_null_vectors() {
        let model = test_model(&VarMap::new(), 2, false);
        let source = Arc::new(StringArray::from(vec![
            Some("red"),
            None,
            Some("red apple"),
        ]));
        let output = model.compute_source_embeddings(source.clone()).unwrap();
        assert_eq!(output.data_type(), model.dest_type().unwrap().as_ref());
        let vectors = output.as_fixed_size_list();
        assert_eq!(vectors.len(), 3);
        assert!(vectors.is_null(1));
        for (row, text) in [(0, "red"), (2, "red apple")] {
            assert!(vectors.is_valid(row));
            let vector = vectors.value(row);
            assert_close(
                vector.as_primitive::<Float32Type>().values(),
                &embed(&model, text),
            );
        }

        let nulls = Arc::new(StringArray::new_null(2));
        let output = model.compute_source_embeddings(nulls).unwrap();
        assert_eq!(output.data_type(), model.dest_type().unwrap().as_ref());
        assert_eq!(output.null_count(), 2);

        assert!(model.compute_query_embeddings(source).is_err());
    }
}

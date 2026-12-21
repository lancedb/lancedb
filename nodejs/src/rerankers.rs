// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use async_trait::async_trait;
use napi::{bindgen_prelude::*, threadsafe_function::ThreadsafeFunction};
use napi_derive::napi;

use lancedb::Error;
use lancedb::arrow::arrow_select::concat::concat_batches;
use lancedb::ipc::{
    batches_to_ipc_file, ipc_file_to_batches, ipc_file_to_schema, schema_to_ipc_file,
};
use lancedb::rerankers::Reranker as LanceDBReranker;

use crate::error::NapiErrorExt;

type RerankFn<Args> = ThreadsafeFunction<Args, Promise<Buffer>, Args, Status, false, true>;

/// Reranker implementation that "wraps" a NodeJS Reranker implementation.
/// This contains references to the callbacks that can be used to invoke the
/// reranking methods on the NodeJS implementation and handles serializing the
/// record batches to Arrow IPC buffers.
pub struct Reranker {
    rerank_hybrid: RerankFn<RerankHybridCallbackArgs>,
    rerank_vector: Option<RerankFn<RerankVectorCallbackArgs>>,
    output_schema: Option<RerankFn<Buffer>>,
    rerank_fts: Option<RerankFn<RerankFtsCallbackArgs>>,
    restore_original_scores: bool,
    use_default_hybrid_rank_window: bool,
}

impl Reranker {
    pub fn new(
        rerank_hybrid: Function<RerankHybridCallbackArgs, Promise<Buffer>>,
        rerank_vector: Option<Function<RerankVectorCallbackArgs, Promise<Buffer>>>,
        output_schema: Option<Function<Buffer, Promise<Buffer>>>,
        rerank_fts: Option<Function<RerankFtsCallbackArgs, Promise<Buffer>>>,
        restore_original_scores: bool,
        use_default_hybrid_rank_window: bool,
    ) -> napi::Result<Self> {
        let rerank_hybrid = rerank_hybrid
            .build_threadsafe_function()
            .weak::<true>()
            .build()?;
        let rerank_vector = rerank_vector
            .map(|callback| callback.build_threadsafe_function().weak::<true>().build())
            .transpose()?;
        let output_schema = output_schema
            .map(|callback| callback.build_threadsafe_function().weak::<true>().build())
            .transpose()?;
        let rerank_fts = rerank_fts
            .map(|callback| callback.build_threadsafe_function().weak::<true>().build())
            .transpose()?;
        Ok(Self {
            rerank_hybrid,
            rerank_vector,
            output_schema,
            rerank_fts,
            restore_original_scores,
            use_default_hybrid_rank_window,
        })
    }
}

#[async_trait]
impl LanceDBReranker for Reranker {
    fn restore_original_scores(&self) -> bool {
        self.restore_original_scores
    }

    fn use_default_hybrid_rank_window(&self) -> bool {
        self.use_default_hybrid_rank_window
    }

    async fn output_schema(&self, input: &SchemaRef) -> lancedb::Result<Option<SchemaRef>> {
        let Some(callback) = &self.output_schema else {
            return Ok(None);
        };
        let input = Buffer::from(schema_to_ipc_file(input.as_ref())?);
        let output = callback_buffer(callback.call_async(input).await).await?;
        Ok(Some(ipc_file_to_schema(output.to_vec())?))
    }

    async fn rerank_vector(
        &self,
        query: &str,
        vec_results: RecordBatch,
    ) -> lancedb::Result<RecordBatch> {
        let callback = self
            .rerank_vector
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "the reranker does not implement rerankVector".into(),
            })?;
        let args = RerankVectorCallbackArgs {
            query: query.to_string(),
            vec_results: record_batch_to_buffer(vec_results)?,
        };
        let buffer = callback_buffer(callback.call_async(args).await).await?;
        buffer_to_record_batch(buffer)
    }

    async fn rerank_fts(
        &self,
        query: &str,
        fts_results: RecordBatch,
    ) -> lancedb::Result<RecordBatch> {
        let callback = self
            .rerank_fts
            .as_ref()
            .ok_or_else(|| Error::NotSupported {
                message: "the reranker does not implement rerankFts".into(),
            })?;
        let args = RerankFtsCallbackArgs {
            query: query.to_string(),
            fts_results: record_batch_to_buffer(fts_results)?,
        };
        let buffer = callback_buffer(callback.call_async(args).await).await?;
        buffer_to_record_batch(buffer)
    }

    async fn rerank_hybrid(
        &self,
        query: &str,
        vector_results: RecordBatch,
        fts_results: RecordBatch,
    ) -> lancedb::Result<RecordBatch> {
        let args = RerankHybridCallbackArgs {
            query: query.to_string(),
            vec_results: record_batch_to_buffer(vector_results)?,
            fts_results: record_batch_to_buffer(fts_results)?,
        };
        let buffer = callback_buffer(self.rerank_hybrid.call_async(args).await).await?;
        buffer_to_record_batch(buffer)
    }
}

impl std::fmt::Debug for Reranker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("NodeJSRerankerWrapper")
    }
}

#[napi(object)]
pub struct RerankHybridCallbackArgs {
    pub query: String,
    pub vec_results: Buffer,
    pub fts_results: Buffer,
}

#[napi(object)]
pub struct RerankVectorCallbackArgs {
    pub query: String,
    pub vec_results: Buffer,
}

#[napi(object)]
pub struct RerankFtsCallbackArgs {
    pub query: String,
    pub fts_results: Buffer,
}

async fn callback_buffer(result: napi::Result<Promise<Buffer>>) -> lancedb::Result<Buffer> {
    let to_error = |error: napi::Error| Error::Runtime {
        message: format!(
            "napi error status={}, reason={}",
            error.status, error.reason
        ),
    };
    result.map_err(to_error)?.await.map_err(to_error)
}

fn record_batch_to_buffer(batch: RecordBatch) -> lancedb::Result<Buffer> {
    Ok(Buffer::from(batches_to_ipc_file(&[batch])?))
}

fn buffer_to_record_batch(buffer: Buffer) -> lancedb::Result<RecordBatch> {
    let mut reader = ipc_file_to_batches(buffer.to_vec())?;
    // Arrow JS can write a zero-row result as an IPC file with only its schema.
    Ok(reader
        .next()
        .transpose()?
        .unwrap_or_else(|| RecordBatch::new_empty(reader.schema())))
}

fn buffer_to_concatenated_batch(buffer: Buffer) -> lancedb::Result<RecordBatch> {
    let reader = ipc_file_to_batches(buffer.to_vec())?;
    let schema = reader.schema();
    let batches = reader.collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(concat_batches(&schema, &batches)?)
}

/// Wrapper around rust RRFReranker
#[napi]
pub struct RRFReranker {
    inner: lancedb::rerankers::rrf::RRFReranker,
}

#[napi]
impl RRFReranker {
    #[napi]
    pub async fn try_new(k: &[f32]) -> Result<Self> {
        let k = k
            .first()
            .copied()
            .ok_or(Error::InvalidInput {
                message: "must supply RRF Reranker constructor arg 'k'".to_string(),
            })
            .default_error()?;

        if !k.is_finite() || k <= 0.0 {
            return Err(Error::InvalidInput {
                message: format!("RRF Reranker k must be a finite number greater than 0, got {k}"),
            })
            .default_error();
        }

        Ok(Self {
            inner: lancedb::rerankers::rrf::RRFReranker::new(k),
        })
    }

    #[napi]
    pub async fn rerank_vector(&self, query: String, vec_results: Buffer) -> Result<Buffer> {
        let vec_results = buffer_to_record_batch(vec_results).default_error()?;
        let result = self
            .inner
            .rerank_vector(&query, vec_results)
            .await
            .default_error()?;
        record_batch_to_buffer(result).default_error()
    }

    #[napi]
    pub async fn rerank_multivector(
        &self,
        results: Vec<Buffer>,
        deduplicate: bool,
    ) -> Result<Buffer> {
        // An Arrow table can span many IPC batches. Each table is one
        // ranking, so a batch boundary must not restart its ranks.
        let lists = results
            .into_iter()
            .map(buffer_to_concatenated_batch)
            .collect::<lancedb::Result<Vec<_>>>()
            .default_error()?;
        let result = self
            .inner
            .rerank_multivector(&lists, deduplicate)
            .default_error()?;
        record_batch_to_buffer(result).default_error()
    }

    #[napi]
    pub async fn rerank_fts(&self, query: String, fts_results: Buffer) -> Result<Buffer> {
        let fts_results = buffer_to_record_batch(fts_results).default_error()?;
        let result = self
            .inner
            .rerank_fts(&query, fts_results)
            .await
            .default_error()?;
        record_batch_to_buffer(result).default_error()
    }

    #[napi]
    pub async fn rerank_hybrid(
        &self,
        query: String,
        vec_results: Buffer,
        fts_results: Buffer,
    ) -> Result<Buffer> {
        let vec_results = buffer_to_record_batch(vec_results).default_error()?;
        let fts_results = buffer_to_record_batch(fts_results).default_error()?;
        let result = self
            .inner
            .rerank_hybrid(&query, vec_results, fts_results)
            .await
            .default_error()?;
        record_batch_to_buffer(result).default_error()
    }
}

/// Wrapper around rust LinearCombinationReranker
#[napi]
pub struct LinearCombinationReranker {
    inner: lancedb::rerankers::linear_combination::LinearCombinationReranker,
}

#[napi]
impl LinearCombinationReranker {
    #[napi]
    pub async fn try_new(
        weight: Option<f64>,
        fill: Option<f64>,
        return_score: Option<String>,
    ) -> Result<Self> {
        let weight = weight.unwrap_or(0.7);
        let fill = fill.unwrap_or(1.0);
        if !weight.is_finite() || !(0.0..=1.0).contains(&weight) {
            return Err(Error::InvalidInput {
                message: format!("weight must be between 0 and 1, got {weight}"),
            })
            .default_error();
        }
        let fill_f32 = fill as f32;
        if !fill.is_finite() || !fill_f32.is_finite() {
            return Err(Error::InvalidInput {
                message: format!("fill must be finite, got {fill}"),
            })
            .default_error();
        }
        let return_score = match return_score {
            Some(value) => value.parse().default_error()?,
            None => lancedb::rerankers::linear_combination::ReturnScore::Relevance,
        };
        let inner = lancedb::rerankers::linear_combination::LinearCombinationReranker::try_new(
            weight as f32,
            fill_f32,
            return_score,
        )
        .default_error()?;
        Ok(Self { inner })
    }

    #[napi]
    pub async fn rerank_hybrid(
        &self,
        query: String,
        vec_results: Buffer,
        fts_results: Buffer,
    ) -> Result<Buffer> {
        let vec_results = buffer_to_record_batch(vec_results).default_error()?;
        let fts_results = buffer_to_record_batch(fts_results).default_error()?;
        let result = self
            .inner
            .rerank_hybrid(&query, vec_results, fts_results)
            .await
            .default_error()?;
        record_batch_to_buffer(result).default_error()
    }
}

/// Wrapper around rust MRRReranker
#[napi]
pub struct MRRReranker {
    inner: lancedb::rerankers::mrr::MRRReranker,
}

#[napi]
impl MRRReranker {
    #[napi]
    pub async fn try_new(
        weight_vector: Option<f64>,
        weight_fts: Option<f64>,
        return_score: Option<String>,
    ) -> Result<Self> {
        let weight_vector = weight_vector.unwrap_or(0.5);
        let weight_fts = weight_fts.unwrap_or(0.5);
        let return_score = match return_score {
            Some(value) => value.parse().default_error()?,
            None => lancedb::rerankers::ReturnScore::Relevance,
        };
        let inner =
            lancedb::rerankers::mrr::MRRReranker::try_new(weight_vector, weight_fts, return_score)
                .default_error()?;
        Ok(Self { inner })
    }

    #[napi]
    pub async fn rerank_hybrid(
        &self,
        query: String,
        vec_results: Buffer,
        fts_results: Buffer,
    ) -> Result<Buffer> {
        let vec_results = buffer_to_record_batch(vec_results).default_error()?;
        let fts_results = buffer_to_record_batch(fts_results).default_error()?;
        let result = self
            .inner
            .rerank_hybrid(&query, vec_results, fts_results)
            .await
            .default_error()?;
        record_batch_to_buffer(result).default_error()
    }

    #[napi]
    pub async fn rerank_multivector(
        &self,
        results: Vec<Buffer>,
        deduplicate: bool,
    ) -> Result<Buffer> {
        // An Arrow table can span many IPC batches. Each table is one
        // ranking, so a batch boundary must not restart its ranks.
        let lists = results
            .into_iter()
            .map(buffer_to_concatenated_batch)
            .collect::<lancedb::Result<Vec<_>>>()
            .default_error()?;
        let result = self
            .inner
            .rerank_multivector(&lists, deduplicate)
            .default_error()?;
        record_batch_to_buffer(result).default_error()
    }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use super::*;
use crate::arrow::SimpleRecordBatchStream;
use crate::connection::NamespaceClientPushdownOperation;
use crate::table::query::direct_take::{DirectProjectionOptions, build_direct_projection};
use arrow::compute::concat_batches;
use arrow_array::UInt32Array;
use datafusion_expr::{Expr, col, lit};
use futures::StreamExt;
use lance::dataset::ProjectionRequest;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance::dataset::scanner::DatasetRecordBatchStream;
use lance::io::RecordBatchStream;
use lance_arrow::RecordBatchExt;
use lance_core::error::LanceOptionExt;
use std::collections::{HashMap, HashSet};

impl PermutationReader {
    fn is_sorted_already<'a, T: Iterator<Item = &'a u64>>(iter: T) -> bool {
        for (expected, idx) in iter.enumerate() {
            if *idx != expected as u64 {
                return false;
            }
        }
        true
    }

    async fn load_batch(
        base_table: &Arc<dyn BaseTable>,
        row_ids: RecordBatch,
        selection: Select,
        base_only: bool,
    ) -> Result<RecordBatch> {
        let has_row_id = Self::has_row_id(&selection)?;

        let num_rows = row_ids.num_rows();
        let row_ids = row_ids
            .column(0)
            .as_primitive_opt::<UInt64Type>()
            .expect_ok()?
            .values();

        let mut unique_row_ids = HashSet::with_capacity(num_rows);
        let in_list: Vec<Expr> = row_ids
            .iter()
            .copied()
            .filter(|row_id| unique_row_ids.insert(*row_id))
            .map(lit)
            .collect();
        let num_unique_row_ids = unique_row_ids.len();

        let base_query = QueryRequest {
            filter: Some(QueryFilter::Datafusion(col(ROW_ID).in_list(in_list, false))),
            select: selection,
            with_row_id: true,
            use_rte: base_only.then_some(false),
            ..Default::default()
        };

        let data = base_table
            .query(
                &AnyQuery::Query(base_query),
                QueryExecutionOptions {
                    max_batch_length: num_unique_row_ids as u32,
                    ..Default::default()
                },
            )
            .await?;
        let schema = data.schema();

        let batches = data.try_collect::<Vec<_>>().await?;

        if batches.is_empty() {
            return Err(Error::InvalidInput {
                message: "Base table returned no batches".to_string(),
            });
        }

        if batches.iter().map(|b| b.num_rows()).sum::<usize>() != num_unique_row_ids {
            return Err(Error::InvalidInput {
                message: "Base table returned a different number of rows than the number of unique row IDs"
                    .to_string(),
            });
        }

        let batch = if batches.len() == 1 {
            batches.into_iter().next().unwrap()
        } else {
            concat_batches(&schema, &batches)?
        };

        // There is no guarantee the result order will match the order provided
        // so may need to restore order
        let actual_row_ids = batch
            .column_by_name(ROW_ID)
            .expect_ok()?
            .as_primitive_opt::<UInt64Type>()
            .expect_ok()?
            .values();

        // Map from row id to order in batch, used to restore original ordering
        let ordering = actual_row_ids
            .iter()
            .copied()
            .enumerate()
            .map(|(i, o)| (o, i as u64))
            .collect::<HashMap<_, _>>();

        let desired_idx_order = row_ids
            .iter()
            .map(|o| ordering.get(o).copied().expect_ok().map_err(Error::from))
            .collect::<Result<Vec<_>>>()?;

        let ordered_batch = if Self::is_sorted_already(desired_idx_order.iter()) {
            // Fast path if already sorted, important as data may be large and
            // re-ordering could be expensive
            batch
        } else {
            let desired_idx_order = UInt64Array::from(desired_idx_order);

            arrow_select::take::take_record_batch(&batch, &desired_idx_order)?
        };

        if has_row_id {
            Ok(ordered_batch)
        } else {
            // The user didn't ask for row id, we needed it for ordering the data, but now we drop it
            Ok(ordered_batch.drop_column(ROW_ID)?)
        }
    }

    /// Attempt a direct `Dataset::take_rows` gather on a pinned Embedded snapshot.
    /// Returns `Ok(None)` to fall back to `load_batch` when the request is
    /// ineligible, missing/deleted IDs occur, or schemas differ.
    async fn try_load_native_batch(
        snapshot: &Arc<dyn BaseTable>,
        row_ids: &RecordBatch,
        selection: &Select,
        base_only: bool,
    ) -> Result<Option<RecordBatch>> {
        let Some(native) = snapshot.as_native() else {
            return Ok(None);
        };
        let ds = native.dataset.get().await?;
        if !base_only && ds.mem_wal_index_details().await?.is_some() {
            return Ok(None);
        }
        let Some(projection) = build_direct_projection(
            ds.schema(),
            selection,
            false,
            false,
            DirectProjectionOptions {
                allow_row_offset: false,
                move_row_id_to_end: false,
            },
        )?
        else {
            return Ok(None);
        };
        let Some(row_id_array) = row_ids.column(0).as_primitive_opt::<UInt64Type>() else {
            return Ok(None);
        };
        let row_id_values = row_id_array.values();

        let mut seen = HashMap::with_capacity(row_id_values.len());
        let mut unique_ids = Vec::with_capacity(row_id_values.len());
        let mut positions = Vec::with_capacity(row_id_values.len());
        for &id in row_id_values {
            let pos = match seen.get(&id) {
                Some(&existing) => existing,
                None => {
                    let Ok(next) = u32::try_from(unique_ids.len()) else {
                        return Ok(None);
                    };
                    unique_ids.push(id);
                    seen.insert(id, next);
                    next
                }
            };
            positions.push(pos);
        }

        let Ok(mut batch) = ds
            .take_rows(
                &unique_ids,
                ProjectionRequest::Schema(projection.physical_schema.clone()),
            )
            .await
        else {
            return Ok(None);
        };
        let schema_matches = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .eq(projection.output_names.iter().map(String::as_str));
        if batch.num_rows() != unique_ids.len() || !schema_matches {
            return Ok(None);
        }
        // Dataset takes can omit table metadata from the returned batch.
        batch
            .schema_metadata_mut()
            .extend(projection.output_schema.metadata().clone());
        if unique_ids.len() == row_id_values.len() {
            return Ok(Some(batch));
        }
        let indices = UInt32Array::from(positions);
        Ok(Some(arrow_select::take::take_record_batch(
            &batch, &indices,
        )?))
    }

    pub(super) fn can_gather_payloads(base_table: &Arc<dyn BaseTable>, base_only: bool) -> bool {
        let Some(native) = base_table.as_native() else {
            return false;
        };
        // `base_only` sets `use_rte = Some(false)`, which `QueryTable` cannot
        // represent (`requires_local_namespace_execution` always routes locally),
        // so keep the direct `Dataset::take_rows` gather fast path for it.
        if base_only {
            return true;
        }
        let pushdown = native
            .pushdown_operations
            .contains(&NamespaceClientPushdownOperation::QueryTable)
            && native.namespace_client.is_some();
        !pushdown
    }

    // Gather a payload batch directly via `Dataset::take_rows` on eligible
    // Embedded tables (both identity and permutation readers), keeping the
    // per-batch snapshot so a checkout between batches changes payload lookup.
    pub(super) async fn load_payload_batch(
        base_table: &Arc<dyn BaseTable>,
        row_ids: RecordBatch,
        selection: Select,
        base_only: bool,
    ) -> Result<RecordBatch> {
        Self::validate_row_ids(row_ids.column(0).as_ref())?;
        if row_ids.num_rows() == 0 || !Self::can_gather_payloads(base_table, base_only) {
            return Self::load_batch(base_table, row_ids, selection, base_only).await;
        }

        let snapshot = base_table.query_snapshot().await?;
        if let Some(batch) =
            Self::try_load_native_batch(&snapshot, &row_ids, &selection, base_only).await?
        {
            return Ok(batch);
        }
        // Preserve legacy errors for missing/deleted IDs, unusual schemas, and fallbacks.
        Self::load_batch(&snapshot, row_ids, selection, base_only).await
    }

    pub(super) async fn row_ids_to_batches(
        base_table: Arc<dyn BaseTable>,
        row_ids: DatasetRecordBatchStream,
        selection: Select,
        base_only: bool,
        batch_readahead: usize,
    ) -> Result<SendableRecordBatchStream> {
        // Keep Enterprise payloads sequential. A later checkout can re-enable
        // namespace pushdown, even if the current version is pinned.
        let can_pipeline = base_table.as_native().is_some_and(|native| {
            native.namespace_client.is_none()
                || !native
                    .pushdown_operations
                    .contains(&NamespaceClientPushdownOperation::QueryTable)
        });
        let width = if batch_readahead > 1 && can_pipeline {
            batch_readahead
        } else {
            1
        };
        let mut stream =
            row_ids
                .map(move |batch| {
                    let selection = selection.clone();
                    let base_table = base_table.clone();
                    async move {
                        Self::load_payload_batch(&base_table, batch?, selection, base_only).await
                    }
                })
                .buffered(width);

        // Need to read out first batch to get schema
        let Some(first_batch) = stream.try_next().await? else {
            return Err(Error::InvalidInput {
                message: "Permutation was empty".to_string(),
            });
        };
        let schema = first_batch.schema();

        let stream = futures::stream::once(std::future::ready(Ok(first_batch))).chain(stream);

        Ok(Box::pin(SimpleRecordBatchStream::new(stream, schema)))
    }

    fn has_row_id(selection: &Select) -> Result<bool> {
        match selection {
            Select::All => {
                // _rowid is a system column and is not included in Select::All
                Ok(false)
            }
            Select::Columns(columns) => Ok(columns.contains(&ROW_ID.to_string())),
            Select::Dynamic(columns) => {
                for column in columns {
                    if column.0 == ROW_ID {
                        if column.1 == ROW_ID {
                            return Ok(true);
                        } else {
                            return Err(Error::InvalidInput {
                                message: format!(
                                    "Dynamic column {} cannot be used to select _rowid",
                                    column.1
                                ),
                            });
                        }
                    }
                }
                Ok(false)
            }
            Select::Expr(columns) => {
                // For Expr projections, we check if any alias is _rowid.
                // We can't validate the expression itself (it may differ from _rowid)
                // but we allow it through; the column will be included.
                Ok(columns.iter().any(|(alias, _)| alias == ROW_ID))
            }
        }
    }
}

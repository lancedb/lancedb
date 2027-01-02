// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashSet;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

use arrow_array::{
    Array, BooleanArray, RecordBatch, UInt64Array,
    cast::AsArray,
    types::{Float64Type, UInt64Type},
};
use arrow_schema::{DataType, Field, Schema};
use datafusion_common::hash_utils::{RandomState, create_hashes};
use futures::{StreamExt, TryStreamExt};
use lance_arrow::SchemaExt;
use rand::{
    Rng, RngCore,
    distr::{Distribution, weighted::WeightedIndex},
    seq::{SliceRandom, index::sample_weighted},
};

use lance_core::ROW_ID;

use crate::{
    Error, Result,
    arrow::{SendableRecordBatchStream, SimpleRecordBatchStream},
    dataloader::{
        permutation::shuffle::{PERMUTATION_SHUFFLE_RUN_ROWS, Shuffler, ShufflerConfig},
        permutation::util::{TemporaryDirectory, non_crypto_rng},
    },
    query::{Query, QueryBase, Select},
};

pub const SPLIT_ID_COLUMN: &str = "split_id";

/// Name of the evaluated weight while [`SplitStrategy::Weighted`] draws rows. It is not stored.
pub(super) const SAMPLE_WEIGHT_COLUMN: &str = "sample_weight";

/// Maximum number of `u64` elements a `Vec<u64>` can represent (`isize::MAX / size_of::<u64>()`).
const MAX_U64_VEC_LEN: u64 = (isize::MAX as u64) / (std::mem::size_of::<u64>() as u64);

/// Strategy for assigning rows to splits
#[derive(Debug, Clone, Default)]
pub enum SplitStrategy {
    /// All rows will have split id 0
    #[default]
    NoSplit,
    /// Rows will be randomly assigned to splits
    ///
    /// A seed can be provided to make the assignment deterministic.
    ///
    /// A clump_size can be provided to shuffle contiguous groups of rows together,
    /// preserving I/O locality while still randomising the split assignment.
    Random {
        seed: Option<u64>,
        sizes: SplitSizes,
        clump_size: Option<u64>,
    },
    /// Rows will be assigned to splits based on the values in the specified columns.
    ///
    /// This will ensure rows are always assigned to the same split if the given columns do not change.
    ///
    /// The `split_weights` are used to determine the approximate number of rows in each split.  This
    /// controls how we divide up the u64 hash space.  However, it does not guarantee any particular division
    /// of rows.  For example, if all rows have identical hash values then all rows will be assigned to the same split
    /// regardless of the weights.
    ///
    /// The `discard_weight` controls what percentage of rows should be throw away.  For example, if you want your
    /// first split to have ~5% of your rows and the second split to have ~10% of your rows then you would set
    /// split_weights to [1, 2] and discard weight to 17 (or you could set split_weights to [5, 10] and discard_weight
    /// to 85).  If you set discard_weight to 0 then all rows will be assigned to a split.
    Hash {
        columns: Vec<String>,
        split_weights: Vec<u64>,
        discard_weight: u64,
    },
    /// Rows will be assigned to splits sequentially.
    ///
    /// The first N1 rows are assigned to split 1, the next N2 rows are assigned to split 2, etc.
    ///
    /// This is mainly useful for debugging and testing.
    Sequential { sizes: SplitSizes },
    /// Rows will be assigned to splits based on a calculation of one or more columns.
    ///
    /// This is useful when the splits already exist in the base table.
    ///
    /// The provided `calculation` should be an SQL statement that returns an integer value between
    /// 0 and the number of splits - 1 (the number of splits is defined by the `splits` configuration).
    ///
    /// If this strategy is used then the counts/percentages in the SplitSizes are ignored.
    Calculated { calculation: String },
    /// Rows are sampled uniformly **with replacement** from the base table (combine with
    /// [`PermutationBuilder::with_filter`] to restrict the eligible population), independently
    /// per split. Named after "the bootstrap" -- the statistical technique of estimating a
    /// dataset's properties by resampling it with replacement -- the same sense `bootstrap=True`
    /// has in scikit-learn's bagging classifiers.
    ///
    /// Every strategy except this one and [`Self::Weighted`] partitions the table: a row goes to
    /// at most one split, at most once. `Bootstrap` resamples instead. The number of output rows is
    /// `num_samples`, not the number of input rows: the same row can appear zero, one, or many
    /// times, and `num_samples` may be larger or smaller than the (filtered) input row count.
    /// Typical uses:
    ///
    /// - **Bagging / ensemble training** (e.g. random forests): each split is an independent
    ///   bootstrap resample of the training set.
    /// - **Oversampling a rare class**: filter to the minority class, then sample it up to
    ///   whatever count balances it against the majority, instead of exhausting its small set
    ///   once per epoch.
    /// - **Fixed-size training steps independent of dataset size**: `num_samples` is set
    ///   directly rather than being implicitly `len(dataset)`.
    /// - **Weighted sampling without a weight column**: filter to "eligible" rows (e.g. a
    ///   windowed-sampling workload filtering to valid window-start positions), then bootstrap
    ///   the filtered set -- an item with more eligible rows is naturally drawn proportionally
    ///   more often, with no explicit per-row weight needed.
    ///
    /// `sizes` divides `num_samples` across splits (reusing [`SplitSizes`], so `Fixed(n)` means
    /// "n splits, each getting `num_samples / n` samples", the same convention `Random` and
    /// `Sequential` use). Each split draws its own sample using a seed derived independently
    /// from `(seed, split_index)`, so a given split's content does not change if `num_samples`
    /// is redistributed across a different number of splits -- the same elastic-determinism
    /// property documented for the data loader's other strategies.
    ///
    /// Example: a 5-row base table (`row_id` 0..4), `Bootstrap { num_samples: 8, sizes:
    /// Fixed(2), seed: Some(42) }` produced (an actual run, not a hypothetical one):
    ///
    /// ```text
    /// row_id  split_id
    ///      0         0
    ///      2         0
    ///      4         0
    ///      4         0      <- row 4 repeated within split 0
    ///      4         1      <- row 4 also drawn in split 1 (independent draw)
    ///      4         1
    ///      1         1
    ///      2         1
    /// ```
    ///
    /// 8 output rows from a 5-row table, row 4 drawn 4 times total, row 3 never drawn --
    /// exactly the with-replacement behavior the name promises, not an even round-robin.
    Bootstrap {
        num_samples: u64,
        sizes: SplitSizes,
        seed: Option<u64>,
    },
    /// Rows are sampled in proportion to a weight, with or without replacement.
    ///
    /// `weight` is a SQL expression over the base table, usually the name of a numeric column.
    /// A row with weight 2 is twice as likely to be drawn as a row with weight 1, and a row
    /// with weight 0 is never drawn. Weights do not need to sum to 1. A null, negative, NaN or
    /// infinite weight is an error; use `coalesce(weight, 0)` to leave out rows without one.
    /// For a permutation of [windows](super::window), the expression can use the window key
    /// and `window_start`, or `window_anchor` if columns have offsets.
    ///
    /// As with [`Self::Bootstrap`], `sizes` divides `num_samples` across the splits.
    ///
    /// With `replacement`, each split draws its own sample, from a seed derived from
    /// `(seed, split_index)`, and a row can appear many times.
    ///
    /// Without `replacement`, one sample is drawn for all splits, so a row appears at most
    /// once in the whole permutation. The drawn rows are put in random order before they are
    /// divided, so every split has the same expected mix of weights. There must be enough
    /// rows with a weight above 0 to fill the splits.
    ///
    /// The same base table version, configuration and seed always produce the same rows in the
    /// same order.
    ///
    /// ```
    /// use lancedb::dataloader::permutation::{
    ///     builder::PermutationBuilder,
    ///     split::{SplitSizes, SplitStrategy},
    /// };
    ///
    /// # async fn weighted(images: lancedb::Table) -> lancedb::Result<()> {
    /// let plan = PermutationBuilder::new(images)
    ///     .with_split_strategy(
    ///         SplitStrategy::Weighted {
    ///             weight: "sample_weight".to_string(),
    ///             num_samples: 10_000,
    ///             replacement: true,
    ///             sizes: SplitSizes::Fixed(1),
    ///             seed: Some(42),
    ///         },
    ///         None,
    ///     )
    ///     .build()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    Weighted {
        weight: String,
        num_samples: u64,
        replacement: bool,
        sizes: SplitSizes,
        seed: Option<u64>,
    },
}

impl SplitStrategy {
    pub fn validate(&self, num_rows: u64) -> Result<()> {
        match self {
            Self::NoSplit => Ok(()),
            Self::Random {
                sizes, clump_size, ..
            } => {
                if *clump_size == Some(0) {
                    return Err(Error::InvalidInput {
                        message: "clump size must be greater than 0".to_string(),
                    });
                }
                sizes.validate(num_rows)
            }
            Self::Hash {
                split_weights,
                discard_weight,
                columns,
            } => {
                if columns.is_empty() {
                    return Err(Error::InvalidInput {
                        message: "Hash strategy requires at least one column".to_string(),
                    });
                }
                if split_weights.is_empty() {
                    return Err(Error::InvalidInput {
                        message: "Hash strategy requires at least one split weight".to_string(),
                    });
                }
                if split_weights.contains(&0) {
                    return Err(Error::InvalidInput {
                        message: "Split weights must be greater than 0".to_string(),
                    });
                }
                split_weights
                    .iter()
                    .try_fold(0u64, |acc, &w| acc.checked_add(w))
                    .and_then(|sum| sum.checked_add(*discard_weight))
                    .ok_or_else(|| Error::InvalidInput {
                        message: "Hash split weights and discard weight overflowed u64".to_string(),
                    })?;
                Ok(())
            }
            Self::Sequential { sizes } => sizes.validate(num_rows),
            Self::Calculated { .. } => Ok(()),
            Self::Bootstrap {
                num_samples, sizes, ..
            }
            | Self::Weighted {
                num_samples, sizes, ..
            } => {
                let name = match self {
                    Self::Weighted { .. } => "Weighted",
                    _ => "Bootstrap",
                };
                if num_rows == 0 {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "{name} strategy requires at least one eligible row to \
                             sample from (check the filter, if one is set)"
                        ),
                    });
                }
                if *num_samples == 0 {
                    return Err(Error::InvalidInput {
                        message: format!("{name} strategy requires num_samples > 0"),
                    });
                }
                if *num_samples > MAX_U64_VEC_LEN {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "{name} strategy's num_samples ({num_samples}) exceeds the maximum \
                             representable vector length ({MAX_U64_VEC_LEN})"
                        ),
                    });
                }
                // Validated against num_samples, not num_rows: with replacement, num_samples
                // may exceed the number of eligible rows. Without it, the limit is the number
                // of rows with a weight above 0, which is only known after the scan.
                sizes.validate(*num_samples)
            }
        }
    }
}

pub struct Splitter {
    temp_dir: TemporaryDirectory,
    strategy: SplitStrategy,
}

impl Splitter {
    pub fn new(temp_dir: TemporaryDirectory, strategy: SplitStrategy) -> Self {
        Self { temp_dir, strategy }
    }

    fn sequential_split_id(
        num_rows: u64,
        split_sizes: &[u64],
        split_index: &AtomicUsize,
        counter_in_split: &AtomicU64,
        exhausted: &AtomicBool,
    ) -> UInt64Array {
        let mut split_ids = Vec::<u64>::with_capacity(num_rows as usize);

        while split_ids.len() < num_rows as usize {
            let split_id = split_index.load(Ordering::Relaxed);
            let counter = counter_in_split.load(Ordering::Relaxed);

            let split_size = split_sizes[split_id];
            let remaining_in_split = split_size - counter;

            let remaining_in_batch = num_rows - split_ids.len() as u64;

            let mut done = false;
            let rows_to_add = if remaining_in_batch < remaining_in_split {
                counter_in_split.fetch_add(remaining_in_batch, Ordering::Relaxed);
                remaining_in_batch
            } else {
                split_index.fetch_add(1, Ordering::Relaxed);
                counter_in_split.store(0, Ordering::Relaxed);
                if split_id == split_sizes.len() - 1 {
                    exhausted.store(true, Ordering::Relaxed);
                    done = true;
                }
                remaining_in_split
            };

            split_ids.extend(std::iter::repeat_n(split_id as u64, rows_to_add as usize));
            if done {
                // Quit early if we've run out of splits
                break;
            }
        }

        UInt64Array::from(split_ids)
    }

    async fn apply_sequential(
        &self,
        source: SendableRecordBatchStream,
        num_rows: u64,
        sizes: &SplitSizes,
    ) -> Result<SendableRecordBatchStream> {
        let split_sizes = sizes.try_to_counts(num_rows)?;

        let split_index = AtomicUsize::new(0);
        let counter_in_split = AtomicU64::new(0);
        let exhausted = AtomicBool::new(false);

        let schema = source.schema();

        let new_schema = Arc::new(schema.try_with_column(Field::new(
            SPLIT_ID_COLUMN,
            DataType::UInt64,
            false,
        ))?);

        let new_schema_clone = new_schema.clone();
        let stream = source.filter_map(move |batch| {
            let batch = match batch {
                Ok(batch) => batch,
                Err(e) => {
                    return std::future::ready(Some(Err(e)));
                }
            };

            if exhausted.load(Ordering::Relaxed) {
                return std::future::ready(None);
            }

            let split_ids = Self::sequential_split_id(
                batch.num_rows() as u64,
                &split_sizes,
                &split_index,
                &counter_in_split,
                &exhausted,
            );

            let mut arrays = batch.columns().to_vec();
            // This can happen if we exhaust all splits in the middle of a batch
            if split_ids.len() < batch.num_rows() {
                arrays = arrays
                    .iter()
                    .map(|arr| arr.slice(0, split_ids.len()))
                    .collect();
            }
            arrays.push(Arc::new(split_ids));

            std::future::ready(Some(
                RecordBatch::try_new(new_schema.clone(), arrays).map_err(Error::from),
            ))
        });

        Ok(Box::pin(SimpleRecordBatchStream::new(
            stream,
            new_schema_clone,
        )))
    }

    fn hash_split_id(
        batch: &RecordBatch,
        hash_indices: &[usize],
        thresholds: &[u64],
        total_weight: u64,
    ) -> Result<UInt64Array> {
        let arrays = hash_indices
            .iter()
            .map(|&idx| batch.column(idx).clone())
            .collect::<Vec<_>>();
        let mut hashes = vec![0; batch.num_rows()];
        let random_state = RandomState::with_seed(0);
        create_hashes(&arrays, &random_state, &mut hashes)?;
        // As an example, let's assume the weights are 1, 2.  Our total weight is 3.
        //
        // Our thresholds are [1, 3]
        // Our modulo output will be 0, 1, or 2.
        //
        // thresholds.binary_search(0) => Err(0) => 0
        // thresholds.binary_search(1) => Ok(0)  => 1
        // thresholds.binary_search(2) => Err(1) => 1
        let split_ids = hashes
            .iter()
            .map(|h| {
                let h = h % total_weight;
                let split_id = match thresholds.binary_search(&h) {
                    Ok(i) => (i + 1) as u64,
                    Err(i) => i as u64,
                };
                if split_id == thresholds.len() as u64 {
                    // If we're at the last threshold then we discard the row (indicated by setting
                    // the split_id to null)
                    None
                } else {
                    Some(split_id)
                }
            })
            .collect::<Vec<_>>();
        Ok(UInt64Array::from(split_ids))
    }

    async fn apply_hash(
        &self,
        source: SendableRecordBatchStream,
        columns: &[String],
        weights: &[u64],
        discard_weight: u64,
    ) -> Result<SendableRecordBatchStream> {
        let source_schema = source.schema();
        if source_schema.fields.is_empty() {
            return Err(Error::InvalidInput {
                message: "Hash split source stream has no columns".to_string(),
            });
        }
        let hash_indices = columns
            .iter()
            .map(|col| {
                source_schema
                    .index_of(col)
                    .map_err(|_| Error::InvalidInput {
                        message: format!("Hash split column '{col}' not found in source schema"),
                    })
            })
            .collect::<Result<Vec<_>>>()?;
        // Real Lance scans project `_rowid` explicitly (at any position when `_rowid` is also a
        // hash column); synthetic unit-test streams may carry `id` as the trailing column instead.
        let row_id_index = source_schema
            .index_of(ROW_ID)
            .unwrap_or(source_schema.fields.len() - 1);
        let new_schema = Arc::new(Schema::new(vec![
            source_schema.field(row_id_index).clone(),
            Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
        ]));

        let total_weight = weights.iter().sum::<u64>() + discard_weight;
        // Thresholds are the cumulative sum of the weights
        let mut offset = 0;
        let thresholds = weights
            .iter()
            .map(|w| {
                let value = offset + w;
                offset = value;
                value
            })
            .collect::<Vec<_>>();

        let new_schema_clone = new_schema.clone();
        let stream = source.and_then(move |batch| {
            let batch = Self::hash_split_id(&batch, &hash_indices, &thresholds, total_weight)
                .and_then(|split_ids| {
                    let result = if let Some(nulls) =
                        split_ids.nulls().filter(|n| n.null_count() > 0)
                    {
                        let is_valid_mask = BooleanArray::new(nulls.inner().clone(), None);
                        arrow::compute::filter(&split_ids, &is_valid_mask).and_then(|split_ids| {
                            let row_ids = batch.column(row_id_index);
                            let row_ids = arrow::compute::filter(row_ids.as_ref(), &is_valid_mask)?;
                            RecordBatch::try_new(new_schema.clone(), vec![row_ids, split_ids])
                        })
                    } else {
                        RecordBatch::try_new(
                            new_schema.clone(),
                            vec![batch.column(row_id_index).clone(), Arc::new(split_ids)],
                        )
                    };
                    result.map_err(Error::from)
                });
            std::future::ready(batch)
        });

        Ok(Box::pin(SimpleRecordBatchStream::new(
            stream,
            new_schema_clone,
        )))
    }

    /// Materializes the full (filtered) row id stream -- random access is required since
    /// with-replacement sampling can draw any position, including ones already drawn -- then
    /// independently samples each split's share with its own derived RNG seed.
    async fn apply_bootstrap(
        &self,
        source: SendableRecordBatchStream,
        num_samples: u64,
        sizes: &SplitSizes,
        seed: Option<u64>,
    ) -> Result<SendableRecordBatchStream> {
        let schema = source.schema();
        let row_id_field = schema.field(0).clone();
        let batches: Vec<RecordBatch> = source.try_collect().await?;
        let row_id_arrays = batches
            .iter()
            .filter(|b| b.num_rows() > 0)
            .map(|b| b.column(0).as_ref())
            .collect::<Vec<_>>();
        // Sample against however many rows this scan actually returned, not the
        // separately computed `num_rows` count checked by `validate`. `apply` does
        // not require its caller to pass a count and scan from one snapshot, so a
        // concurrent append or delete between them could otherwise push
        // `random_range` out of `row_ids`'s real bounds.
        if row_id_arrays.is_empty() {
            return Err(Error::InvalidInput {
                message: "Bootstrap strategy found no eligible rows to sample from in \
                          this scan (the table or its filter may have changed since \
                          validation)"
                    .to_string(),
            });
        }
        let row_ids = arrow::compute::concat(&row_id_arrays)?;
        let num_eligible_rows = row_ids.len() as u64;

        let counts = sizes.try_to_counts(num_samples)?;
        Self::sampled_rows(row_id_field, row_ids.as_ref(), &counts, |positions| {
            for (split_idx, &count) in counts.iter().enumerate() {
                let mut rng = Self::split_rng(seed, split_idx);
                positions.extend((0..count).map(|_| rng.random_range(0..num_eligible_rows)));
            }
            Ok(())
        })
    }

    /// Draws rows in proportion to the weight [`Self::project`] evaluated for each one.
    ///
    /// Holds the id and weight of every row with a weight above 0 in memory.
    async fn apply_weighted(
        &self,
        mut source: SendableRecordBatchStream,
        num_samples: u64,
        replacement: bool,
        sizes: &SplitSizes,
        seed: Option<u64>,
    ) -> Result<SendableRecordBatchStream> {
        let invalid = |message: String| Error::InvalidInput { message };

        let schema = source.schema();
        let weight_index = schema.index_of(SAMPLE_WEIGHT_COLUMN)?;
        let weight_type = schema.field(weight_index).data_type();
        if !weight_type.is_numeric() {
            return Err(invalid(format!(
                "Sample weights must be numeric, got {weight_type}"
            )));
        }
        let row_id_index = schema.index_of(ROW_ID)?;

        let mut row_ids = Vec::new();
        let mut weights = Vec::new();
        while let Some(batch) = source.try_next().await? {
            let batch_weights = arrow_cast::cast(batch.column(weight_index), &DataType::Float64)?;
            if batch_weights.null_count() > 0 {
                return Err(invalid(
                    "Sample weights must not be null; use coalesce(weight, 0) to leave out \
                     rows without a weight"
                        .to_string(),
                ));
            }
            let batch_weights = batch_weights.as_primitive::<Float64Type>().values();
            let batch_row_ids = batch.column(row_id_index).as_primitive::<UInt64Type>();
            for (&row_id, &weight) in batch_row_ids.values().iter().zip(batch_weights) {
                if !weight.is_finite() || weight < 0.0 {
                    return Err(invalid(format!(
                        "Sample weights must be finite and at least 0, got {weight}"
                    )));
                }
                if weight > 0.0 {
                    row_ids.push(row_id);
                    weights.push(weight);
                }
            }
        }
        if weights.is_empty() {
            return Err(invalid(
                "Weighted strategy found no rows with a weight above 0".to_string(),
            ));
        }
        // Only the ratios matter, so scale the largest weight to 1. Otherwise the arithmetic
        // of the samplers overflows for very small weights, which skews the sample, and for
        // very large ones. The lower limit keeps a weight above 0 from being rounded to 0.
        let largest = weights.iter().copied().fold(0.0, f64::max);
        for weight in &mut weights {
            *weight = (*weight / largest).max(f64::MIN_POSITIVE);
        }

        let counts = sizes.try_to_counts(num_samples)?;
        let row_id_field = schema.field(row_id_index).clone();
        let row_ids = UInt64Array::from(row_ids);
        Self::sampled_rows(row_id_field, &row_ids, &counts, |positions| {
            let weight_error = |error| invalid(format!("Invalid sample weights: {error}"));
            if replacement {
                let distribution = WeightedIndex::new(weights).map_err(weight_error)?;
                for (split_idx, &count) in counts.iter().enumerate() {
                    let mut rng = Self::split_rng(seed, split_idx);
                    positions.extend((0..count).map(|_| distribution.sample(&mut rng) as u64));
                }
                return Ok(());
            }

            let num_draws = counts.iter().sum::<u64>();
            if num_draws > weights.len() as u64 {
                return Err(invalid(format!(
                    "Cannot draw {num_draws} rows without replacement: only {} rows have a \
                     weight above 0",
                    weights.len()
                )));
            }
            let mut rng = Self::split_rng(seed, 0);
            let drawn = sample_weighted(
                &mut rng,
                weights.len(),
                |position| weights[position],
                num_draws as usize,
            )
            .map_err(weight_error)?;
            positions.extend(drawn.into_iter().map(|position| position as u64));
            // The draw does not specify an order, so sort before shuffling to make the result
            // depend on the seed alone.
            positions.sort_unstable();
            positions.shuffle(&mut rng);
            Ok(())
        })
    }

    /// The random number generator for one split of a sample.
    ///
    /// Each split gets its own seed (rather than one RNG shared across all splits) so a
    /// split's sample doesn't depend on how many other splits there are.
    fn split_rng(seed: Option<u64>, split_idx: usize) -> Box<dyn RngCore + Send> {
        let split_seed = seed.map(|s| {
            s.wrapping_add(
                (split_idx as u64)
                    .wrapping_mul(0x9E37_79B9_7F4A_7C15)
                    .wrapping_add(1),
            )
        });
        non_crypto_rng(&split_seed)
    }

    /// Returns the rows at the positions `draw` adds, which must be `counts[0]` positions for
    /// the first split, then `counts[1]` for the second, and so on.
    fn sampled_rows(
        row_id_field: Field,
        row_ids: &dyn Array,
        counts: &[u64],
        draw: impl FnOnce(&mut Vec<u64>) -> Result<()>,
    ) -> Result<SendableRecordBatchStream> {
        let total_samples = counts
            .iter()
            .try_fold(0u64, |acc, &c| acc.checked_add(c))
            .ok_or_else(|| Error::InvalidInput {
                message: "Split sample counts overflowed u64".to_string(),
            })?;

        // `try_reserve_exact` (fallible) rather than `with_capacity` (infallible --
        // aborts the whole process via `handle_alloc_error` on failure, which no
        // caller can catch) so an unreasonably large `num_samples` becomes a normal,
        // catchable error instead of a crash. This bounds the failure mode, not peak
        // memory itself: the output is still one fully materialized RecordBatch, not
        // streamed in chunks.
        let too_large = || Error::InvalidInput {
            message: format!("A sample of {total_samples} rows is too large to allocate in memory"),
        };
        let total_samples_usize = usize::try_from(total_samples).map_err(|_| too_large())?;
        let mut positions = Vec::<u64>::new();
        positions
            .try_reserve_exact(total_samples_usize)
            .map_err(|_| too_large())?;
        let mut split_ids = Vec::<u64>::new();
        split_ids
            .try_reserve_exact(total_samples_usize)
            .map_err(|_| too_large())?;

        draw(&mut positions)?;
        for (split_idx, &count) in counts.iter().enumerate() {
            split_ids.extend(std::iter::repeat_n(split_idx as u64, count as usize));
        }

        let sampled_row_ids = arrow::compute::take(row_ids, &UInt64Array::from(positions), None)?;
        let new_schema = Arc::new(Schema::new(vec![
            row_id_field,
            Field::new(SPLIT_ID_COLUMN, DataType::UInt64, false),
        ]));
        let result_batch = RecordBatch::try_new(
            new_schema.clone(),
            vec![sampled_row_ids, Arc::new(UInt64Array::from(split_ids))],
        )?;

        Ok(Box::pin(SimpleRecordBatchStream::new(
            futures::stream::once(std::future::ready(Ok(result_batch))),
            new_schema,
        )))
    }

    pub async fn apply(
        &self,
        source: SendableRecordBatchStream,
        num_rows: u64,
    ) -> Result<SendableRecordBatchStream> {
        self.strategy.validate(num_rows)?;

        match &self.strategy {
            // For consistency, even if no-split, we still give a split id column of all 0s
            SplitStrategy::NoSplit => {
                self.apply_sequential(source, num_rows, &SplitSizes::Counts(vec![num_rows]))
                    .await
            }
            SplitStrategy::Random {
                seed,
                sizes,
                clump_size,
            } => {
                let shuffler = Shuffler::new(ShufflerConfig {
                    seed: *seed,
                    // In this case we are only shuffling row ids so we can use a large max_rows_per_file
                    max_rows_per_file: PERMUTATION_SHUFFLE_RUN_ROWS,
                    temp_dir: self.temp_dir.clone(),
                    clump_size: *clump_size,
                });

                let shuffled = shuffler.shuffle(source, num_rows).await?;

                self.apply_sequential(shuffled, num_rows, sizes).await
            }
            SplitStrategy::Sequential { sizes } => {
                self.apply_sequential(source, num_rows, sizes).await
            }
            // Nothing to do, split is calculated in projection
            SplitStrategy::Calculated { .. } => Ok(source),
            SplitStrategy::Hash {
                columns,
                split_weights,
                discard_weight,
            } => {
                self.apply_hash(source, columns, split_weights, *discard_weight)
                    .await
            }
            SplitStrategy::Bootstrap {
                num_samples,
                sizes,
                seed,
            } => {
                self.apply_bootstrap(source, *num_samples, sizes, *seed)
                    .await
            }
            SplitStrategy::Weighted {
                weight: _,
                num_samples,
                replacement,
                sizes,
                seed,
            } => {
                self.apply_weighted(source, *num_samples, *replacement, sizes, *seed)
                    .await
            }
        }
    }

    pub fn project(&self, query: Query) -> Query {
        match &self.strategy {
            SplitStrategy::Calculated { calculation } => query.select(Select::Dynamic(vec![
                (SPLIT_ID_COLUMN.to_string(), calculation.clone()),
                (ROW_ID.to_string(), ROW_ID.to_string()),
            ])),
            SplitStrategy::Weighted { weight, .. } => query.select(Select::Dynamic(vec![
                (SAMPLE_WEIGHT_COLUMN.to_string(), weight.clone()),
                (ROW_ID.to_string(), ROW_ID.to_string()),
            ])),
            SplitStrategy::Hash { columns, .. } => {
                let mut seen = HashSet::with_capacity(columns.len() + 1);
                let mut cols = Vec::with_capacity(columns.len() + 1);
                for col in columns {
                    if seen.insert(col.as_str()) {
                        cols.push(col.clone());
                    }
                }
                if seen.insert(ROW_ID) {
                    cols.push(ROW_ID.to_string());
                }
                query.select(Select::Columns(cols))
            }
            _ => query,
        }
    }

    /// Returns `true` if this split strategy inherently emits rows in non-decreasing `split_id`
    /// order from [`Self::apply`].
    ///
    /// This classifies the strategy itself (`NoSplit`, `Sequential`, `Random`, `Bootstrap`, and
    /// `Weighted` return `true`; `Hash` and `Calculated` return `false` regardless of weight count).
    /// Single-split sort elision (including 1-weight `Hash` and single-split post-shuffle) is
    /// handled separately by the permutation builder.
    pub fn orders_by_split_id(&self) -> bool {
        // Single-split sort elision is checked via `Self::has_single_split`.
        match &self.strategy {
            // NoSplit and Sequential assign split IDs monotonically via `apply_sequential`.
            // Random shuffles first and then assigns split IDs via `apply_sequential`, so its
            // output is also ordered by split_id (for both single-run and multi-run shuffles).
            // Bootstrap and Weighted emit samples grouped split-by-split (see `sampled_rows`),
            // rather than relying on the shared pipeline's sort-by-split-id step: within-split
            // draw order is meaningful to callers (e.g. a warmup/measured split within one
            // split's stream), and sort stability for ties isn't documented behavior to lean on.
            SplitStrategy::NoSplit
            | SplitStrategy::Sequential { .. }
            | SplitStrategy::Random { .. }
            | SplitStrategy::Bootstrap { .. }
            | SplitStrategy::Weighted { .. } => true,
            SplitStrategy::Hash { .. } | SplitStrategy::Calculated { .. } => false,
        }
    }

    /// Returns `true` if every row emitted by [`Self::apply`] is guaranteed to have the same
    /// `split_id` (`0`), so even a subsequent shuffle cannot disturb `split_id` ordering.
    pub(crate) fn has_single_split(&self) -> bool {
        match &self.strategy {
            SplitStrategy::NoSplit => true,
            SplitStrategy::Sequential { sizes }
            | SplitStrategy::Random { sizes, .. }
            | SplitStrategy::Bootstrap { sizes, .. }
            | SplitStrategy::Weighted { sizes, .. } => sizes.is_single_split(),
            SplitStrategy::Hash { split_weights, .. } => split_weights.len() <= 1,
            SplitStrategy::Calculated { .. } => false,
        }
    }

    /// The row count `apply` produces from `num_rows` input rows. Equal to `num_rows`
    /// for every strategy except `Bootstrap` and `Weighted`, whose output size is `num_samples`
    /// regardless of how many (filtered) input rows it draws from. Callers that need
    /// to validate or pre-size `apply`'s output (e.g. the shuffler) must use this
    /// instead of assuming the input and output row counts match.
    ///
    /// For those two, this is `sizes.to_counts(num_samples)`'s sum, not
    /// `num_samples` itself: `to_counts` can emit less than its input (e.g.
    /// `Fixed(n)` when `n` does not divide `num_samples` evenly, or explicit
    /// `counts`/`ratios` that do not use every sample) and `sampled_rows` only
    /// ever emits exactly what `to_counts` returns.
    pub(crate) fn try_output_row_count(&self, num_rows: u64) -> Result<u64> {
        match &self.strategy {
            SplitStrategy::Bootstrap {
                num_samples, sizes, ..
            }
            | SplitStrategy::Weighted {
                num_samples, sizes, ..
            } => sizes.checked_total_rows(*num_samples),
            _ => Ok(num_rows),
        }
    }

    pub fn output_row_count(&self, num_rows: u64) -> u64 {
        match &self.strategy {
            SplitStrategy::Bootstrap {
                num_samples, sizes, ..
            }
            | SplitStrategy::Weighted {
                num_samples, sizes, ..
            } => match sizes {
                SplitSizes::Fixed(num_splits) => {
                    debug_assert!(*num_splits > 0, "Fixed split count must be > 0");
                    num_samples
                        .checked_div(*num_splits)
                        .map_or(0, |rows_per_split| rows_per_split * *num_splits)
                }
                SplitSizes::Counts(counts) => {
                    counts.iter().copied().fold(0u64, u64::saturating_add)
                }
                SplitSizes::Percentages(_) => sizes
                    .to_counts(*num_samples)
                    .iter()
                    .copied()
                    .fold(0u64, u64::saturating_add),
            },
            _ => num_rows,
        }
    }
}

/// Split configuration - either percentages or absolute counts
///
/// If the percentages do not sum to 1.0 (or the counts do not sum to the total number of rows)
/// the remaining rows will not be included in the permutation.
///
/// The default implementation assigns all rows to a single split.
#[derive(Debug, Clone)]
pub enum SplitSizes {
    /// Percentage splits (must sum to <= 1.0, allowing for f64 rounding)
    ///
    /// The number of rows in each split starts at the nearest integer to the percentage
    /// multiplied by the total number of rows. If rounding needs to be reconciled with the
    /// total, adjust splits rounded in the relevant direction in input order when that is
    /// sufficient to reconcile the counts. For row totals within the consecutive integer
    /// range of f64, a ratio that round-trips from a whole-row quota is treated as exact.
    /// Use [Self::Counts] when exact counts are needed.
    Percentages(Vec<f64>),
    /// Absolute row counts per split
    ///
    /// If the dataset doesn't contain enough matching rows to fill all splits then an error
    /// will be raised.
    Counts(Vec<u64>),
    /// Divides data into a fixed number of splits
    ///
    /// Will divide the data evenly.
    ///
    /// If the number of rows is not divisible by the number of splits then the rows per split
    /// is rounded down.
    Fixed(u64),
}

impl Default for SplitSizes {
    fn default() -> Self {
        Self::Percentages(vec![1.0])
    }
}

impl SplitSizes {
    pub(crate) fn is_single_split(&self) -> bool {
        match self {
            Self::Percentages(percentages) => percentages.len() <= 1,
            Self::Counts(counts) => counts.len() <= 1,
            Self::Fixed(num_splits) => *num_splits <= 1,
        }
    }

    pub fn validate(&self, num_rows: u64) -> Result<()> {
        match self {
            Self::Percentages(percentages) => {
                if percentages.is_empty() {
                    return Err(Error::InvalidInput {
                        message: "Split percentages must not be empty".to_string(),
                    });
                }
                for percentage in percentages {
                    if !(0.0..=1.0).contains(percentage) {
                        return Err(Error::InvalidInput {
                            message: "Split percentages must be between 0.0 and 1.0".to_string(),
                        });
                    }
                    // A one-row ratio such as 1/49 can multiply back to just below 1.0, so
                    // treat a ratio that round-trips as exact, like `percentages_to_counts`.
                    let num_rows_f64 = num_rows as f64;
                    if percentage * num_rows_f64 < 1.0 && *percentage != 1.0 / num_rows_f64 {
                        return Err(Error::InvalidInput {
                            message: format!(
                                "One of the splits has {}% of {} rows which rounds to 0 rows",
                                percentage * 100.0,
                                num_rows
                            ),
                        });
                    }
                }
                // Ratios that sum to 1.0 on paper can add up to slightly more in f64, depending
                // on their order. Only allow for that error, which grows with the ratio count.
                let max_sum = 1.0 + percentages.len() as f64 * f64::EPSILON;
                if percentages.iter().sum::<f64>() > max_sum {
                    return Err(Error::InvalidInput {
                        message: "Split percentages must sum to 1.0 or less".to_string(),
                    });
                }
            }
            Self::Counts(counts) => {
                if counts.is_empty() {
                    return Err(Error::InvalidInput {
                        message: "Split counts must not be empty".to_string(),
                    });
                }
                let total_rows = counts
                    .iter()
                    .try_fold(0u64, |acc, &c| acc.checked_add(c))
                    .ok_or_else(|| Error::InvalidInput {
                        message: "Split counts overflowed u64".to_string(),
                    })?;
                if total_rows > num_rows {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Split counts specified {} rows but only {} are available",
                            total_rows, num_rows
                        ),
                    });
                }
                if counts.contains(&0) {
                    return Err(Error::InvalidInput {
                        message: "Split counts must be greater than 0".to_string(),
                    });
                }
            }
            Self::Fixed(num_splits) => {
                if *num_splits == 0 {
                    return Err(Error::InvalidInput {
                        message: "Split fixed config must specify at least 1 split".to_string(),
                    });
                }
                if *num_splits > MAX_U64_VEC_LEN {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Split fixed config specified {} splits which exceeds the maximum representable split count ({})",
                            *num_splits, MAX_U64_VEC_LEN
                        ),
                    });
                }
                if *num_splits > num_rows {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Split fixed config specified {} splits but only {} rows are available.  Must have at least 1 row per split.",
                            *num_splits, num_rows
                        ),
                    });
                }
                if (num_rows / num_splits) == 0 {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Split fixed config specified {} splits but only {} rows are available.  Must have at least 1 row per split.",
                            *num_splits, num_rows
                        ),
                    });
                }
            }
        }
        Ok(())
    }

    fn percentages_to_counts(percentages: &[f64], num_rows: u64) -> Result<Vec<u64>> {
        let mut counts = Vec::<u64>::new();
        counts
            .try_reserve_exact(percentages.len())
            .map_err(|_| Error::InvalidInput {
                message: format!(
                    "Split percentages count ({}) is too large to allocate in memory",
                    percentages.len()
                ),
            })?;

        let mut percentage_sum = 0.0_f64;
        let mut sum: u128 = 0;
        for &p in percentages {
            let count = (p * (num_rows as f64)).round() as u64;
            percentage_sum += p;
            sum += count as u128;
            counts.push(count);
        }

        let num_rows_u128 = num_rows as u128;
        let is_basically_one = (num_rows as f64 - percentage_sum * num_rows as f64).abs() < 0.5;

        let rounding_error = |percentage: f64, count: u64| {
            // Decimal ratios are rounded to f64 before multiplication. For
            // example, 0.29 * 100 is the float just below 29. When both
            // integers are exactly representable, the inverse division
            // identifies the f64 representation of an exact count/rows ratio
            // without a tolerance that could mask genuine fractional quotas.
            if num_rows != 0
                && num_rows <= (1u64 << f64::MANTISSA_DIGITS)
                && percentage == count as f64 / num_rows as f64
            {
                0.0
            } else {
                count as f64 - percentage * num_rows as f64
            }
        };

        // If the sum of percentages is close to 1.0 then rounding errors can add up
        // to more or less than num_rows.
        //
        if sum > num_rows_u128 {
            let mut excess = sum - num_rows_u128;
            // Reconcile rounding with the total without taking a row from a split
            // whose quota was already exact or rounded down.
            let rounded_up = percentages
                .iter()
                .zip(&counts)
                .filter(|(p, count)| rounding_error(**p, **count) > 0.0)
                .count() as u128;
            if rounded_up >= excess {
                for (&percentage, count) in percentages.iter().zip(&mut counts) {
                    if excess == 0 {
                        break;
                    }
                    if rounding_error(percentage, *count) > 0.0 {
                        *count -= 1;
                        excess -= 1;
                    }
                }
            }

            // If floating-point precision at very large row counts prevents a
            // complete quota-respecting correction, retain the bulk reconciliation.
            while excess > 0 {
                let mut nonzero_count: u128 = 0;
                let mut min_nonzero: u64 = u64::MAX;
                for &c in &counts {
                    if c > 0 {
                        nonzero_count += 1;
                        if c < min_nonzero {
                            min_nonzero = c;
                        }
                    }
                }
                if nonzero_count == 0 {
                    break;
                }
                let full_rounds = (excess / nonzero_count).min(min_nonzero as u128);
                if full_rounds > 0 {
                    let decrement = full_rounds as u64;
                    for c in &mut counts {
                        if *c > 0 {
                            *c -= decrement;
                        }
                    }
                    excess -= full_rounds * nonzero_count;
                } else {
                    for c in &mut counts {
                        if excess == 0 {
                            break;
                        }
                        if *c > 0 {
                            *c -= 1;
                            excess -= 1;
                        }
                    }
                }
            }
        } else if is_basically_one && sum < num_rows_u128 && !counts.is_empty() {
            // On the other hand, if the percentages sum to ~1.0 then we also shouldn't _lose_
            // rows due to rounding errors.
            let mut deficit = num_rows_u128 - sum;
            // Prefer splits that rounded down over those whose quotas were
            // already exact or rounded up.
            let rounded_down = percentages
                .iter()
                .zip(&counts)
                .filter(|(p, count)| rounding_error(**p, **count) < 0.0)
                .count() as u128;
            if rounded_down >= deficit {
                for (&percentage, count) in percentages.iter().zip(&mut counts) {
                    if deficit == 0 {
                        break;
                    }
                    if rounding_error(percentage, *count) < 0.0 {
                        *count += 1;
                        deficit -= 1;
                    }
                }
            }

            // Preserve the bulk reconciliation for cases beyond f64 precision.
            let len = counts.len() as u128;
            let base_add = (deficit / len) as u64;
            let rem = (deficit % len) as usize;
            for (idx, count) in counts.iter_mut().enumerate() {
                *count += base_add + u64::from(idx < rem);
            }
        }

        Ok(counts)
    }

    pub(crate) fn checked_total_rows(&self, num_rows: u64) -> Result<u64> {
        match self {
            Self::Percentages(percentages) => {
                let counts = Self::percentages_to_counts(percentages, num_rows)?;
                counts
                    .iter()
                    .try_fold(0u64, |acc, &c| acc.checked_add(c))
                    .ok_or_else(|| Error::InvalidInput {
                        message: "Split percentage counts overflowed u64".to_string(),
                    })
            }
            Self::Counts(counts) => {
                let total = counts
                    .iter()
                    .try_fold(0u64, |acc, &c| acc.checked_add(c))
                    .ok_or_else(|| Error::InvalidInput {
                        message: "Split counts overflowed u64".to_string(),
                    })?;
                if total > num_rows {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Split counts specified {} rows but only {} are available",
                            total, num_rows
                        ),
                    });
                }
                Ok(total)
            }
            Self::Fixed(num_splits) => {
                if *num_splits == 0 {
                    return Err(Error::InvalidInput {
                        message: "Split fixed config must specify at least 1 split".to_string(),
                    });
                }
                Ok((num_rows / *num_splits) * *num_splits)
            }
        }
    }

    pub(crate) fn try_to_counts(&self, num_rows: u64) -> Result<Vec<u64>> {
        let sizes = match self {
            Self::Percentages(percentages) => Self::percentages_to_counts(percentages, num_rows)?,
            Self::Counts(counts) => {
                let total = counts
                    .iter()
                    .try_fold(0u64, |acc, &c| acc.checked_add(c))
                    .ok_or_else(|| Error::InvalidInput {
                        message: "Split counts overflowed u64".to_string(),
                    })?;
                if total > num_rows {
                    return Err(Error::InvalidInput {
                        message: format!(
                            "Split counts specified {} rows but only {} are available",
                            total, num_rows
                        ),
                    });
                }
                let mut out = Vec::<u64>::new();
                out.try_reserve_exact(counts.len())
                    .map_err(|_| Error::InvalidInput {
                        message: format!(
                            "Split counts length ({}) is too large to allocate in memory",
                            counts.len()
                        ),
                    })?;
                out.extend_from_slice(counts);
                out
            }
            Self::Fixed(num_splits) => {
                if *num_splits == 0 {
                    return Err(Error::InvalidInput {
                        message: "Split fixed config must specify at least 1 split".to_string(),
                    });
                }
                let num_splits_usize =
                    usize::try_from(*num_splits).map_err(|_| Error::InvalidInput {
                        message: format!(
                            "Split fixed config specified {} splits which is too large to allocate in memory",
                            *num_splits
                        ),
                    })?;
                let rows_per_split = num_rows / *num_splits;
                let mut out = Vec::<u64>::new();
                out.try_reserve_exact(num_splits_usize)
                    .map_err(|_| Error::InvalidInput {
                        message: format!(
                            "Split fixed config specified {} splits which is too large to allocate in memory",
                            *num_splits
                        ),
                    })?;
                out.resize(num_splits_usize, rows_per_split);
                out
            }
        };

        assert!(sizes.iter().map(|&c| c as u128).sum::<u128>() <= num_rows as u128);

        Ok(sizes)
    }

    pub fn to_counts(&self, num_rows: u64) -> Vec<u64> {
        let sizes = match self {
            Self::Percentages(percentages) => Self::percentages_to_counts(percentages, num_rows)
                .expect("Split percentages allocation failed"),
            Self::Counts(counts) => counts.clone(),
            Self::Fixed(num_splits) => {
                let rows_per_split = num_rows / *num_splits;
                vec![rows_per_split; *num_splits as usize]
            }
        };

        assert!(sizes.iter().map(|&c| c as u128).sum::<u128>() <= num_rows as u128);

        sizes
    }
}

#[cfg(test)]
mod tests {
    use crate::arrow::LanceDbDatagenExt;

    use super::*;
    use arrow::{
        array::AsArray,
        compute::concat_batches,
        datatypes::{Int32Type, UInt64Type},
    };
    use arrow_array::Int32Array;
    use futures::TryStreamExt;
    use lance_datagen::{BatchCount, ByteCount, RowCount, Seed};
    use std::sync::Arc;

    const ID_COLUMN: &str = "id";

    #[test]
    fn test_split_sizes_percentages_validation() {
        // Valid percentages
        let sizes = SplitSizes::Percentages(vec![0.7, 0.3]);
        assert!(sizes.validate(100).is_ok());

        // Sum > 1.0
        let sizes = SplitSizes::Percentages(vec![0.7, 0.4]);
        assert!(sizes.validate(100).is_err());

        // Negative percentage
        let sizes = SplitSizes::Percentages(vec![-0.1, 0.5]);
        assert!(sizes.validate(100).is_err());

        // Percentage > 1.0
        let sizes = SplitSizes::Percentages(vec![1.5]);
        assert!(sizes.validate(100).is_err());

        // Percentage rounds to 0 rows
        let sizes = SplitSizes::Percentages(vec![0.001]);
        assert!(sizes.validate(100).is_err());
    }

    #[test]
    fn test_split_sizes_percentages_validation_sum_rounding() {
        // These sum to 1.0 on paper but to 1.0000000000000002 in f64.
        for (percentages, expected) in [
            (vec![0.4, 0.2, 0.3, 0.1], vec![40, 20, 30, 10]),
            (vec![0.65, 0.2, 0.05, 0.1], vec![65, 20, 5, 10]),
            (vec![0.33, 0.56, 0.11], vec![33, 56, 11]),
        ] {
            assert!(percentages.iter().sum::<f64>() > 1.0);
            let sizes = SplitSizes::Percentages(percentages);
            sizes.validate(100).unwrap();
            assert_eq!(sizes.to_counts(100), expected);

            // Every strategy that takes ratios accepts them.
            for strategy in [
                SplitStrategy::Sequential {
                    sizes: sizes.clone(),
                },
                SplitStrategy::Random {
                    seed: Some(42),
                    sizes: sizes.clone(),
                    clump_size: None,
                },
                SplitStrategy::Bootstrap {
                    num_samples: 100,
                    sizes: sizes.clone(),
                    seed: Some(42),
                },
            ] {
                strategy.validate(100).unwrap();
            }
        }

        // Sums that are really over 1.0 are still rejected.
        for percentages in [vec![0.6, 0.401], vec![0.5, 0.5 + 1e-9]] {
            assert!(SplitSizes::Percentages(percentages).validate(100).is_err());
        }
    }

    #[test]
    fn test_split_sizes_percentages_validation_one_row_rounding() {
        // 1/49 is exactly one row of 49, but 1/49 * 49 is just below 1.0 in f64.
        let one_row = 1.0 / 49.0;
        assert!(one_row * 49.0 < 1.0);
        let sizes = SplitSizes::Percentages(vec![one_row; 49]);
        sizes.validate(49).unwrap();
        assert_eq!(sizes.to_counts(49), vec![1; 49]);

        // A ratio that is really less than one row is still rejected.
        let sizes = SplitSizes::Percentages(vec![0.0099, 0.5]);
        assert!(sizes.validate(100).is_err());
    }

    #[test]
    fn test_split_sizes_counts_validation() {
        // Valid counts
        let sizes = SplitSizes::Counts(vec![30, 70]);
        assert!(sizes.validate(100).is_ok());

        // Sum > num_rows
        let sizes = SplitSizes::Counts(vec![60, 50]);
        assert!(sizes.validate(100).is_err());

        // Counts are 0
        let sizes = SplitSizes::Counts(vec![0, 100]);
        assert!(sizes.validate(100).is_err());
    }

    #[test]
    fn test_split_sizes_fixed_validation() {
        // Valid fixed splits
        let sizes = SplitSizes::Fixed(5);
        assert!(sizes.validate(100).is_ok());

        // More splits than rows
        let sizes = SplitSizes::Fixed(150);
        assert!(sizes.validate(100).is_err());
    }

    #[test]
    fn test_split_sizes_to_sizes_percentages() {
        let sizes = SplitSizes::Percentages(vec![0.3, 0.7]);
        let result = sizes.to_counts(100);
        assert_eq!(result, vec![30, 70]);

        // Test rounding
        let sizes = SplitSizes::Percentages(vec![0.3, 0.41]);
        let result = sizes.to_counts(70);
        assert_eq!(result, vec![21, 29]);
    }

    #[test]
    fn test_split_sizes_percentages_reconcile_rounding() {
        // The first split is exactly one row, so a rounded-up split must
        // provide the adjustment.
        let sizes = SplitSizes::Percentages(vec![0.01, 0.495, 0.495]);
        sizes.validate(100).unwrap();
        assert_eq!(sizes.to_counts(100), vec![1, 49, 50]);
        assert_eq!(sizes.checked_total_rows(100).unwrap(), 100);

        // A deficit must also adjust a rounded quota rather than an exact one.
        let sizes = SplitSizes::Percentages(vec![0.1, 0.233, 0.333, 0.334]);
        sizes.validate(10).unwrap();
        assert_eq!(sizes.to_counts(10), vec![1, 3, 3, 3]);
        assert_eq!(sizes.checked_total_rows(10).unwrap(), 10);

        // Equal rounding errors retain the existing input-order correction.
        let sizes = SplitSizes::Percentages(vec![0.5, 0.5]);
        assert_eq!(sizes.to_counts(101), vec![50, 51]);

        // Ratios that deliberately leave some rows unassigned still do so.
        let sizes = SplitSizes::Percentages(vec![0.3, 0.41]);
        assert_eq!(sizes.to_counts(70), vec![21, 29]);
    }

    #[test]
    fn test_split_sizes_percentages_decimal_quotas() {
        // These mathematically integral quotas multiply to the neighboring f64
        // below or above the integer, respectively.
        let sizes = SplitSizes::Percentages(vec![0.29, 0.355, 0.355]);
        sizes.validate(100).unwrap();
        assert_eq!(sizes.to_counts(100), vec![29, 35, 36]);

        let sizes = SplitSizes::Percentages(vec![0.07, 0.313, 0.313, 0.304]);
        sizes.validate(100).unwrap();
        assert_eq!(sizes.to_counts(100), vec![7, 32, 31, 30]);

        // Genuine fractional quotas near an integer retain the input-order
        // adjustment; do not snap them to integers with a fixed epsilon.
        let sizes = SplitSizes::Percentages(vec![0.28999999, 0.35500001, 0.355]);
        sizes.validate(100).unwrap();
        assert_eq!(sizes.to_counts(100), vec![28, 36, 36]);

        let sizes = SplitSizes::Percentages(vec![0.07000001, 0.31299999, 0.313, 0.304]);
        sizes.validate(100).unwrap();
        assert_eq!(sizes.to_counts(100), vec![8, 31, 31, 30]);

        // Empty input and explicit zero-sized ratios keep their existing
        // validation and allocation behavior.
        let sizes = SplitSizes::Percentages(vec![0.4, 0.6]);
        assert!(sizes.validate(0).is_err());
        assert_eq!(sizes.to_counts(0), vec![0, 0]);
        let sizes = SplitSizes::Percentages(vec![0.0, 1.0]);
        assert!(sizes.validate(100).is_err());
        assert_eq!(sizes.to_counts(100), vec![0, 100]);
    }

    #[test]
    fn test_split_sizes_percentages_rational_quota_matrix() {
        let mut checked = 0;
        for num_rows in [
            7u64, 10, 11, 17, 23, 29, 37, 50, 60, 99, 100, 101, 120, 128, 200,
        ] {
            for exact in 1..=num_rows - 5 {
                let remaining = num_rows - exact;
                // Integer tenths of rows give an exact reference for both
                // reconciliation directions, ties, already balanced quotas,
                // and intentional partial totals.
                for mut quotas in [
                    vec![10 * exact, 16, 16, 10 * (remaining - 4) + 8],
                    vec![10 * exact, 14, 13, 10 * (remaining - 3) + 3],
                    vec![10 * exact, 15, 10 * (remaining - 2) + 5],
                    vec![10 * exact, 10 * (remaining - 2), 20],
                    vec![10 * exact, 16, 10 * (remaining - 4) + 4],
                ] {
                    for _ in 0..quotas.len() {
                        let ratios: Vec<_> = quotas
                            .iter()
                            .map(|q| *q as f64 / (10 * num_rows) as f64)
                            .collect();
                        // Keep the existing first-stage rounding rule (including
                        // f64 ties). Use exact rational quotas for the correction
                        // oracle so the test is independent of float comparisons.
                        let mut expected: Vec<_> = ratios
                            .iter()
                            .map(|p| (p * num_rows as f64).round() as u64)
                            .collect();
                        let initial_total = expected.iter().sum::<u64>();
                        let full = quotas.iter().sum::<u64>() == 10 * num_rows;
                        let target = if full || initial_total > num_rows {
                            num_rows
                        } else {
                            initial_total
                        };
                        let mut total = initial_total;
                        for (count, quota) in expected.iter_mut().zip(&quotas) {
                            if total > target && *count * 10 > *quota {
                                *count -= 1;
                                total -= 1;
                            } else if total < target && *count * 10 < *quota {
                                *count += 1;
                                total += 1;
                            }
                        }
                        assert_eq!(total, target);

                        // Exercise allocation separately from ratio-sum validation.
                        let sizes = SplitSizes::Percentages(ratios);
                        let actual = sizes.to_counts(num_rows);
                        assert_eq!(actual, expected, "rows={num_rows}, quotas={quotas:?}");
                        assert_eq!(sizes.checked_total_rows(num_rows).unwrap(), target);
                        assert_eq!(actual.iter().sum::<u64>(), target);
                        assert_eq!(sizes.to_counts(num_rows), actual);
                        for (count, quota) in actual.iter().zip(&quotas) {
                            assert!(*count >= quota / 10 && *count <= quota.div_ceil(10));
                        }
                        checked += 1;
                        quotas.rotate_left(1);
                    }
                }
            }
        }
        assert_eq!(checked, 15_589);
    }

    #[test]
    fn test_split_sizes_to_sizes_fixed() {
        let sizes = SplitSizes::Fixed(4);
        let result = sizes.to_counts(100);
        assert_eq!(result, vec![25, 25, 25, 25]);

        // Test with remainder
        let sizes = SplitSizes::Fixed(3);
        let result = sizes.to_counts(10);
        assert_eq!(result, vec![3, 3, 3]);
    }

    fn test_data() -> SendableRecordBatchStream {
        lance_datagen::gen_batch()
            .with_seed(Seed::from(42))
            .col(ID_COLUMN, lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(10), BatchCount::from(5))
    }

    async fn verify_splitter(
        splitter: Splitter,
        data: SendableRecordBatchStream,
        num_rows: u64,
        expected_split_sizes: &[u64],
        row_ids_in_order: bool,
    ) {
        let split_batches = splitter
            .apply(data, num_rows)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let schema = split_batches[0].schema();
        let split_batch = concat_batches(&schema, &split_batches).unwrap();

        let total_split_sizes = expected_split_sizes.iter().sum::<u64>();

        assert_eq!(split_batch.num_rows(), total_split_sizes as usize);
        let mut expected = Vec::with_capacity(total_split_sizes as usize);
        for (i, size) in expected_split_sizes.iter().enumerate() {
            expected.extend(std::iter::repeat_n(i as u64, *size as usize));
        }
        let expected = Arc::new(UInt64Array::from(expected)) as Arc<dyn Array>;

        assert_eq!(&expected, split_batch.column(1));

        let expected_row_ids =
            Arc::new(Int32Array::from_iter_values(0..total_split_sizes as i32)) as Arc<dyn Array>;
        if row_ids_in_order {
            assert_eq!(&expected_row_ids, split_batch.column(0));
        } else {
            assert_ne!(&expected_row_ids, split_batch.column(0));
        }
    }

    #[tokio::test]
    async fn test_fixed_sequential_split() {
        let splitter = Splitter::new(
            // Sequential splitting doesn't need a temp dir
            TemporaryDirectory::None,
            SplitStrategy::Sequential {
                sizes: SplitSizes::Fixed(3),
            },
        );

        verify_splitter(splitter, test_data(), 50, &[16, 16, 16], true).await;
    }

    #[tokio::test]
    async fn test_fixed_random_split() {
        let splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Random {
                seed: Some(42),
                sizes: SplitSizes::Fixed(3),
                clump_size: None,
            },
        );

        verify_splitter(splitter, test_data(), 50, &[16, 16, 16], false).await;
    }

    #[tokio::test]
    async fn test_counts_sequential_split() {
        let splitter = Splitter::new(
            // Sequential splitting doesn't need a temp dir
            TemporaryDirectory::None,
            SplitStrategy::Sequential {
                sizes: SplitSizes::Counts(vec![5, 15, 10]),
            },
        );

        verify_splitter(splitter, test_data(), 50, &[5, 15, 10], true).await;
    }

    #[tokio::test]
    async fn test_counts_random_split() {
        let splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Random {
                seed: Some(42),
                sizes: SplitSizes::Counts(vec![5, 15, 10]),
                clump_size: None,
            },
        );

        verify_splitter(splitter, test_data(), 50, &[5, 15, 10], false).await;
    }

    #[tokio::test]
    async fn test_percentages_sequential_split() {
        let splitter = Splitter::new(
            // Sequential splitting doesn't need a temp dir
            TemporaryDirectory::None,
            SplitStrategy::Sequential {
                sizes: SplitSizes::Percentages(vec![0.217, 0.168, 0.17]),
            },
        );

        verify_splitter(splitter, test_data(), 50, &[11, 8, 9], true).await;
    }

    #[tokio::test]
    async fn test_percentages_random_split() {
        let splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Random {
                seed: Some(42),
                sizes: SplitSizes::Percentages(vec![0.217, 0.168, 0.17]),
                clump_size: None,
            },
        );

        verify_splitter(splitter, test_data(), 50, &[11, 8, 9], false).await;
    }

    #[tokio::test]
    async fn test_hash_split() {
        let data = lance_datagen::gen_batch()
            .with_seed(Seed::from(42))
            .col(
                "hash1",
                lance_datagen::array::rand_utf8(ByteCount::from(10), false),
            )
            .col("hash2", lance_datagen::array::step::<Int32Type>())
            .col(ID_COLUMN, lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(10), BatchCount::from(5));

        let splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Hash {
                columns: vec!["hash1".to_string(), "hash2".to_string()],
                split_weights: vec![1, 2],
                discard_weight: 1,
            },
        );

        let split_batches = splitter
            .apply(data, 10)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let schema = split_batches[0].schema();
        let split_batch = concat_batches(&schema, &split_batches).unwrap();

        // These assertions are all based on fixed seed in data generation but they match
        // up roughly to what we expect (25% discarded, 25% in split 0, 50% in split 1)

        // 8 rows (16%) are discarded because discard_weight is 1
        assert_eq!(split_batch.num_rows(), 42);
        assert_eq!(split_batch.num_columns(), 2);

        let split_ids = split_batch.column(1).as_primitive::<UInt64Type>().values();
        let num_in_split_0 = split_ids.iter().filter(|v| **v == 0).count();
        let num_in_split_1 = split_ids.iter().filter(|v| **v == 1).count();

        assert_eq!(num_in_split_0, 12); // 24%
        assert_eq!(num_in_split_1, 30); // 60%
    }

    #[tokio::test]
    async fn test_bootstrap_split_schema_and_counts() {
        let splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Bootstrap {
                num_samples: 1000,
                sizes: SplitSizes::Fixed(4),
                seed: Some(42),
            },
        );

        let split_batches = splitter
            .apply(test_data(), 50)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let schema = split_batches[0].schema();
        let split_batch = concat_batches(&schema, &split_batches).unwrap();

        // Schema stays exactly [row_id, split_id], same as every other strategy.
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(field_names, vec!["id", SPLIT_ID_COLUMN]);

        // Output row count is num_samples, not num_rows (50) -- sampling is with replacement.
        assert_eq!(split_batch.num_rows(), 1000);

        let split_ids = split_batch.column(1).as_primitive::<UInt64Type>().values();
        for split_id in [0u64, 1, 2, 3] {
            assert_eq!(split_ids.iter().filter(|v| **v == split_id).count(), 250);
        }

        // With 1000 draws from only 50 distinct rows, some row id must repeat.
        let row_ids = split_batch.column(0).as_primitive::<Int32Type>().values();
        let mut seen = std::collections::HashSet::new();
        assert!(!row_ids.iter().all(|v| seen.insert(*v)));
    }

    #[tokio::test]
    async fn test_bootstrap_split_seed_is_reproducible() {
        let make_splitter = || {
            Splitter::new(
                TemporaryDirectory::None,
                SplitStrategy::Bootstrap {
                    num_samples: 200,
                    sizes: SplitSizes::Fixed(2),
                    seed: Some(7),
                },
            )
        };

        let first = make_splitter()
            .apply(test_data(), 50)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let second = make_splitter()
            .apply(test_data(), 50)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();

        let schema = first[0].schema();
        let first = concat_batches(&schema, &first).unwrap();
        let second = concat_batches(&schema, &second).unwrap();
        assert_eq!(first.column(0), second.column(0));
        assert_eq!(first.column(1), second.column(1));
    }

    #[tokio::test]
    async fn test_bootstrap_split_respects_filter() {
        // Bootstrap is driven through a filter the same way every other strategy is -- the
        // base table rows reaching Splitter::apply are already filtered by the time they get
        // here, so this exercises the same num_rows=0 guard a fully-filtered-out population
        // would hit.
        let splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Bootstrap {
                num_samples: 10,
                sizes: SplitSizes::Fixed(1),
                seed: Some(1),
            },
        );
        let Err(err) = splitter.apply(test_data(), 0).await else {
            panic!("expected Bootstrap over zero eligible rows to fail");
        };
        assert!(err.to_string().contains("at least one eligible row"));
    }

    /// Checkpoints depend on a seed drawing the same rows in every release.
    #[tokio::test]
    async fn test_bootstrap_draws_the_documented_example() {
        let rows = lance_datagen::gen_batch()
            .col(ID_COLUMN, lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(5), BatchCount::from(1));
        let splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Bootstrap {
                num_samples: 8,
                sizes: SplitSizes::Fixed(2),
                seed: Some(42),
            },
        );
        let batches = splitter.apply(rows, 5).await.unwrap();
        let batches: Vec<RecordBatch> = batches.try_collect().await.unwrap();
        let row_ids = batches[0].column(0).as_primitive::<Int32Type>();
        let split_ids = batches[0].column(1).as_primitive::<UInt64Type>();
        assert_eq!(row_ids.values(), &[0, 2, 4, 4, 4, 4, 1, 2]);
        assert_eq!(split_ids.values(), &[0, 0, 0, 0, 1, 1, 1, 1]);
    }

    /// Draws from rows 100, 101, ... with these weights. Returns `(row_id, split_id)` pairs.
    async fn draw_weighted(
        weights: arrow_array::ArrayRef,
        num_samples: u64,
        replacement: bool,
        sizes: SplitSizes,
        seed: u64,
    ) -> Result<Vec<(u64, u64)>> {
        let num_rows = weights.len() as u64;
        let row_ids = UInt64Array::from_iter_values(100..100 + num_rows);
        let batch = RecordBatch::try_from_iter_with_nullable([
            (SAMPLE_WEIGHT_COLUMN, weights, true),
            (ROW_ID, Arc::new(row_ids) as _, false),
        ])?;
        // Two batches, to check that rows are drawn across all of them.
        let half = batch.num_rows() / 2;
        let batches = [
            batch.slice(0, half),
            batch.slice(half, batch.num_rows() - half),
        ];
        let source =
            SimpleRecordBatchStream::new(futures::stream::iter(batches.map(Ok)), batch.schema());
        let splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Weighted {
                weight: "unused".to_string(),
                num_samples,
                replacement,
                sizes,
                seed: Some(seed),
            },
        );
        let output_rows = splitter.try_output_row_count(num_rows)?;
        let batches: Vec<RecordBatch> = splitter
            .apply(Box::pin(source), num_rows)
            .await?
            .try_collect()
            .await?;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows() as u64, output_rows);
        assert_eq!(batches[0].schema().field(0).name(), ROW_ID);
        assert_eq!(batches[0].schema().field(1).name(), SPLIT_ID_COLUMN);
        let [row_ids, split_ids] =
            [0, 1].map(|i| batches[0].column(i).as_primitive::<UInt64Type>().values());
        Ok(row_ids
            .iter()
            .copied()
            .zip(split_ids.iter().copied())
            .collect())
    }

    #[tokio::test]
    async fn test_weighted_with_replacement_matches_weights() {
        let weights = || Arc::new(Int32Array::from(vec![1, 0, 3, 0, 6, 0])) as _;
        let num_samples = 100_000;
        let sizes = SplitSizes::Fixed(2);
        let drawn = draw_weighted(weights(), num_samples, true, sizes.clone(), 42)
            .await
            .unwrap();
        assert_eq!(drawn.len(), num_samples as usize);

        for split in [0, 1] {
            for (row, expected) in [0.1, 0.0, 0.3, 0.0, 0.6, 0.0].into_iter().enumerate() {
                let entry = (100 + row as u64, split);
                let share = drawn.iter().filter(|e| **e == entry).count() as f64 / 50_000.0;
                assert!(
                    (share - expected).abs() < 0.01 && (expected > 0.0 || share == 0.0),
                    "row {row} is {share} of split {split}, expected {expected}"
                );
            }
        }

        let again = draw_weighted(weights(), num_samples, true, sizes.clone(), 42).await;
        assert_eq!(again.unwrap(), drawn);
        let other = draw_weighted(weights(), num_samples, true, sizes, 43).await;
        assert_ne!(other.unwrap(), drawn);

        // A split's sample does not depend on how many other splits there are.
        let one = draw_weighted(weights(), num_samples / 2, true, SplitSizes::Fixed(1), 42).await;
        assert_eq!(one.unwrap(), drawn[..num_samples as usize / 2]);
    }

    #[tokio::test]
    async fn test_weighted_without_replacement_matches_weights() {
        let weights = || Arc::new(arrow_array::Float32Array::from(vec![1.0, 0.0, 2.0, 3.0])) as _;
        let mut counts = [[0u32; 2]; 4];
        let trials = 20_000;
        for seed in 0..trials {
            let sizes = SplitSizes::Counts(vec![1, 1]);
            let drawn = draw_weighted(weights(), 2, false, sizes, seed)
                .await
                .unwrap();
            assert_ne!(drawn[0].0, drawn[1].0, "row repeated with seed {seed}");
            assert_eq!((drawn[0].1, drawn[1].1), (0, 1));
            for (row, split) in drawn {
                counts[row as usize - 100][split as usize] += 1;
            }
        }
        // The chance that drawing 2 rows one after another includes each row, for example
        // 1/6 + 2/6 * 1/4 + 3/6 * 1/3 for the first. Splits share it equally.
        for (row, included) in [5.0 / 12.0, 0.0, 11.0 / 15.0, 17.0 / 20.0]
            .into_iter()
            .enumerate()
        {
            for (split, count) in counts[row].into_iter().enumerate() {
                let share = count as f64 / trials as f64;
                let expected = included / 2.0;
                assert!(
                    (share - expected).abs() < 0.02 && (expected > 0.0 || count == 0),
                    "row {row} is in split {split} {share} of the time, expected {expected}"
                );
            }
        }

        // Drawing every eligible row returns each one exactly once.
        let mut all = draw_weighted(weights(), 3, false, SplitSizes::Fixed(1), 1)
            .await
            .unwrap();
        all.sort_unstable();
        assert_eq!(all, [(100, 0), (102, 0), (103, 0)]);
    }

    /// Only the ratios between weights matter, however small or large the weights are.
    #[tokio::test]
    async fn test_weighted_handles_extreme_weights() {
        let floats = |values: Vec<f64>| Arc::new(arrow_array::Float64Array::from(values)) as _;
        // The smallest positive value, and one where the sum of the weights is infinite.
        for unit in [f64::from_bits(1), f64::MAX / 4.0] {
            let weights = || floats(vec![unit, 2.0 * unit, 3.0 * unit]);
            let share = |drawn: &[(u64, u64)], row: u64, total: f64| {
                drawn.iter().filter(|entry| entry.0 == 100 + row).count() as f64 / total
            };

            let drawn = draw_weighted(weights(), 60_000, true, SplitSizes::Fixed(1), 42)
                .await
                .unwrap();
            for (row, expected) in [1.0 / 6.0, 2.0 / 6.0, 3.0 / 6.0].into_iter().enumerate() {
                let share = share(&drawn, row as u64, 60_000.0);
                assert!(
                    (share - expected).abs() < 0.01,
                    "row {row} is {share} of the sample, expected {expected} (unit {unit:e})"
                );
            }

            let mut drawn = Vec::new();
            for seed in 0..5_000 {
                let pair = draw_weighted(weights(), 2, false, SplitSizes::Fixed(1), seed).await;
                drawn.extend(pair.unwrap());
            }
            // See test_weighted_without_replacement_matches_weights.
            for (row, expected) in [5.0 / 12.0, 11.0 / 15.0, 17.0 / 20.0]
                .into_iter()
                .enumerate()
            {
                let share = share(&drawn, row as u64, 5_000.0);
                assert!(
                    (share - expected).abs() < 0.03,
                    "row {row} is drawn {share} of the time, expected {expected} (unit {unit:e})"
                );
            }
        }

        // A row with a weight above 0 still counts when another weight is far larger.
        let weights = floats(vec![f64::MAX, f64::from_bits(1)]);
        let mut drawn = draw_weighted(weights, 2, false, SplitSizes::Fixed(1), 1)
            .await
            .unwrap();
        drawn.sort_unstable();
        assert_eq!(drawn, [(100, 0), (101, 0)]);
    }

    #[tokio::test]
    async fn test_weighted_rejects_invalid_weights() {
        use arrow_array::{ArrayRef, Float64Array, StringArray};

        let floats = |values: Vec<Option<f64>>| Arc::new(Float64Array::from(values)) as ArrayRef;
        let cases = [
            (floats(vec![Some(1.0), None]), "must not be null"),
            (floats(vec![Some(1.0), Some(-1.0)]), "at least 0, got -1"),
            (floats(vec![Some(1.0), Some(f64::NAN)]), "got NaN"),
            (floats(vec![Some(1.0), Some(f64::INFINITY)]), "got inf"),
            (floats(vec![Some(0.0); 2]), "no rows with a weight above 0"),
            (
                Arc::new(StringArray::from(vec!["1", "2"])) as ArrayRef,
                "must be numeric, got Utf8",
            ),
        ];
        for (weights, expected) in cases {
            for replacement in [true, false] {
                let err = draw_weighted(weights.clone(), 2, replacement, SplitSizes::Fixed(1), 1)
                    .await
                    .unwrap_err();
                assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
                assert!(err.to_string().contains(expected), "{err}");
            }
        }

        // Rows with weight 0 do not count toward a sample without replacement.
        let weights = floats(vec![Some(1.0), Some(0.0), Some(1.0)]);
        let err = draw_weighted(weights, 3, false, SplitSizes::Fixed(1), 1)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("only 2 rows"), "{err}");
    }

    fn empty_data() -> SendableRecordBatchStream {
        lance_datagen::gen_batch()
            .with_seed(Seed::from(42))
            .col(ID_COLUMN, lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(0), BatchCount::from(1))
    }

    #[test]
    fn test_output_row_count() {
        // Bootstrap's output row count is independent of the input size -- every
        // other strategy's output matches its input. The shuffler relies on this
        // (see builder.rs) instead of assuming input and output row counts match.
        let bootstrap = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Bootstrap {
                num_samples: 1000,
                sizes: SplitSizes::Fixed(4),
                seed: Some(42),
            },
        );
        assert_eq!(bootstrap.output_row_count(50), 1000);

        // Not num_samples itself: `Fixed(3)` doesn't divide 1000 evenly, so
        // `to_counts` emits 333 * 3 = 999, one short of num_samples --
        // `apply_bootstrap` only ever emits exactly what `to_counts` returns.
        let bootstrap_uneven = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Bootstrap {
                num_samples: 1000,
                sizes: SplitSizes::Fixed(3),
                seed: Some(42),
            },
        );
        assert_eq!(bootstrap_uneven.output_row_count(50), 999);

        let sequential = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Sequential {
                sizes: SplitSizes::Fixed(2),
            },
        );
        assert_eq!(sequential.output_row_count(50), 50);
    }

    #[tokio::test]
    async fn test_bootstrap_rejects_empty_scan_cleanly() {
        // The eligibility count `validate` checks and this scan are two separate
        // queries against the table, not pinned to one snapshot -- a concurrent
        // delete could shrink the real scan to zero rows after `validate` already
        // passed on a nonzero count. Calling `apply_bootstrap` directly (bypassing
        // `apply`'s `validate`) reproduces exactly that: a scan that returns zero
        // rows regardless of what count was validated upstream. It must return a
        // clean `Err`, not panic on an out-of-range `take` or an empty-range
        // `random_range`.
        let splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Bootstrap {
                num_samples: 10,
                sizes: SplitSizes::Fixed(1),
                seed: Some(1),
            },
        );
        let Err(err) = splitter
            .apply_bootstrap(empty_data(), 10, &SplitSizes::Fixed(1), Some(1))
            .await
        else {
            panic!("expected Bootstrap over an empty scan to fail cleanly, not panic");
        };
        assert!(matches!(err, Error::InvalidInput { .. }));
        assert!(err.to_string().contains("no eligible rows"));

        // Real Lance/DataFusion scans with 0 matching rows yield 0 RecordBatches
        // (an empty stream), not a single 0-row batch.
        let zero_batch_stream = lance_datagen::gen_batch()
            .with_seed(Seed::from(42))
            .col(ID_COLUMN, lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(0), BatchCount::from(0));
        let Err(err) = splitter
            .apply_bootstrap(zero_batch_stream, 10, &SplitSizes::Fixed(1), Some(1))
            .await
        else {
            panic!("expected Bootstrap over a zero-batch scan to fail cleanly");
        };
        assert!(matches!(err, Error::InvalidInput { .. }));
        assert!(err.to_string().contains("no eligible rows"));
    }

    #[test]
    fn test_split_sizes_rejects_zero_empty_nan_and_overflow() {
        assert!(matches!(
            SplitSizes::Fixed(0).validate(100),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitSizes::Fixed(0).validate(0),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitSizes::Percentages(vec![]).validate(100),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitSizes::Counts(vec![]).validate(100),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitSizes::Percentages(vec![f64::NAN]).validate(100),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitSizes::Percentages(vec![0.5, f64::NAN]).validate(100),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitSizes::Percentages(vec![f64::INFINITY]).validate(100),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitSizes::Percentages(vec![f64::NEG_INFINITY]).validate(100),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitSizes::Counts(vec![u64::MAX, 1]).validate(100),
            Err(Error::InvalidInput { .. })
        ));
    }

    #[test]
    fn test_split_strategy_rejects_zero_clump_size_and_weight_overflow() {
        let random_zero_clump = SplitStrategy::Random {
            seed: None,
            sizes: SplitSizes::Fixed(2),
            clump_size: Some(0),
        };
        assert!(matches!(
            random_zero_clump.validate(100),
            Err(Error::InvalidInput { .. })
        ));

        let hash_weights_overflow = SplitStrategy::Hash {
            columns: vec![ID_COLUMN.to_string()],
            split_weights: vec![u64::MAX, 1],
            discard_weight: 0,
        };
        assert!(matches!(
            hash_weights_overflow.validate(100),
            Err(Error::InvalidInput { .. })
        ));

        let hash_discard_overflow = SplitStrategy::Hash {
            columns: vec![ID_COLUMN.to_string()],
            split_weights: vec![u64::MAX],
            discard_weight: 1,
        };
        assert!(matches!(
            hash_discard_overflow.validate(100),
            Err(Error::InvalidInput { .. })
        ));
    }

    #[tokio::test]
    async fn test_splitter_apply_rejects_invalid_configs_cleanly() {
        let invalid_strategies = vec![
            SplitStrategy::Sequential {
                sizes: SplitSizes::Fixed(0),
            },
            SplitStrategy::Sequential {
                sizes: SplitSizes::Percentages(vec![]),
            },
            SplitStrategy::Sequential {
                sizes: SplitSizes::Counts(vec![]),
            },
            SplitStrategy::Sequential {
                sizes: SplitSizes::Percentages(vec![f64::NAN]),
            },
            SplitStrategy::Random {
                seed: Some(42),
                sizes: SplitSizes::Fixed(2),
                clump_size: Some(0),
            },
        ];

        for strategy in invalid_strategies {
            let splitter = Splitter::new(TemporaryDirectory::None, strategy);
            let result = splitter.apply(test_data(), 50).await;
            assert!(matches!(result, Err(Error::InvalidInput { .. })));
        }
    }

    #[test]
    fn test_split_sizes_large_boundary_counts_and_validation() {
        // Rounding two 50% splits of u64::MAX produces 2^63 + 2^63 = 2^64 before
        // excess adjustment, which must not overflow u64 summation or signed diff.
        let half_max = SplitSizes::Percentages(vec![0.5, 0.5]).to_counts(u64::MAX);
        assert_eq!(half_max.len(), 2);
        assert_eq!(
            half_max.iter().map(|&c| c as u128).sum::<u128>(),
            u64::MAX as u128
        );

        let above_i64_max = (i64::MAX as u64) + 10;
        let large_pct = SplitSizes::Percentages(vec![0.6, 0.4]).to_counts(above_i64_max);
        assert_eq!(large_pct.len(), 2);
        assert!(large_pct.iter().map(|&c| c as u128).sum::<u128>() <= above_i64_max as u128);

        // Unrepresentable fixed split counts and bootstrap sample counts must be
        // rejected with InvalidInput without attempting large allocations.
        assert!(matches!(
            SplitSizes::Fixed(u64::MAX).validate(u64::MAX),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitStrategy::Bootstrap {
                num_samples: u64::MAX,
                sizes: SplitSizes::Fixed(u64::MAX),
                seed: Some(42),
            }
            .validate(10),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitStrategy::Bootstrap {
                num_samples: u64::MAX,
                sizes: SplitSizes::Percentages(vec![0.5, 0.5]),
                seed: Some(42),
            }
            .validate(10),
            Err(Error::InvalidInput { .. })
        ));

        // output_row_count and checked_total_rows must not allocate a Fixed split vector
        // or overflow on large percentage totals.
        let large_fixed_splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Bootstrap {
                num_samples: u64::MAX,
                sizes: SplitSizes::Fixed(u64::MAX),
                seed: Some(42),
            },
        );
        assert_eq!(large_fixed_splitter.output_row_count(10), u64::MAX);
        assert_eq!(
            large_fixed_splitter.try_output_row_count(10).unwrap(),
            u64::MAX
        );

        let large_pct_splitter = Splitter::new(
            TemporaryDirectory::None,
            SplitStrategy::Bootstrap {
                num_samples: u64::MAX,
                sizes: SplitSizes::Percentages(vec![0.5, 0.5]),
                seed: Some(42),
            },
        );
        assert_eq!(large_pct_splitter.output_row_count(10), u64::MAX);
        assert_eq!(
            large_pct_splitter.try_output_row_count(10).unwrap(),
            u64::MAX
        );

        // Fallible count planning must return InvalidInput without attempting a large
        // allocation when the split count exceeds the maximum representable Vec<u64>.
        assert!(matches!(
            SplitSizes::Fixed(u64::MAX).try_to_counts(u64::MAX),
            Err(Error::InvalidInput { .. })
        ));
        assert!(matches!(
            SplitSizes::Fixed(MAX_U64_VEC_LEN + 1).try_to_counts(MAX_U64_VEC_LEN + 1),
            Err(Error::InvalidInput { .. })
        ));
    }

    #[test]
    fn test_orders_by_split_id() {
        let ordered_strategies = vec![
            SplitStrategy::NoSplit,
            SplitStrategy::Sequential {
                sizes: SplitSizes::Fixed(2),
            },
            SplitStrategy::Random {
                seed: Some(42),
                sizes: SplitSizes::Fixed(2),
                clump_size: None,
            },
            SplitStrategy::Bootstrap {
                num_samples: 100,
                sizes: SplitSizes::Fixed(2),
                seed: Some(42),
            },
        ];
        for strategy in ordered_strategies {
            let splitter = Splitter::new(TemporaryDirectory::None, strategy);
            assert!(
                splitter.orders_by_split_id(),
                "expected orders_by_split_id() == true for {:?}",
                splitter.strategy
            );
        }

        let unordered_strategies = vec![
            SplitStrategy::Hash {
                columns: vec!["value".to_string()],
                split_weights: vec![1],
                discard_weight: 0,
            },
            SplitStrategy::Hash {
                columns: vec!["value".to_string()],
                split_weights: vec![1, 2],
                discard_weight: 0,
            },
            SplitStrategy::Calculated {
                calculation: "value % 3".to_string(),
            },
        ];
        for strategy in unordered_strategies {
            let splitter = Splitter::new(TemporaryDirectory::None, strategy);
            assert!(
                !splitter.orders_by_split_id(),
                "expected orders_by_split_id() == false for {:?}",
                splitter.strategy
            );
        }
    }

    #[test]
    fn test_has_single_split() {
        let single_sizes = vec![
            SplitSizes::Fixed(1),
            SplitSizes::Counts(vec![10]),
            SplitSizes::Percentages(vec![1.0]),
        ];
        let mut single_split_strategies = vec![
            SplitStrategy::NoSplit,
            SplitStrategy::Hash {
                columns: vec!["value".to_string()],
                split_weights: vec![1],
                discard_weight: 0,
            },
        ];
        for sizes in single_sizes {
            single_split_strategies.push(SplitStrategy::Sequential {
                sizes: sizes.clone(),
            });
            single_split_strategies.push(SplitStrategy::Random {
                seed: Some(42),
                sizes: sizes.clone(),
                clump_size: None,
            });
            single_split_strategies.push(SplitStrategy::Bootstrap {
                num_samples: 10,
                sizes,
                seed: Some(42),
            });
        }
        for strategy in single_split_strategies {
            let splitter = Splitter::new(TemporaryDirectory::None, strategy);
            assert!(
                splitter.has_single_split(),
                "expected has_single_split() == true for {:?}",
                splitter.strategy
            );
        }

        let multi_sizes = vec![
            SplitSizes::Fixed(2),
            SplitSizes::Counts(vec![5, 5]),
            SplitSizes::Percentages(vec![0.5, 0.5]),
        ];
        let mut multi_split_strategies = vec![
            SplitStrategy::Hash {
                columns: vec!["value".to_string()],
                split_weights: vec![1, 2],
                discard_weight: 0,
            },
            SplitStrategy::Calculated {
                calculation: "value % 3".to_string(),
            },
        ];
        for sizes in multi_sizes {
            multi_split_strategies.push(SplitStrategy::Sequential {
                sizes: sizes.clone(),
            });
            multi_split_strategies.push(SplitStrategy::Random {
                seed: Some(42),
                sizes: sizes.clone(),
                clump_size: None,
            });
            multi_split_strategies.push(SplitStrategy::Bootstrap {
                num_samples: 10,
                sizes,
                seed: Some(42),
            });
        }
        for strategy in multi_split_strategies {
            let splitter = Splitter::new(TemporaryDirectory::None, strategy);
            assert!(
                !splitter.has_single_split(),
                "expected has_single_split() == false for {:?}",
                splitter.strategy
            );
        }
    }

    #[tokio::test]
    async fn test_multi_run_shuffler_apply_sequential_orders_by_split_id() {
        let data = lance_datagen::gen_batch()
            .with_seed(Seed::from(42))
            .col(ID_COLUMN, lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(5));

        let shuffler = Shuffler::new(ShufflerConfig {
            seed: Some(42),
            max_rows_per_file: 100,
            temp_dir: TemporaryDirectory::OsDefault,
            clump_size: None,
        });
        let shuffled = shuffler.shuffle(data, 500).await.unwrap();

        let sizes = SplitSizes::Counts(vec![150, 200, 100]);
        let splitter = Splitter::new(
            TemporaryDirectory::OsDefault,
            SplitStrategy::Sequential {
                sizes: sizes.clone(),
            },
        );
        let batches: Vec<RecordBatch> = splitter
            .apply_sequential(shuffled, 500, &sizes)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();

        assert!(
            batches.len() > 1,
            "expected multiple batches from external multi-run shuffle, got {}",
            batches.len()
        );

        let schema = batches[0].schema();
        let combined = concat_batches(&schema, &batches).unwrap();
        assert_eq!(combined.num_rows(), 450);

        let split_ids = combined[SPLIT_ID_COLUMN]
            .as_primitive::<UInt64Type>()
            .values();
        let split_counts = [
            split_ids.iter().filter(|&&v| v == 0).count(),
            split_ids.iter().filter(|&&v| v == 1).count(),
            split_ids.iter().filter(|&&v| v == 2).count(),
        ];
        assert_eq!(split_counts, [150, 200, 100]);

        let mut expected_split_ids = Vec::with_capacity(450);
        expected_split_ids.extend(std::iter::repeat_n(0u64, 150));
        expected_split_ids.extend(std::iter::repeat_n(1u64, 200));
        expected_split_ids.extend(std::iter::repeat_n(2u64, 100));
        assert_eq!(split_ids.as_ref(), expected_split_ids.as_slice());

        let ids = combined[ID_COLUMN].as_primitive::<Int32Type>().values();
        let unique_ids: std::collections::HashSet<i32> = ids.iter().copied().collect();
        assert_eq!(unique_ids.len(), 450);
        assert!(unique_ids.iter().all(|&id| (0..500).contains(&id)));
    }

    #[tokio::test]
    async fn test_hash_split_with_rowid_and_duplicate_columns_end_to_end() {
        use crate::connect;
        use crate::dataloader::permutation::builder::PermutationBuilder;
        use crate::dataloader::permutation::reader::PermutationReader;
        use crate::query::ExecutableQuery;

        let tmp_dir = tempfile::tempdir().unwrap();
        let db = connect(tmp_dir.path().to_str().unwrap())
            .execute()
            .await
            .unwrap();
        let data = lance_datagen::gen_batch()
            .col("val", lance_datagen::array::step::<Int32Type>())
            .into_ldb_stream(RowCount::from(100), BatchCount::from(1));
        let base_table = db.create_table("base", data).execute().await.unwrap();

        for columns in [
            vec![ROW_ID.to_string()],
            vec![ROW_ID.to_string(), "val".to_string()],
            vec!["val".to_string(), "val".to_string()],
        ] {
            let perm = PermutationBuilder::new(base_table.clone())
                .with_split_strategy(
                    SplitStrategy::Hash {
                        columns: columns.clone(),
                        split_weights: vec![1, 1],
                        discard_weight: 0,
                    },
                    None,
                )
                .build()
                .await
                .unwrap();

            let batches = perm
                .query()
                .execute()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let schema = batches[0].schema();
            let combined = concat_batches(&schema, &batches).unwrap();
            assert_eq!(combined.num_rows(), 100);

            let split_ids = combined[SPLIT_ID_COLUMN]
                .as_primitive::<UInt64Type>()
                .values();
            let split0 = split_ids.iter().filter(|&&v| v == 0).count();
            let split1 = split_ids.iter().filter(|&&v| v == 1).count();
            assert!(
                split0 > 0 && split1 > 0,
                "expected both splits non-empty for columns {columns:?}, got ({split0}, {split1})"
            );

            // Verify the emitted row_ids are valid base table row IDs readable via PermutationReader.
            let reader0 = PermutationReader::try_from_tables(
                base_table.base_table().clone(),
                perm.base_table().clone(),
                0,
            )
            .await
            .unwrap();
            let batch0 = reader0
                .take_offsets(&[0], Select::columns(&["val"]))
                .await
                .unwrap();
            assert_eq!(batch0.num_rows(), 1);
        }
    }
}

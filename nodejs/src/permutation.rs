// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::sync::{Arc, Mutex};

use crate::{error::NapiErrorExt, table::Table};
use lancedb::dataloader::{
    permutation::builder::{PermutationBuilder as LancePermutationBuilder, ShuffleStrategy},
    permutation::split::{SplitSizes, SplitStrategy},
};
use napi_derive::napi;

#[napi(object)]
pub struct SplitRandomOptions {
    pub ratios: Option<Vec<f64>>,
    pub counts: Option<Vec<i64>>,
    pub fixed: Option<i64>,
    pub seed: Option<i64>,
    pub clump_size: Option<i64>,
    pub split_names: Option<Vec<String>>,
}

#[napi(object)]
pub struct SplitHashOptions {
    pub columns: Vec<String>,
    pub split_weights: Vec<i64>,
    pub discard_weight: Option<i64>,
    pub split_names: Option<Vec<String>>,
}

#[napi(object)]
pub struct SplitSequentialOptions {
    pub ratios: Option<Vec<f64>>,
    pub counts: Option<Vec<i64>>,
    pub fixed: Option<i64>,
    pub split_names: Option<Vec<String>>,
}

#[napi(object)]
pub struct SplitCalculatedOptions {
    pub calculation: String,
    pub split_names: Option<Vec<String>>,
}

#[napi(object)]
pub struct ShuffleOptions {
    pub seed: Option<i64>,
    pub clump_size: Option<i64>,
}

pub struct PermutationBuilderState {
    pub builder: Option<LancePermutationBuilder>,
}

#[napi]
pub struct PermutationBuilder {
    state: Arc<Mutex<PermutationBuilderState>>,
}

impl PermutationBuilder {
    pub fn new(builder: LancePermutationBuilder) -> Self {
        Self {
            state: Arc::new(Mutex::new(PermutationBuilderState {
                builder: Some(builder),
            })),
        }
    }
}

impl PermutationBuilder {
    fn modify(
        &self,
        func: impl FnOnce(LancePermutationBuilder) -> LancePermutationBuilder,
    ) -> napi::Result<Self> {
        let mut state = self.state.lock().unwrap();
        let builder = state
            .builder
            .take()
            .ok_or_else(|| napi::Error::from_reason("Builder already consumed"))?;
        state.builder = Some(func(builder));
        Ok(Self {
            state: self.state.clone(),
        })
    }
}

fn non_negative_u64(value: i64, name: &str) -> napi::Result<u64> {
    u64::try_from(value)
        .map_err(|_| napi::Error::from_reason(format!("{name} must be non-negative, got {value}")))
}

#[napi]
impl PermutationBuilder {
    #[napi]
    pub fn persist(
        &self,
        connection: &crate::connection::Connection,
        table_name: String,
    ) -> napi::Result<Self> {
        let database = connection.database()?;
        self.modify(|builder| builder.persist(database, table_name))
    }

    /// Configure random splits
    #[napi]
    pub fn split_random(&self, options: SplitRandomOptions) -> napi::Result<Self> {
        // Check that exactly one split type is provided
        let split_args_count = [
            options.ratios.is_some(),
            options.counts.is_some(),
            options.fixed.is_some(),
        ]
        .iter()
        .filter(|&&x| x)
        .count();

        if split_args_count != 1 {
            return Err(napi::Error::from_reason(
                "Exactly one of 'ratios', 'counts', or 'fixed' must be provided",
            ));
        }

        let sizes = if let Some(ratios) = options.ratios {
            SplitSizes::Percentages(ratios)
        } else if let Some(counts) = options.counts {
            let counts = counts
                .into_iter()
                .map(|c| non_negative_u64(c, "counts"))
                .collect::<napi::Result<Vec<_>>>()?;
            SplitSizes::Counts(counts)
        } else if let Some(fixed) = options.fixed {
            SplitSizes::Fixed(non_negative_u64(fixed, "fixed")?)
        } else {
            unreachable!("One of the split arguments must be provided");
        };

        let seed = options
            .seed
            .map(|s| non_negative_u64(s, "seed"))
            .transpose()?;
        let clump_size = options
            .clump_size
            .map(|c| non_negative_u64(c, "clumpSize"))
            .transpose()?;

        self.modify(|builder| {
            builder.with_split_strategy(
                SplitStrategy::Random {
                    seed,
                    sizes,
                    clump_size,
                },
                options.split_names.clone(),
            )
        })
    }

    /// Configure hash-based splits
    #[napi]
    pub fn split_hash(&self, options: SplitHashOptions) -> napi::Result<Self> {
        let split_weights = options
            .split_weights
            .into_iter()
            .map(|w| non_negative_u64(w, "splitWeights"))
            .collect::<napi::Result<Vec<_>>>()?;
        let discard_weight = options
            .discard_weight
            .map(|w| non_negative_u64(w, "discardWeight"))
            .transpose()?
            .unwrap_or(0);

        self.modify(move |builder| {
            builder.with_split_strategy(
                SplitStrategy::Hash {
                    columns: options.columns,
                    split_weights,
                    discard_weight,
                },
                options.split_names,
            )
        })
    }

    /// Configure sequential splits
    #[napi]
    pub fn split_sequential(&self, options: SplitSequentialOptions) -> napi::Result<Self> {
        // Check that exactly one split type is provided
        let split_args_count = [
            options.ratios.is_some(),
            options.counts.is_some(),
            options.fixed.is_some(),
        ]
        .iter()
        .filter(|&&x| x)
        .count();

        if split_args_count != 1 {
            return Err(napi::Error::from_reason(
                "Exactly one of 'ratios', 'counts', or 'fixed' must be provided",
            ));
        }

        let sizes = if let Some(ratios) = options.ratios {
            SplitSizes::Percentages(ratios)
        } else if let Some(counts) = options.counts {
            let counts = counts
                .into_iter()
                .map(|c| non_negative_u64(c, "counts"))
                .collect::<napi::Result<Vec<_>>>()?;
            SplitSizes::Counts(counts)
        } else if let Some(fixed) = options.fixed {
            SplitSizes::Fixed(non_negative_u64(fixed, "fixed")?)
        } else {
            unreachable!("One of the split arguments must be provided");
        };

        self.modify(move |builder| {
            builder.with_split_strategy(SplitStrategy::Sequential { sizes }, options.split_names)
        })
    }

    /// Configure calculated splits
    #[napi]
    pub fn split_calculated(&self, options: SplitCalculatedOptions) -> napi::Result<Self> {
        self.modify(move |builder| {
            builder.with_split_strategy(
                SplitStrategy::Calculated {
                    calculation: options.calculation,
                },
                options.split_names,
            )
        })
    }

    /// Configure shuffling
    #[napi]
    pub fn shuffle(&self, options: ShuffleOptions) -> napi::Result<Self> {
        let seed = options
            .seed
            .map(|s| non_negative_u64(s, "seed"))
            .transpose()?;
        let clump_size = options
            .clump_size
            .map(|c| non_negative_u64(c, "clumpSize"))
            .transpose()?;

        self.modify(|builder| {
            builder.with_shuffle_strategy(ShuffleStrategy::Random { seed, clump_size })
        })
    }

    /// Configure filtering
    #[napi]
    pub fn filter(&self, filter: String) -> napi::Result<Self> {
        self.modify(|builder| builder.with_filter(filter))
    }

    /// Control whether the filter may be evaluated with scalar indexes
    #[napi]
    pub fn use_scalar_index(&self, enabled: bool) -> napi::Result<Self> {
        self.modify(|builder| builder.with_use_scalar_index(enabled))
    }

    /// Evaluate the filter without the named scalar indexes
    #[napi]
    pub fn ignored_scalar_indices(&self, names: Vec<String>) -> napi::Result<Self> {
        self.modify(|builder| builder.with_ignored_scalar_indices(names))
    }

    /// Execute the permutation builder and create the table
    #[napi]
    pub async fn execute(&self) -> napi::Result<Table> {
        let builder = {
            let mut state = self.state.lock().unwrap();
            state
                .builder
                .take()
                .ok_or_else(|| napi::Error::from_reason("Builder already consumed"))?
        };

        let table = builder.build().await.default_error()?;
        Ok(Table::new(table))
    }
}

/// Create a permutation builder for the given table
#[napi]
pub fn permutation_builder(table: &crate::table::Table) -> napi::Result<PermutationBuilder> {
    use lancedb::dataloader::permutation::builder::PermutationBuilder as LancePermutationBuilder;

    let inner_table = table.inner_ref()?.clone();
    let inner_builder = LancePermutationBuilder::new(inner_table);

    Ok(PermutationBuilder::new(inner_builder))
}

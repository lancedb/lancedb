// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use crate::Error;
use crate::error::Result;
use crate::table::BaseTable;
use log::debug;
use std::time::{Duration, Instant};
use tokio::time::sleep;

const DEFAULT_SLEEP_MS: u64 = 1000;
pub(crate) const MAX_WAIT: Duration = Duration::from_secs(2 * 60 * 60);

/// Poll the table using list_indices() and index_stats() until all of the indices have 0 un-indexed rows.
/// Will return Error::Timeout if the columns are not fully indexed within the timeout.
pub async fn wait_for_index(
    table: &dyn BaseTable,
    index_names: &[&str],
    timeout: Duration,
) -> Result<()> {
    if timeout > MAX_WAIT {
        return Err(Error::InvalidInput {
            message: format!("timeout must be less than {:?}", MAX_WAIT),
        });
    }
    let start = Instant::now();
    let mut remaining = index_names.to_vec();

    // poll via list_indices() and index_stats() until all indices are created and fully indexed
    while start.elapsed() < timeout {
        let mut completed = vec![];
        let indices = table.list_indices().await?;

        for &idx in &remaining {
            if !indices.iter().any(|i| i.name == *idx) {
                debug!("still waiting for new index '{}'", idx);
                continue;
            }

            let stats = table.index_stats(idx.as_ref()).await?;
            match stats {
                None => {
                    debug!("still waiting for new index '{}'", idx);
                    continue;
                }
                Some(s) => {
                    if s.num_unindexed_rows == 0 {
                        // note: this may never stabilize under constant writes.
                        // we should later replace this with a status/job model
                        completed.push(idx);
                        debug!(
                            "fully indexed '{}'. indexed rows: {}",
                            idx, s.num_indexed_rows
                        );
                    } else {
                        debug!(
                            "still waiting for index '{}'. unindexed rows: {}",
                            idx, s.num_unindexed_rows
                        );
                    }
                }
            }
        }
        remaining.retain(|idx| !completed.contains(idx));
        if remaining.is_empty() {
            return Ok(());
        }
        sleep(Duration::from_millis(DEFAULT_SLEEP_MS)).await;
    }

    // debug log index diagnostics
    for &r in &remaining {
        let stats = table.index_stats(r.as_ref()).await?;
        match stats {
            Some(s) => debug!(
                "index '{}' not fully indexed after {:?}. stats: {:?}",
                r, timeout, s
            ),
            None => debug!("index '{}' not found after {:?}", r, timeout),
        }
    }

    Err(Error::Timeout {
        message: format!(
            "timed out waiting for indices: {:?} after {:?}",
            remaining, timeout
        ),
    })
}

/// Poll the table using `list_indices()` and `index_stats()` until any one of
/// `candidate_names` has 0 un-indexed rows.
///
/// Used for legacy Enterprise `create_index(..., wait_timeout)` calls when no
/// `job_id` or explicit index name is present, because servers may either
/// preserve or strip backticks in the generated default index name.
#[cfg(feature = "remote")]
pub(crate) async fn wait_for_any_index(
    table: &dyn BaseTable,
    candidate_names: &[&str],
    timeout: Duration,
) -> Result<()> {
    if timeout > MAX_WAIT {
        return Err(Error::InvalidInput {
            message: format!("timeout must be less than {:?}", MAX_WAIT),
        });
    }
    if candidate_names.is_empty() {
        return Ok(());
    }
    let start = Instant::now();

    while start.elapsed() < timeout {
        let indices = table.list_indices().await?;

        for &idx in candidate_names {
            if !indices.iter().any(|i| i.name == idx) {
                debug!("still waiting for new index '{}'", idx);
                continue;
            }

            let stats = table.index_stats(idx).await?;
            match stats {
                None => {
                    debug!("still waiting for new index '{}'", idx);
                }
                Some(s) if s.num_unindexed_rows == 0 => {
                    debug!(
                        "fully indexed '{}'. indexed rows: {}",
                        idx, s.num_indexed_rows
                    );
                    return Ok(());
                }
                Some(s) => {
                    debug!(
                        "still waiting for index '{}'. unindexed rows: {}",
                        idx, s.num_unindexed_rows
                    );
                }
            }
        }

        sleep(Duration::from_millis(DEFAULT_SLEEP_MS)).await;
    }

    for &r in candidate_names {
        let stats = table.index_stats(r).await?;
        match stats {
            Some(s) => debug!(
                "index '{}' not fully indexed after {:?}. stats: {:?}",
                r, timeout, s
            ),
            None => debug!("index '{}' not found after {:?}", r, timeout),
        }
    }

    Err(Error::Timeout {
        message: format!(
            "timed out waiting for any of indices: {:?} after {:?}",
            candidate_names, timeout
        ),
    })
}

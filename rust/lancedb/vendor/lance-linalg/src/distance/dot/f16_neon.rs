// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::arch::aarch64::*;

use half::f16;

use super::{DOT_F16_LANES, dot_f16_scalar};
use crate::distance::norm_l2::arm::{load_f16x4, load_f16x8};
use crate::distance::{BatchKernel, assert_batch_output_layout};

pub(super) const TILE_ROWS: usize = 4;

lance_core::target_kernel! {
    #[target_features("neon")]
    #[candidate(pub(super) DOT_F16_BATCH_NEON: BatchKernel<f16>)]
    fn dot_batch_f16_neon(query: &[f16], batch: &[f16], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(query.len(), batch.len(), dimension, output.len());
        let (groups, tail) = output.as_chunks_mut::<TILE_ROWS>();
        for (i, products) in groups.iter_mut().enumerate() {
            let rows = std::array::from_fn(|row| {
                let start = (i * TILE_ROWS + row) * dimension;
                &batch[start..start + dimension]
            });
            // SAFETY: Layout validation ensures each row and query has dimension elements.
            *products = unsafe { dot_tile(query, rows) };
        }
        let remaining = &batch[groups.len() * TILE_ROWS * dimension..];
        for (product, row) in tail.iter_mut().zip(remaining.chunks_exact(dimension)) {
            *product = dot_f16_scalar(query, row);
        }
    }
}

#[inline]
#[target_feature(enable = "neon")]
fn fold4(sum: f32, products: float32x4_t) -> f32 {
    sum + vgetq_lane_f32::<0>(products)
        + vgetq_lane_f32::<1>(products)
        + vgetq_lane_f32::<2>(products)
        + vgetq_lane_f32::<3>(products)
}

/// # Safety
/// The host supports NEON and each row has the same length as the query.
#[inline]
#[target_feature(enable = "neon")]
unsafe fn dot_tile(query: &[f16], rows: [&[f16]; TILE_ROWS]) -> [f32; TILE_ROWS] {
    let full = query.len() / DOT_F16_LANES * DOT_F16_LANES;
    let mut lane_sums = [0.0; TILE_ROWS];
    if full != 0 {
        lane_sums.fill(-0.0);
        let zero = vdupq_n_f32(0.0);
        // Cover eight of the pair kernel's 32 lanes at a time so all four
        // rows' partial sums fit in registers. Fold the lanes in index order.
        for offset in (0..DOT_F16_LANES).step_by(8) {
            let mut accumulators = [[zero; 2]; TILE_ROWS];
            for i in (0..full).step_by(DOT_F16_LANES).map(|i| i + offset) {
                // SAFETY: The strip is within the 32-element query block.
                let (x0, x1) = unsafe { load_f16x8(query.as_ptr().add(i)) };
                for (row, [lo, hi]) in rows.iter().zip(&mut accumulators) {
                    // SAFETY: The corresponding block exists in every row.
                    let (y0, y1) = unsafe { load_f16x8(row.as_ptr().add(i)) };
                    *lo = vaddq_f32(*lo, vmulq_f32(x0, y0));
                    *hi = vaddq_f32(*hi, vmulq_f32(x1, y1));
                }
            }
            for (sum, [lo, hi]) in lane_sums.iter_mut().zip(accumulators) {
                *sum = fold4(fold4(*sum, lo), hi);
            }
        }
    }

    let mut tail_sums = [0.0; TILE_ROWS];
    if full != query.len() {
        // Iterator::sum starts at -0.0. Keep the pair kernel's separate
        // tail sum and complete its ordered fold before adding the lanes.
        tail_sums.fill(-0.0);
        let aligned = query.len() / 4 * 4;
        for i in (full..aligned).step_by(4) {
            // SAFETY: This full group lies inside the query tail.
            let x = unsafe { load_f16x4(query.as_ptr().add(i)) };
            for (row, sum) in rows.iter().zip(&mut tail_sums) {
                // SAFETY: Each row has the same length as the query.
                let y = unsafe { load_f16x4(row.as_ptr().add(i)) };
                *sum = fold4(*sum, vmulq_f32(x, y));
            }
        }
        for i in aligned..query.len() {
            let x = query[i].to_f32();
            for (row, sum) in rows.iter().zip(&mut tail_sums) {
                *sum += x * row[i].to_f32();
            }
        }
    }
    std::array::from_fn(|i| tail_sums[i] + lane_sums[i])
}

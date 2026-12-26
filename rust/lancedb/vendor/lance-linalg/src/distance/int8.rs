// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Signed int8 batch distance kernels (`L2`, `Cosine`, `Dot`) with runtime-dispatched SIMD.
//!
//! Accumulates exact integer sums over `i8` vectors in `[-128, 127]`, avoiding
//! widening the entire vector matrix to `f32` before scoring:
//!
//! - `Dot`: computes exact `Σ(q_i · y_i)` in `i64` and returns `(1.0 - dot as f64) as f32`.
//! - `L2`: precomputes exact `Σ(q_i²)` once per batch, computes fused `(Σ(q_i · y_i), Σ(y_i²))`
//!   in a single pass per row, and combines `Σ(q_i²) + Σ(y_i²) - 2·Σ(q_i · y_i)` in exact
//!   integer arithmetic (zero cancellation error).
//! - `Cosine`: shares the same precomputed `Σ(q_i²)` and fused `(Σ(q_i · y_i), Σ(y_i²))` pass,
//!   returning `NaN` when either vector has zero norm to match the `f32` cosine convention.
//!
//! Each inner `i32` accumulation chunk is bounded to [`I8_I32_ACCUMULATOR_MAX_LEN`]
//! (`65_536`) elements and widened into `i64`, so signed `i32` lanes and horizontal
//! reductions cannot overflow for any vector dimension.

use super::{BatchKernel, assert_batch_output_layout};

/// Maximum elements accumulated into `i32` before widening to `i64`.
///
/// Since `|a[i] * b[i]| <= 128 * 128 = 16_384`, `65_536` terms sum to at most
/// `1_073_741_824` (`2^30 <= i32::MAX / 2`), leaving 2x headroom against signed
/// overflow while staying a multiple of the 64-byte SIMD unroll width.
const I8_I32_ACCUMULATOR_MAX_LEN: usize = 65_536;

/// Single-pass `i32`/`u32` accumulators for one chunk of `(Σ(a·b), Σ(b²))`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DotAndNorm {
    dot: i32,
    norm_b_sq: u32,
}

lance_core::dispatch! {
    static DOT_I8_BATCH: Dispatch<BatchKernel<i8>> = {
        #[cfg(target_arch = "aarch64")]
        {
            &[arm::DOT_I8_BATCH_DOTPROD, DOT_I8_BATCH_SCALAR]
        }
        #[cfg(not(target_arch = "aarch64"))]
        {
            &[DOT_I8_BATCH_SCALAR]
        }
    };
}

lance_core::dispatch! {
    static L2_I8_BATCH: Dispatch<BatchKernel<i8>> = {
        #[cfg(target_arch = "aarch64")]
        {
            &[arm::L2_I8_BATCH_DOTPROD, L2_I8_BATCH_SCALAR]
        }
        #[cfg(not(target_arch = "aarch64"))]
        {
            &[L2_I8_BATCH_SCALAR]
        }
    };
}

lance_core::dispatch! {
    static COSINE_I8_BATCH: Dispatch<BatchKernel<i8>> = {
        #[cfg(target_arch = "aarch64")]
        {
            &[arm::COSINE_I8_BATCH_DOTPROD, COSINE_I8_BATCH_SCALAR]
        }
        #[cfg(not(target_arch = "aarch64"))]
        {
            &[COSINE_I8_BATCH_SCALAR]
        }
    };
}

#[inline]
fn dot_from_sum(dot_xy: i64) -> f32 {
    (1.0 - dot_xy as f64) as f32
}

#[inline]
fn l2_from_terms(q_norm_sq: i64, dot_xy: i64, y_norm_sq: i64) -> f32 {
    // `Σ(q_i - y_i)² = Σq_i² + Σy_i² - 2·Σ(q_i·y_i)`.
    // For Arrow `FixedSizeListArray` dimensions (`dim <= i32::MAX`), every term
    // and the final squared distance are strictly below `2^47 << i64::MAX`.
    (q_norm_sq + y_norm_sq - 2 * dot_xy) as f32
}

#[inline]
fn cosine_from_terms(q_norm_sq: f64, dot_xy: i64, y_norm_sq: i64) -> f32 {
    let denom = (q_norm_sq * y_norm_sq as f64).sqrt();
    (1.0 - dot_xy as f64 / denom) as f32
}

/// Portable scalar `i8` dot chunk (wrapping mod 2^32), also used for SIMD tails.
#[inline]
fn dot_i8_chunk_scalar(a: &[i8], b: &[i8]) -> i32 {
    a.iter()
        .zip(b)
        .fold(0i32, |sum, (&x, &y)| sum.wrapping_add(x as i32 * y as i32))
}

/// Portable scalar fused `(Σ(a·b), Σ(b²))` chunk (wrapping mod 2^32), also used for SIMD tails.
#[inline]
fn dot_and_norm_i8_chunk_scalar(a: &[i8], b: &[i8]) -> DotAndNorm {
    let mut dot = 0i32;
    let mut norm_b_sq = 0u32;
    for (&x, &y) in a.iter().zip(b) {
        let (xi, yi) = (x as i32, y as i32);
        dot = dot.wrapping_add(xi * yi);
        norm_b_sq = norm_b_sq.wrapping_add((yi * yi) as u32);
    }
    DotAndNorm { dot, norm_b_sq }
}

/// Expands the chunked/unchunked batch loop directly inside each `#[target_feature]`
/// kernel so the chunk function inlines without crossing a target-feature boundary.
macro_rules! dot_batch_body {
    ($query:expr, $batch:expr, $dim:expr, $out:expr, $dot_chunk:path) => {{
        if $out.is_empty() {
            return;
        }
        if $dim <= I8_I32_ACCUMULATOR_MAX_LEN {
            for (score, row) in $out.iter_mut().zip($batch.chunks_exact($dim)) {
                *score = dot_from_sum($dot_chunk($query, row) as i64);
            }
        } else {
            for (score, row) in $out.iter_mut().zip($batch.chunks_exact($dim)) {
                let mut dot = 0i64;
                for (q_chunk, y_chunk) in $query
                    .chunks(I8_I32_ACCUMULATOR_MAX_LEN)
                    .zip(row.chunks(I8_I32_ACCUMULATOR_MAX_LEN))
                {
                    dot += $dot_chunk(q_chunk, y_chunk) as i64;
                }
                *score = dot_from_sum(dot);
            }
        }
    }};
}

macro_rules! l2_batch_body {
    ($query:expr, $batch:expr, $dim:expr, $out:expr, $dot_chunk:path, $dot_and_norm_chunk:path) => {{
        if $out.is_empty() {
            return;
        }
        if $dim <= I8_I32_ACCUMULATOR_MAX_LEN {
            let q_norm_sq = $dot_chunk($query, $query) as u32 as i64;
            for (score, row) in $out.iter_mut().zip($batch.chunks_exact($dim)) {
                let acc = $dot_and_norm_chunk($query, row);
                *score = l2_from_terms(q_norm_sq, acc.dot as i64, acc.norm_b_sq as i64);
            }
        } else {
            let mut q_norm_sq = 0i64;
            for q_chunk in $query.chunks(I8_I32_ACCUMULATOR_MAX_LEN) {
                q_norm_sq += $dot_chunk(q_chunk, q_chunk) as u32 as i64;
            }
            for (score, row) in $out.iter_mut().zip($batch.chunks_exact($dim)) {
                let mut dot = 0i64;
                let mut y_norm_sq = 0i64;
                for (q_chunk, y_chunk) in $query
                    .chunks(I8_I32_ACCUMULATOR_MAX_LEN)
                    .zip(row.chunks(I8_I32_ACCUMULATOR_MAX_LEN))
                {
                    let acc = $dot_and_norm_chunk(q_chunk, y_chunk);
                    dot += acc.dot as i64;
                    y_norm_sq += acc.norm_b_sq as i64;
                }
                *score = l2_from_terms(q_norm_sq, dot, y_norm_sq);
            }
        }
    }};
}

macro_rules! cosine_batch_body {
    ($query:expr, $batch:expr, $dim:expr, $out:expr, $dot_chunk:path, $dot_and_norm_chunk:path) => {{
        if $out.is_empty() {
            return;
        }
        if $dim <= I8_I32_ACCUMULATOR_MAX_LEN {
            let q_norm_sq = $dot_chunk($query, $query) as u32 as i64;
            if q_norm_sq == 0 {
                $out.fill(f32::NAN);
                return;
            }
            let q_norm_sq = q_norm_sq as f64;
            for (score, row) in $out.iter_mut().zip($batch.chunks_exact($dim)) {
                let acc = $dot_and_norm_chunk($query, row);
                *score = cosine_from_terms(q_norm_sq, acc.dot as i64, acc.norm_b_sq as i64);
            }
        } else {
            let mut q_norm_sq = 0i64;
            for q_chunk in $query.chunks(I8_I32_ACCUMULATOR_MAX_LEN) {
                q_norm_sq += $dot_chunk(q_chunk, q_chunk) as u32 as i64;
            }
            if q_norm_sq == 0 {
                $out.fill(f32::NAN);
                return;
            }
            let q_norm_sq = q_norm_sq as f64;
            for (score, row) in $out.iter_mut().zip($batch.chunks_exact($dim)) {
                let mut dot = 0i64;
                let mut y_norm_sq = 0i64;
                for (q_chunk, y_chunk) in $query
                    .chunks(I8_I32_ACCUMULATOR_MAX_LEN)
                    .zip(row.chunks(I8_I32_ACCUMULATOR_MAX_LEN))
                {
                    let acc = $dot_and_norm_chunk(q_chunk, y_chunk);
                    dot += acc.dot as i64;
                    y_norm_sq += acc.norm_b_sq as i64;
                }
                *score = cosine_from_terms(q_norm_sq, dot, y_norm_sq);
            }
        }
    }};
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(DOT_I8_BATCH_SCALAR: BatchKernel<i8>)]
    fn dot_i8_batch_scalar(query: &[i8], batch: &[i8], dim: usize, out: &mut [f32]) {
        dot_batch_body!(query, batch, dim, out, dot_i8_chunk_scalar);
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(L2_I8_BATCH_SCALAR: BatchKernel<i8>)]
    fn l2_i8_batch_scalar(query: &[i8], batch: &[i8], dim: usize, out: &mut [f32]) {
        l2_batch_body!(query, batch, dim, out, dot_i8_chunk_scalar, dot_and_norm_i8_chunk_scalar);
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_I8_BATCH_SCALAR: BatchKernel<i8>)]
    fn cosine_i8_batch_scalar(query: &[i8], batch: &[i8], dim: usize, out: &mut [f32]) {
        cosine_batch_body!(query, batch, dim, out, dot_i8_chunk_scalar, dot_and_norm_i8_chunk_scalar);
    }
}

#[cfg(target_arch = "aarch64")]
mod arm {
    use std::arch::aarch64::*;

    use super::{
        BatchKernel, DotAndNorm, I8_I32_ACCUMULATOR_MAX_LEN, cosine_from_terms,
        dot_and_norm_i8_chunk_scalar, dot_from_sum, dot_i8_chunk_scalar, l2_from_terms,
    };

    /// NEON SDOT path: 64 elements/iter with four accumulators, then 16 elements/iter.
    #[target_feature(enable = "dotprod")]
    #[inline]
    pub(super) fn dot_i8_chunk_dotprod(a: &[i8], b: &[i8]) -> i32 {
        let len = a.len().min(b.len());
        let (left, left_rest) = a[..len].as_chunks::<64>();
        let (right, right_rest) = b[..len].as_chunks::<64>();

        let mut sum = vdupq_n_s32(0);
        // Rows shorter than 64 elements skip folding the unused accumulators.
        if !left.is_empty() {
            let mut sums = [vdupq_n_s32(0); 4];
            for (left, right) in left.iter().zip(right) {
                // SAFETY: Each chunk contains 64 bytes and NEON loads can be unaligned.
                let (x, y) = unsafe { (vld1q_s8_x4(left.as_ptr()), vld1q_s8_x4(right.as_ptr())) };
                sums[0] = vdotq_s32(sums[0], x.0, y.0);
                sums[1] = vdotq_s32(sums[1], x.1, y.1);
                sums[2] = vdotq_s32(sums[2], x.2, y.2);
                sums[3] = vdotq_s32(sums[3], x.3, y.3);
            }
            sum = vaddq_s32(vaddq_s32(sums[0], sums[1]), vaddq_s32(sums[2], sums[3]));
        }

        let (left, left_tail) = left_rest.as_chunks::<16>();
        let (right, right_tail) = right_rest.as_chunks::<16>();
        for (left, right) in left.iter().zip(right) {
            // SAFETY: Each chunk contains 16 bytes and NEON loads can be unaligned.
            let (x, y) = unsafe { (vld1q_s8(left.as_ptr()), vld1q_s8(right.as_ptr())) };
            sum = vdotq_s32(sum, x, y);
        }

        vaddvq_s32(sum).wrapping_add(dot_i8_chunk_scalar(left_tail, right_tail))
    }

    /// NEON SDOT fused `(Σ(a·b), Σ(b²))` path: 64 elements/iter with four
    /// accumulators per term, then 16 elements/iter.
    #[target_feature(enable = "dotprod")]
    #[inline]
    pub(super) fn dot_and_norm_i8_chunk_dotprod(a: &[i8], b: &[i8]) -> DotAndNorm {
        let len = a.len().min(b.len());
        let (left, left_rest) = a[..len].as_chunks::<64>();
        let (right, right_rest) = b[..len].as_chunks::<64>();

        let mut acc_dot = vdupq_n_s32(0);
        let mut acc_nb = vdupq_n_s32(0);

        // Rows shorter than 64 elements skip folding the unused accumulators.
        if !left.is_empty() {
            let mut dot = [vdupq_n_s32(0); 4];
            let mut nb = [vdupq_n_s32(0); 4];
            for (left, right) in left.iter().zip(right) {
                // SAFETY: Each chunk contains 64 bytes and NEON loads can be unaligned.
                let (x, y) = unsafe { (vld1q_s8_x4(left.as_ptr()), vld1q_s8_x4(right.as_ptr())) };
                dot[0] = vdotq_s32(dot[0], x.0, y.0);
                nb[0] = vdotq_s32(nb[0], y.0, y.0);

                dot[1] = vdotq_s32(dot[1], x.1, y.1);
                nb[1] = vdotq_s32(nb[1], y.1, y.1);

                dot[2] = vdotq_s32(dot[2], x.2, y.2);
                nb[2] = vdotq_s32(nb[2], y.2, y.2);

                dot[3] = vdotq_s32(dot[3], x.3, y.3);
                nb[3] = vdotq_s32(nb[3], y.3, y.3);
            }
            acc_dot = vaddq_s32(vaddq_s32(dot[0], dot[1]), vaddq_s32(dot[2], dot[3]));
            acc_nb = vaddq_s32(vaddq_s32(nb[0], nb[1]), vaddq_s32(nb[2], nb[3]));
        }

        let (left, left_tail) = left_rest.as_chunks::<16>();
        let (right, right_tail) = right_rest.as_chunks::<16>();
        for (left, right) in left.iter().zip(right) {
            // SAFETY: Each chunk contains 16 bytes and NEON loads can be unaligned.
            let (x, y) = unsafe { (vld1q_s8(left.as_ptr()), vld1q_s8(right.as_ptr())) };
            acc_dot = vdotq_s32(acc_dot, x, y);
            acc_nb = vdotq_s32(acc_nb, y, y);
        }

        let tail = dot_and_norm_i8_chunk_scalar(left_tail, right_tail);
        DotAndNorm {
            dot: vaddvq_s32(acc_dot).wrapping_add(tail.dot),
            norm_b_sq: (vaddvq_s32(acc_nb) as u32).wrapping_add(tail.norm_b_sq),
        }
    }

    lance_core::target_kernel! {
        #[target_features("dotprod")]
        #[candidate(pub(super) DOT_I8_BATCH_DOTPROD: BatchKernel<i8>)]
        pub(super) fn dot_i8_batch_dotprod(query: &[i8], batch: &[i8], dim: usize, out: &mut [f32]) {
            dot_batch_body!(query, batch, dim, out, dot_i8_chunk_dotprod);
        }
    }

    lance_core::target_kernel! {
        #[target_features("dotprod")]
        #[candidate(pub(super) L2_I8_BATCH_DOTPROD: BatchKernel<i8>)]
        pub(super) fn l2_i8_batch_dotprod(query: &[i8], batch: &[i8], dim: usize, out: &mut [f32]) {
            l2_batch_body!(
                query,
                batch,
                dim,
                out,
                dot_i8_chunk_dotprod,
                dot_and_norm_i8_chunk_dotprod
            );
        }
    }

    lance_core::target_kernel! {
        #[target_features("dotprod")]
        #[candidate(pub(super) COSINE_I8_BATCH_DOTPROD: BatchKernel<i8>)]
        pub(super) fn cosine_i8_batch_dotprod(query: &[i8], batch: &[i8], dim: usize, out: &mut [f32]) {
            cosine_batch_body!(
                query,
                batch,
                dim,
                out,
                dot_i8_chunk_dotprod,
                dot_and_norm_i8_chunk_dotprod
            );
        }
    }
}

/// Writes signed `i8` dot distances (`1.0 - dot`) from `query` to each `dim`-sized
/// row of `batch` into `out`.
pub(super) fn dot_distance_batch_into(query: &[i8], batch: &[i8], dim: usize, out: &mut [f32]) {
    assert_batch_output_layout(query.len(), batch.len(), dim, out.len());
    DOT_I8_BATCH.get().call(query, batch, dim, out);
}

/// Writes signed `i8` squared L2 distances from `query` to each `dim`-sized
/// row of `batch` into `out`.
pub(super) fn l2_distance_batch_into(query: &[i8], batch: &[i8], dim: usize, out: &mut [f32]) {
    assert_batch_output_layout(query.len(), batch.len(), dim, out.len());
    L2_I8_BATCH.get().call(query, batch, dim, out);
}

/// Writes signed `i8` cosine distances from `query` to each `dim`-sized
/// row of `batch` into `out`.
pub(super) fn cosine_distance_batch_into(query: &[i8], batch: &[i8], dim: usize, out: &mut [f32]) {
    assert_batch_output_layout(query.len(), batch.len(), dim, out.len());
    COSINE_I8_BATCH.get().call(query, batch, dim, out);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::distance::{
        cosine_distance_batch_into as f32_cosine_batch, dot_distance_batch_into as f32_dot_batch,
        l2_distance_batch_into as f32_l2_batch,
    };

    fn random_i8(len: usize, seed: u32) -> Vec<i8> {
        let mut state = 0xC0FFEE_u32.wrapping_add(seed.wrapping_mul(7919));
        (0..len)
            .map(|_| {
                state = state.wrapping_mul(1103515245).wrapping_add(12345);
                (state >> 16) as i8
            })
            .collect()
    }

    fn ref_dot_distance(q: &[i8], y: &[i8]) -> f32 {
        let dot: i128 = q.iter().zip(y).map(|(&a, &b)| a as i128 * b as i128).sum();
        (1.0 - dot as f64) as f32
    }

    fn ref_l2_distance(q: &[i8], y: &[i8]) -> f32 {
        let l2: i128 = q
            .iter()
            .zip(y)
            .map(|(&a, &b)| {
                let d = a as i128 - b as i128;
                d * d
            })
            .sum();
        l2 as f32
    }

    fn ref_cosine_distance(q: &[i8], y: &[i8]) -> f32 {
        let mut dot = 0i128;
        let mut q2 = 0i128;
        let mut y2 = 0i128;
        for (&a, &b) in q.iter().zip(y) {
            let (a, b) = (a as i128, b as i128);
            dot += a * b;
            q2 += a * a;
            y2 += b * b;
        }
        (1.0 - dot as f64 / ((q2 as f64) * (y2 as f64)).sqrt()) as f32
    }

    fn assert_score_close(got: f32, want: f32, eps: f32, label: &str) {
        if want.is_nan() {
            assert!(got.is_nan(), "{label}: expected NaN, got {got}");
        } else {
            let tol = eps.max(want.abs() * eps);
            assert!(
                (got - want).abs() <= tol,
                "{label}: got={got}, want={want}, diff={}, tol={tol}",
                (got - want).abs()
            );
        }
    }

    #[test]
    fn rejects_invalid_batch_layout() {
        let q = [1i8, 2];
        let b = [1i8, 2, 3, 4];
        for f in [
            dot_distance_batch_into,
            l2_distance_batch_into,
            cosine_distance_batch_into,
        ] {
            assert!(
                std::panic::catch_unwind(|| {
                    let mut out = [0.0; 2];
                    f(&q, &b, 0, &mut out);
                })
                .is_err()
            );
            assert!(
                std::panic::catch_unwind(|| {
                    let mut out = [0.0; 2];
                    f(&[1i8], &b, 2, &mut out);
                })
                .is_err()
            );
            assert!(
                std::panic::catch_unwind(|| {
                    let mut out = [0.0; 2];
                    f(&q, &[1i8, 2, 3], 2, &mut out);
                })
                .is_err()
            );
            assert!(
                std::panic::catch_unwind(|| {
                    let mut out = [0.0; 1];
                    f(&q, &b, 2, &mut out);
                })
                .is_err()
            );
        }
    }

    #[test]
    fn empty_batch_is_noop() {
        let q = [1i8, -2, 3];
        let mut out = [];
        for dispatch in [&DOT_I8_BATCH, &L2_I8_BATCH, &COSINE_I8_BATCH] {
            for candidate in dispatch.candidates() {
                let Some(kernel) = candidate.kernel() else {
                    continue;
                };
                kernel.call(&q, &[], 3, &mut out);
            }
        }
        dot_distance_batch_into(&q, &[], 3, &mut out);
        l2_distance_batch_into(&q, &[], 3, &mut out);
        cosine_distance_batch_into(&q, &[], 3, &mut out);
    }

    #[test]
    fn batch_kernels_match_reference_and_f32_across_dims_and_patterns() {
        const DIMS: &[usize] = &[
            1, 3, 7, 15, 16, 31, 32, 50, 63, 64, 65, 127, 128, 130, 255, 256, 384, 1024, 1536,
        ];
        for &dim in DIMS {
            let alt = |first: i8, second: i8| {
                (0..dim)
                    .map(|i| if i % 2 == 0 { first } else { second })
                    .collect::<Vec<_>>()
            };
            let q_rand = random_i8(dim, dim as u32);
            let q_neg: Vec<i8> = q_rand.iter().map(|&v| v.saturating_neg()).collect();
            let rows: Vec<Vec<i8>> = vec![
                random_i8(dim, dim as u32 + 100),
                random_i8(dim, dim as u32 + 200),
                q_rand.clone(),
                q_neg,
                vec![0; dim],
                vec![i8::MIN; dim],
                vec![i8::MAX; dim],
                alt(i8::MIN, i8::MAX),
                alt(i8::MAX, i8::MIN),
                vec![1; dim],
                vec![-1; dim],
            ];
            let queries: Vec<(&str, Vec<i8>)> = vec![
                ("rand", q_rand),
                ("min", vec![i8::MIN; dim]),
                ("max", vec![i8::MAX; dim]),
                ("zero", vec![0; dim]),
                ("alt", alt(i8::MIN, i8::MAX)),
            ];
            let flat: Vec<i8> = rows.iter().flatten().copied().collect();
            let flat_f32: Vec<f32> = flat.iter().map(|&v| v as f32).collect();

            for (q_label, q) in &queries {
                let q_f32: Vec<f32> = q.iter().map(|&v| v as f32).collect();

                let mut f32_dot = vec![0.0; rows.len()];
                let mut f32_l2 = vec![0.0; rows.len()];
                let mut f32_cos = vec![0.0; rows.len()];
                f32_dot_batch(&q_f32, &flat_f32, dim, &mut f32_dot);
                f32_l2_batch(&q_f32, &flat_f32, dim, &mut f32_l2);
                f32_cosine_batch(&q_f32, &flat_f32, dim, &mut f32_cos);

                let ref_dot: Vec<f32> = rows.iter().map(|r| ref_dot_distance(q, r)).collect();
                let ref_l2: Vec<f32> = rows.iter().map(|r| ref_l2_distance(q, r)).collect();
                let ref_cos: Vec<f32> = rows.iter().map(|r| ref_cosine_distance(q, r)).collect();

                let mut got = vec![f32::NEG_INFINITY; rows.len()];

                for candidate in DOT_I8_BATCH.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    got.fill(f32::NEG_INFINITY);
                    kernel.call(q, &flat, dim, &mut got);
                    for i in 0..rows.len() {
                        assert_eq!(
                            got[i].to_bits(),
                            ref_dot[i].to_bits(),
                            "{} dim={dim} q={q_label} row={i}",
                            candidate.name()
                        );
                        assert_score_close(got[i], f32_dot[i], 1e-5, "dot vs f32");
                    }
                }

                for candidate in L2_I8_BATCH.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    got.fill(f32::NEG_INFINITY);
                    kernel.call(q, &flat, dim, &mut got);
                    for i in 0..rows.len() {
                        assert_eq!(
                            got[i].to_bits(),
                            ref_l2[i].to_bits(),
                            "{} dim={dim} q={q_label} row={i}",
                            candidate.name()
                        );
                        assert_score_close(got[i], f32_l2[i], 1e-5, "l2 vs f32");
                    }
                }

                for candidate in COSINE_I8_BATCH.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    got.fill(f32::NEG_INFINITY);
                    kernel.call(q, &flat, dim, &mut got);
                    for i in 0..rows.len() {
                        assert_score_close(
                            got[i],
                            ref_cos[i],
                            1e-6,
                            &format!("{} dim={dim} q={q_label} row={i}", candidate.name()),
                        );
                        assert_score_close(
                            got[i],
                            f32_cos[i],
                            1e-5,
                            &format!("cos vs f32 dim={dim} q={q_label} row={i}"),
                        );
                    }
                }
            }
        }
    }

    /// Dimensions above `I8_I32_ACCUMULATOR_MAX_LEN` (and especially 140_000,
    /// where `140_000 * (-128)^2 = 2_293_760_000 > i32::MAX`) must match exact
    /// i128 references without signed `i32` overflow.
    #[test]
    fn chunk_flushing_prevents_i32_overflow() {
        for &dim in &[
            I8_I32_ACCUMULATOR_MAX_LEN - 1,
            I8_I32_ACCUMULATOR_MAX_LEN,
            I8_I32_ACCUMULATOR_MAX_LEN + 1,
            131_072,
            140_000,
        ] {
            let q = vec![i8::MIN; dim];
            let r_same = vec![i8::MIN; dim];
            // Change the sign on the tail chunk so dropping or incorrectly accumulating
            // the final chunk alters the cosine angle as well as Dot and L2.
            let mut r_mixed_tail = vec![i8::MAX; dim];
            let tail_start = (dim / 2).min(I8_I32_ACCUMULATOR_MAX_LEN);
            for (idx, val) in r_mixed_tail[tail_start..].iter_mut().enumerate() {
                *val = if idx % 3 == 0 { -64 } else { 127 };
            }
            let r_zero = vec![0i8; dim];
            let mut batch = Vec::with_capacity(dim * 3);
            batch.extend_from_slice(&r_same);
            batch.extend_from_slice(&r_mixed_tail);
            batch.extend_from_slice(&r_zero);

            let want_dot = [
                ref_dot_distance(&q, &r_same),
                ref_dot_distance(&q, &r_mixed_tail),
                ref_dot_distance(&q, &r_zero),
            ];
            let want_l2 = [
                ref_l2_distance(&q, &r_same),
                ref_l2_distance(&q, &r_mixed_tail),
                ref_l2_distance(&q, &r_zero),
            ];
            let want_cos = [
                ref_cosine_distance(&q, &r_same),
                ref_cosine_distance(&q, &r_mixed_tail),
                ref_cosine_distance(&q, &r_zero),
            ];

            let mut out = [f32::NEG_INFINITY; 3];
            for candidate in DOT_I8_BATCH.candidates() {
                let Some(kernel) = candidate.kernel() else {
                    continue;
                };
                out.fill(f32::NEG_INFINITY);
                kernel.call(&q, &batch, dim, &mut out);
                for i in 0..3 {
                    assert_eq!(
                        out[i].to_bits(),
                        want_dot[i].to_bits(),
                        "{} dim={dim} row={i}",
                        candidate.name()
                    );
                }
            }
            for candidate in L2_I8_BATCH.candidates() {
                let Some(kernel) = candidate.kernel() else {
                    continue;
                };
                out.fill(f32::NEG_INFINITY);
                kernel.call(&q, &batch, dim, &mut out);
                for i in 0..3 {
                    assert_eq!(
                        out[i].to_bits(),
                        want_l2[i].to_bits(),
                        "{} dim={dim} row={i}",
                        candidate.name()
                    );
                }
            }
            for candidate in COSINE_I8_BATCH.candidates() {
                let Some(kernel) = candidate.kernel() else {
                    continue;
                };
                out.fill(f32::NEG_INFINITY);
                kernel.call(&q, &batch, dim, &mut out);
                for i in 0..3 {
                    assert_score_close(
                        out[i],
                        want_cos[i],
                        1e-6,
                        &format!("{} dim={dim} row={i}", candidate.name()),
                    );
                }
            }
        }
    }

    /// Guards against tests silently skipping the NEON dotprod kernels and
    /// checks every length 0..=1100 (including unaligned slices and unequal lengths).
    #[cfg(target_arch = "aarch64")]
    #[test]
    fn aarch64_dotprod_selection_and_chunk_parity() {
        if !std::arch::is_aarch64_feature_detected!("dotprod") {
            return;
        }
        assert_eq!(
            DOT_I8_BATCH.selected().name(),
            arm::DOT_I8_BATCH_DOTPROD.name()
        );
        assert_eq!(
            L2_I8_BATCH.selected().name(),
            arm::L2_I8_BATCH_DOTPROD.name()
        );
        assert_eq!(
            COSINE_I8_BATCH.selected().name(),
            arm::COSINE_I8_BATCH_DOTPROD.name()
        );

        let min_buf = vec![i8::MIN; 1104];
        let max_buf = vec![i8::MAX; 1104];
        for len in 0..=1100 {
            let a_raw = random_i8(len + 3, 2 * len as u32);
            let b_raw = random_i8(len + 5, 2 * len as u32 + 1);
            // Deliberately unaligned slice starts to exercise unaligned NEON loads.
            let a = &a_raw[1..1 + len];
            let b = &b_raw[3..3 + len];
            // SAFETY: dotprod feature was checked above.
            unsafe {
                assert_eq!(
                    arm::dot_i8_chunk_dotprod(a, b),
                    dot_i8_chunk_scalar(a, b),
                    "dot random len={len}"
                );
                assert_eq!(
                    arm::dot_and_norm_i8_chunk_dotprod(a, b),
                    dot_and_norm_i8_chunk_scalar(a, b),
                    "dot_and_norm random len={len}"
                );
                assert_eq!(
                    arm::dot_and_norm_i8_chunk_dotprod(&min_buf[1..1 + len], &max_buf[3..3 + len]),
                    dot_and_norm_i8_chunk_scalar(&min_buf[1..1 + len], &max_buf[3..3 + len]),
                    "dot_and_norm min-max len={len}"
                );
            }
        }

        // Unequal lengths crossing both 64-byte and 16-byte SIMD strides use the common prefix.
        for (a_len, b_len) in [(129usize, 65usize), (65, 129)] {
            let a = random_i8(a_len, 7);
            let b = random_i8(b_len, 11);
            let n = a_len.min(b_len);
            // SAFETY: dotprod feature was checked above.
            unsafe {
                assert_eq!(
                    arm::dot_i8_chunk_dotprod(&a, &b),
                    dot_i8_chunk_scalar(&a[..n], &b[..n])
                );
                assert_eq!(
                    arm::dot_and_norm_i8_chunk_dotprod(&a, &b),
                    dot_and_norm_i8_chunk_scalar(&a[..n], &b[..n])
                );
            }
        }
    }
}

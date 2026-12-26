// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Exact multivector cosine distance kernels with document-token norm reuse
//! and register-tiled SIMD accumulation.
//!
//! Each enabled SIMD tier preserves bit-for-bit (`0-ULP`) parity with its
//! paired single-pair [`super::cosine`] kernel on finite positive-norm inputs
//! and falls back to that exact paired kernel on any zero or non-finite input,
//! preserving NaN payloads, `f32::total_cmp` min selection, left-to-right
//! `Iterator::sum::<f32>()` order (including `-0.0`), ties, and null/empty
//! row handling.

use arrow_array::{Array, ListArray};
use half::{bf16, f16};

use super::{
    Cosine, Dot,
    cosine::{COSINE_BF16, COSINE_F16, cosine_f32_norm_in_range, cosine_scalar_fast},
    dot::dot,
};

/// Number of document sub-vectors processed per stack-resident norm tile.
///
/// `128 * 4 B = 512 B` on the stack keeps per-row scratch strictly `O(1)`
/// even for rows with `100,000+` sub-vectors.
const DOC_TILE: usize = 128;

/// Stack threshold for per-query running minima on multi-tile rows.
const STACK_MIN_KEYS: usize = 64;

/// Maximum vector dimension for widening `f16`/`bf16` scalar-32-lane tiles to `f32`.
///
/// Above this dimension, even a single widened query + document token pair
/// exceeds `32 KiB`, so wide half vectors use a zero-widening norm-reuse path
/// (`512 B` stack scratch, `0 B` widened heap scratch).
const MAX_HALF_WIDEN_DIM: usize = 4096;

/// Maximum widened `f32` elements per side (`8192 * 4 B = 32 KiB`), capping
/// total widened half scratch (`q_buf + v_buf`) at `<= 64 KiB`.
const HALF_TILE_FLOATS: usize = 8_192;

type MultivecRowKernel<T> = unsafe fn(&[T], &[f32], &[T], usize, &mut Vec<i32>) -> f32;

/// Internal multivector cosine row-scoring dispatch, implemented for the float
/// types supported by [`Cosine`] (`f16`, `bf16`, `f32`, `f64`).
///
/// Arrow dispatch in [`super::arrow`] stays restricted to `Float16`, `Float32`,
/// and `Float64`; `bf16` is implemented here so the internal kernel can be
/// exercised directly in tests without extending Arrow dispatch.
pub(super) trait MultivecCosine: Cosine + Copy {
    fn multivec_cosine_rows(
        query: &[Self],
        query_norms: &[f32],
        values: &[Self],
        dim: usize,
        rows: &ListArray,
    ) -> Vec<f32>;
}

/// Bijection from `(f32, f32::total_cmp)` to `(i32, i32::cmp)`.
///
/// Mirrors `f32::total_cmp` in `core::num`: flips the lower 31 bits when the
/// sign bit is set so signed integer minimum is bit-exact with `f32::total_cmp`
/// across all `2^32` `f32` bit patterns (including `-NaN`, `+NaN`, `-0.0`,
/// `+0.0`, and `±Inf`).
#[inline]
fn f32_to_total_key(x: f32) -> i32 {
    let b = x.to_bits() as i32;
    b ^ (((b >> 31) as u32) >> 1) as i32
}

/// Inverse of [`f32_to_total_key`].
#[inline]
fn total_key_to_f32(key: i32) -> f32 {
    let mask = ((key >> 31) as u32) >> 1;
    f32::from_bits((key ^ mask as i32) as u32)
}

#[inline]
fn is_finite_positive(norm: f32) -> bool {
    norm > 0.0 && norm.is_finite()
}

/// Validates slice shapes at safe `target_kernel!` entry points before any raw
/// pointer arithmetic or unsafe SIMD loads.
#[inline]
fn validate_multivec_row_shape<T>(
    query: &[T],
    query_norms: &[f32],
    row_vals: &[T],
    dim: usize,
) -> (usize, usize) {
    assert!(dim > 0, "multivector dimension must be positive");
    let nq = query_norms.len();
    assert_eq!(
        query.len(),
        nq.checked_mul(dim).expect("query length overflow"),
        "query length must equal query_norms.len() * dim"
    );
    assert_eq!(
        row_vals.len() % dim,
        0,
        "row_vals length must be a multiple of dim"
    );
    (nq, row_vals.len() / dim)
}

#[inline]
fn validate_half32_norm_shape(v_f32: &[f32], dim: usize, out: &[f32]) {
    assert!(dim > 0, "multivector dimension must be positive");
    assert_eq!(
        v_f32.len(),
        out.len().checked_mul(dim).expect("v_f32 length overflow"),
        "v_f32 length must equal out.len() * dim"
    );
}

#[inline]
fn validate_half32_tile_shape(
    q_f32: &[f32],
    q_norms: &[f32],
    v_f32: &[f32],
    v_norms: &[f32],
    dim: usize,
    min_keys: &[i32],
) -> (usize, usize) {
    assert!(dim > 0, "multivector dimension must be positive");
    let nq = q_norms.len();
    let nd = v_norms.len();
    assert_eq!(
        q_f32.len(),
        nq.checked_mul(dim).expect("q_f32 length overflow"),
        "q_f32 length must equal q_norms.len() * dim"
    );
    assert_eq!(
        v_f32.len(),
        nd.checked_mul(dim).expect("v_f32 length overflow"),
        "v_f32 length must equal v_norms.len() * dim"
    );
    assert!(
        min_keys.len() >= nq,
        "min_keys length must be at least q_norms.len()"
    );
    (nq, nd)
}

/// Exact per-pair row fallback using an explicit pair function, matching the
/// original `arrow.rs` `multivec` reduction order and `Iterator::sum::<f32>()`
/// `-0.0` identity.
#[inline]
fn cosine_row_with_pair<T, F>(
    query: &[T],
    query_norms: &[f32],
    row_vals: &[T],
    dim: usize,
    pair: F,
) -> f32
where
    F: Fn(&[T], f32, &[T]) -> f32,
{
    query
        .chunks_exact(dim)
        .enumerate()
        .map(|(qi, q)| {
            let qn = query_norms[qi];
            nearest_token_distance(row_vals.chunks_exact(dim).map(|v| pair(q, qn, v)))
        })
        .sum()
}

/// The smallest of one query token's distances to a document's tokens.
///
/// A token whose distance is undefined (NaN, e.g. a zero vector) cannot be
/// the nearest one, so it is skipped rather than ordered: under
/// `f32::total_cmp` the NaN that `0.0 / 0.0` yields is negative on x86 and
/// would win the minimum there, making the row's distance NaN and dropping
/// the document from search results. NaN only when no token has a defined
/// distance.
#[inline]
fn nearest_token_distance(distances: impl Iterator<Item = f32>) -> f32 {
    distances
        .filter(|distance| !distance.is_nan())
        .min_by(f32::total_cmp)
        .unwrap_or(f32::NAN)
}

#[inline]
fn multivec_rows_fallback<T: Cosine>(
    query: &[T],
    query_norms: &[f32],
    values: &[T],
    dim: usize,
    rows: &ListArray,
) -> Vec<f32> {
    rows.value_offsets()
        .windows(2)
        .enumerate()
        .map(|(row, offsets)| {
            if rows.is_null(row) || offsets[0] == offsets[1] {
                return f32::NAN;
            }
            let row_vals = &values[offsets[0] as usize * dim..offsets[1] as usize * dim];
            cosine_row_with_pair(query, query_norms, row_vals, dim, T::cosine_fast)
        })
        .collect()
}

/// Reusable stack-or-heap slice of per-query running `total_cmp` minimum keys.
#[inline]
fn init_min_keys<'a>(
    nq: usize,
    stack: &'a mut [i32; STACK_MIN_KEYS],
    heap: &'a mut Vec<i32>,
) -> &'a mut [i32] {
    if nq <= STACK_MIN_KEYS {
        let slice = &mut stack[..nq];
        slice.fill(i32::MAX);
        slice
    } else {
        heap.clear();
        heap.resize(nq, i32::MAX);
        heap.as_mut_slice()
    }
}

#[inline]
fn sum_min_keys(min_keys: &[i32]) -> f32 {
    min_keys.iter().map(|&k| total_key_to_f32(k)).sum()
}

impl MultivecCosine for f32 {
    fn multivec_cosine_rows(
        query: &[Self],
        query_norms: &[f32],
        values: &[Self],
        dim: usize,
        rows: &ListArray,
    ) -> Vec<f32> {
        let nq = query_norms.len();
        if nq <= 1
            || !query_norms
                .iter()
                .copied()
                .all(|norm| cosine_f32_norm_in_range(norm * norm, dim))
        {
            let pair = super::cosine::COSINE_F32.get().as_fn();
            return rows
                .value_offsets()
                .windows(2)
                .enumerate()
                .map(|(row, offsets)| {
                    if rows.is_null(row) || offsets[0] == offsets[1] {
                        return Self::NAN;
                    }
                    let row_vals = &values[offsets[0] as usize * dim..offsets[1] as usize * dim];
                    cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, v| {
                        // SAFETY: `COSINE_F32.get()` verified host CPU features for `pair`.
                        unsafe { pair(q, qn, v) }
                    })
                })
                .collect();
        }
        let kernel = MULTIVEC_COSINE_F32.get().as_fn();
        let mut min_keys_scratch = Vec::new();
        rows.value_offsets()
            .windows(2)
            .enumerate()
            .map(|(row, offsets)| {
                if rows.is_null(row) || offsets[0] == offsets[1] {
                    return Self::NAN;
                }
                let row_vals = &values[offsets[0] as usize * dim..offsets[1] as usize * dim];
                // SAFETY: `MULTIVEC_COSINE_F32.get()` verified host CPU features for `kernel`.
                unsafe { kernel(query, query_norms, row_vals, dim, &mut min_keys_scratch) }
            })
            .collect()
    }
}

impl MultivecCosine for f64 {
    fn multivec_cosine_rows(
        query: &[Self],
        query_norms: &[f32],
        values: &[Self],
        dim: usize,
        rows: &ListArray,
    ) -> Vec<f32> {
        let nq = query_norms.len();
        if nq <= 1 || !query_norms.iter().copied().all(is_finite_positive) {
            let pair = super::cosine::COSINE_F64.get().as_fn();
            return rows
                .value_offsets()
                .windows(2)
                .enumerate()
                .map(|(row, offsets)| {
                    if rows.is_null(row) || offsets[0] == offsets[1] {
                        return f32::NAN;
                    }
                    let row_vals = &values[offsets[0] as usize * dim..offsets[1] as usize * dim];
                    cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, v| {
                        // SAFETY: `COSINE_F64.get()` verified host CPU features for `pair`.
                        unsafe { pair(q, qn, v) }
                    })
                })
                .collect();
        }
        let kernel = MULTIVEC_COSINE_F64.get().as_fn();
        let mut min_keys_scratch = Vec::new();
        rows.value_offsets()
            .windows(2)
            .enumerate()
            .map(|(row, offsets)| {
                if rows.is_null(row) || offsets[0] == offsets[1] {
                    return f32::NAN;
                }
                let row_vals = &values[offsets[0] as usize * dim..offsets[1] as usize * dim];
                // SAFETY: `MULTIVEC_COSINE_F64.get()` verified host CPU features for `kernel`.
                unsafe { kernel(query, query_norms, row_vals, dim, &mut min_keys_scratch) }
            })
            .collect()
    }
}

impl MultivecCosine for f16 {
    fn multivec_cosine_rows(
        query: &[Self],
        query_norms: &[f32],
        values: &[Self],
        dim: usize,
        rows: &ListArray,
    ) -> Vec<f32> {
        #[cfg(target_arch = "x86_64")]
        if super::cosine::cosine_f16_uses_f16c() {
            return f16c_x86::multivec_f16c_rows(query, query_norms, values, dim, rows);
        }
        // When `fp16kernels` selects a C `-ffast-math` half kernel at runtime,
        // keep exact `cosine_fast` so compiler-specific contractions never
        // diverge from single-pair `cosine_distance`.
        if !COSINE_F16.selected().features().is_empty() {
            return multivec_rows_fallback(query, query_norms, values, dim, rows);
        }
        multivec_half_scalar32_rows(query, query_norms, values, dim, rows, widen_f16_to_f32)
    }
}

impl MultivecCosine for bf16 {
    fn multivec_cosine_rows(
        query: &[Self],
        query_norms: &[f32],
        values: &[Self],
        dim: usize,
        rows: &ListArray,
    ) -> Vec<f32> {
        if !COSINE_BF16.selected().features().is_empty() {
            return multivec_rows_fallback(query, query_norms, values, dim, rows);
        }
        multivec_half_scalar32_rows(query, query_norms, values, dim, rows, widen_bf16_to_f32)
    }
}

lance_core::dispatch! {
    static MULTIVEC_COSINE_F32: Dispatch<MultivecRowKernel<f32>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::MULTIVEC_COSINE_F32_AVX512,
                x86::MULTIVEC_COSINE_F32_AVX_FMA,
                x86::MULTIVEC_COSINE_F32_AVX,
                MULTIVEC_COSINE_F32_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[MULTIVEC_COSINE_F32_PORTABLE]
        }
    };
}

lance_core::dispatch! {
    static MULTIVEC_COSINE_F64: Dispatch<MultivecRowKernel<f64>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::MULTIVEC_COSINE_F64_AVX512,
                x86::MULTIVEC_COSINE_F64_AVX_FMA,
                x86::MULTIVEC_COSINE_F64_AVX,
                MULTIVEC_COSINE_F64_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[MULTIVEC_COSINE_F64_PORTABLE]
        }
    };
}

/// Scalar norm-reuse helper for `cosine_scalar` (`1.0 - xy / (x_norm * y_norm)`),
/// using pairwise reduction if the norms can yield an undefined distance.
fn cosine_scalar_norm_reuse_row<T: Dot>(
    query: &[T],
    query_norms: &[f32],
    row_vals: &[T],
    dim: usize,
    min_keys_scratch: &mut Vec<i32>,
    norm_is_usable: impl Fn(f32) -> bool,
    pair_fallback: fn(&[T], f32, &[T]) -> f32,
) -> f32 {
    let (nq, nd) = validate_multivec_row_shape(query, query_norms, row_vals, dim);
    if nq <= 1 || nd == 0 || !query_norms.iter().copied().all(&norm_is_usable) {
        return cosine_row_with_pair(query, query_norms, row_vals, dim, pair_fallback);
    }
    let mut doc_norms = [0.0f32; DOC_TILE];

    if nd <= DOC_TILE {
        for (vi, v) in row_vals.chunks_exact(dim).enumerate() {
            let yn = dot(v, v).sqrt();
            if !norm_is_usable(yn) {
                return cosine_row_with_pair(query, query_norms, row_vals, dim, pair_fallback);
            }
            doc_norms[vi] = yn;
        }
        let mut total_sum = -0.0_f32;
        for (qi, q) in query.chunks_exact(dim).enumerate() {
            let qn = query_norms[qi];
            let mut mk = i32::MAX;
            for (vi, v) in row_vals.chunks_exact(dim).enumerate() {
                let d = cosine_scalar_fast(q, qn, v, doc_norms[vi]);
                mk = mk.min(f32_to_total_key(d));
            }
            total_sum += total_key_to_f32(mk);
        }
        return total_sum;
    }

    let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
    let min_keys = init_min_keys(nq, &mut stack_keys, min_keys_scratch);

    for tile_start in (0..nd).step_by(DOC_TILE) {
        let tile_end = (tile_start + DOC_TILE).min(nd);
        let tile_vals = &row_vals[tile_start * dim..tile_end * dim];
        for (vi, v) in tile_vals.chunks_exact(dim).enumerate() {
            let yn = dot(v, v).sqrt();
            if !norm_is_usable(yn) {
                return cosine_row_with_pair(query, query_norms, row_vals, dim, pair_fallback);
            }
            doc_norms[vi] = yn;
        }
        for (qi, q) in query.chunks_exact(dim).enumerate() {
            let qn = query_norms[qi];
            let mut mk = min_keys[qi];
            for (vi, v) in tile_vals.chunks_exact(dim).enumerate() {
                let d = cosine_scalar_fast(q, qn, v, doc_norms[vi]);
                mk = mk.min(f32_to_total_key(d));
            }
            min_keys[qi] = mk;
        }
    }

    sum_min_keys(min_keys)
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(MULTIVEC_COSINE_F32_PORTABLE: MultivecRowKernel<f32>)]
    fn multivec_cosine_f32_portable(
        query: &[f32],
        query_norms: &[f32],
        row_vals: &[f32],
        dim: usize,
        min_keys_scratch: &mut Vec<i32>,
    ) -> f32 {
        cosine_scalar_norm_reuse_row(
            query,
            query_norms,
            row_vals,
            dim,
            min_keys_scratch,
            |norm| cosine_f32_norm_in_range(norm * norm, dim),
            super::cosine::cosine_f32_portable,
        )
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(MULTIVEC_COSINE_F64_PORTABLE: MultivecRowKernel<f64>)]
    fn multivec_cosine_f64_portable(
        query: &[f64],
        query_norms: &[f32],
        row_vals: &[f64],
        dim: usize,
        min_keys_scratch: &mut Vec<i32>,
    ) -> f32 {
        cosine_scalar_norm_reuse_row(
            query,
            query_norms,
            row_vals,
            dim,
            min_keys_scratch,
            |norm| {
                // The f64 query norm is cast after sqrt, but the document norm
                // is sqrt of a positive finite f32 squared norm. Check both
                // extremes so the f32 norm product cannot round to zero or infinity.
                norm * f32::from_bits(1).sqrt() > 0.0
                    && (norm * f32::MAX.sqrt()).is_finite()
            },
            super::cosine::cosine_f64_portable,
        )
    }
}

#[cfg(not(target_arch = "x86_64"))]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(MULTIVEC_COSINE_F32_PORTABLE: MultivecRowKernel<f32>)]
    fn multivec_cosine_f32_portable(
        query: &[f32],
        query_norms: &[f32],
        row_vals: &[f32],
        dim: usize,
        min_keys_scratch: &mut Vec<i32>,
    ) -> f32 {
        use crate::distance::norm_l2::norm_l2_impl;
        use crate::simd::{FloatSimd, SIMD, f32::{f32x8, f32x16}};

        let (nq, nd) = validate_multivec_row_shape(query, query_norms, row_vals, dim);
        if nq <= 1 || nd == 0 || !query_norms.iter().copied().all(|norm| cosine_f32_norm_in_range(norm * norm, dim)) {
            return cosine_row_with_pair(
                query,
                query_norms,
                row_vals,
                dim,
                super::cosine::cosine_f32_portable,
            );
        }
        let unrolled16 = (dim / 16) * 16;
        let aligned8 = (dim / 8) * 8;
        let mut doc_norms = [0.0f32; DOC_TILE];
        let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
        let min_keys = init_min_keys(nq, &mut stack_keys, min_keys_scratch);

        for tile_start in (0..nd).step_by(DOC_TILE) {
            let tile_end = (tile_start + DOC_TILE).min(nd);
            let tile_nd = tile_end - tile_start;
            let tile_vals = &row_vals[tile_start * dim..tile_end * dim];

            for (vi, dn) in doc_norms.iter_mut().take(tile_nd).enumerate() {
                let v = &tile_vals[vi * dim..(vi + 1) * dim];
                let mut y16 = f32x16::zeros();
                for i in (0..unrolled16).step_by(16) {
                    // SAFETY: `i + 16 <= dim` is in bounds of `v`.
                    let yv = unsafe { f32x16::load_unaligned(v.as_ptr().add(i)) };
                    y16.multiply_add(yv, yv);
                }
                let mut y8 = f32x8::zeros();
                for i in (unrolled16..aligned8).step_by(8) {
                    // SAFETY: `i + 8 <= dim` is in bounds of `v`.
                    let yv = unsafe { f32x8::load_unaligned(v.as_ptr().add(i)) };
                    y8.multiply_add(yv, yv);
                }
                let tail_norm = norm_l2_impl::<f32, f32, 16>(&v[aligned8..]);
                let yn = (y16.reduce_sum() + y8.reduce_sum() + tail_norm.powi(2)).sqrt();
                if !cosine_f32_norm_in_range(yn * yn, dim) {
                    return cosine_row_with_pair(
                        query,
                        query_norms,
                        row_vals,
                        dim,
                        super::cosine::cosine_f32_portable,
                    );
                }
                *dn = yn;
            }

            let mut qi = 0;
            while qi + 2 <= nq {
                let q0 = &query[qi * dim..(qi + 1) * dim];
                let q1 = &query[(qi + 1) * dim..(qi + 2) * dim];
                let qn0 = query_norms[qi];
                let qn1 = query_norms[qi + 1];
                let mut mk0 = min_keys[qi];
                let mut mk1 = min_keys[qi + 1];

                let mut vi = 0;
                while vi + 2 <= tile_nd {
                    let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                    let v1 = &tile_vals[(vi + 1) * dim..(vi + 2) * dim];
                    let mut a00 = f32x16::zeros();
                    let mut a01 = f32x16::zeros();
                    let mut a10 = f32x16::zeros();
                    let mut a11 = f32x16::zeros();
                    for i in (0..unrolled16).step_by(16) {
                        // SAFETY: `i + 16 <= dim` is in bounds of all slices.
                        unsafe {
                            let qv0 = f32x16::load_unaligned(q0.as_ptr().add(i));
                            let qv1 = f32x16::load_unaligned(q1.as_ptr().add(i));
                            let vv0 = f32x16::load_unaligned(v0.as_ptr().add(i));
                            let vv1 = f32x16::load_unaligned(v1.as_ptr().add(i));
                            a00.multiply_add(qv0, vv0);
                            a01.multiply_add(qv0, vv1);
                            a10.multiply_add(qv1, vv0);
                            a11.multiply_add(qv1, vv1);
                        }
                    }
                    let mut b00 = f32x8::zeros();
                    let mut b01 = f32x8::zeros();
                    let mut b10 = f32x8::zeros();
                    let mut b11 = f32x8::zeros();
                    for i in (unrolled16..aligned8).step_by(8) {
                        // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                        unsafe {
                            let qv0 = f32x8::load_unaligned(q0.as_ptr().add(i));
                            let qv1 = f32x8::load_unaligned(q1.as_ptr().add(i));
                            let vv0 = f32x8::load_unaligned(v0.as_ptr().add(i));
                            let vv1 = f32x8::load_unaligned(v1.as_ptr().add(i));
                            b00.multiply_add(qv0, vv0);
                            b01.multiply_add(qv0, vv1);
                            b10.multiply_add(qv1, vv0);
                            b11.multiply_add(qv1, vv1);
                        }
                    }
                    let xy00 = a00.reduce_sum() + b00.reduce_sum() + dot(&q0[aligned8..], &v0[aligned8..]);
                    let xy01 = a01.reduce_sum() + b01.reduce_sum() + dot(&q0[aligned8..], &v1[aligned8..]);
                    let xy10 = a10.reduce_sum() + b10.reduce_sum() + dot(&q1[aligned8..], &v0[aligned8..]);
                    let xy11 = a11.reduce_sum() + b11.reduce_sum() + dot(&q1[aligned8..], &v1[aligned8..]);
                    let vn0 = doc_norms[vi];
                    let vn1 = doc_norms[vi + 1];
                    mk0 = mk0.min(f32_to_total_key(1.0 - xy00 / qn0 / vn0));
                    mk0 = mk0.min(f32_to_total_key(1.0 - xy01 / qn0 / vn1));
                    mk1 = mk1.min(f32_to_total_key(1.0 - xy10 / qn1 / vn0));
                    mk1 = mk1.min(f32_to_total_key(1.0 - xy11 / qn1 / vn1));
                    vi += 2;
                }
                while vi < tile_nd {
                    let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                    let vn0 = doc_norms[vi];
                    let mut a0 = f32x16::zeros();
                    let mut a1 = f32x16::zeros();
                    for i in (0..unrolled16).step_by(16) {
                        // SAFETY: `i + 16 <= dim` is in bounds of all slices.
                        unsafe {
                            let vv0 = f32x16::load_unaligned(v0.as_ptr().add(i));
                            a0.multiply_add(f32x16::load_unaligned(q0.as_ptr().add(i)), vv0);
                            a1.multiply_add(f32x16::load_unaligned(q1.as_ptr().add(i)), vv0);
                        }
                    }
                    let mut b0 = f32x8::zeros();
                    let mut b1 = f32x8::zeros();
                    for i in (unrolled16..aligned8).step_by(8) {
                        // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                        unsafe {
                            let vv0 = f32x8::load_unaligned(v0.as_ptr().add(i));
                            b0.multiply_add(f32x8::load_unaligned(q0.as_ptr().add(i)), vv0);
                            b1.multiply_add(f32x8::load_unaligned(q1.as_ptr().add(i)), vv0);
                        }
                    }
                    let xy0 = a0.reduce_sum() + b0.reduce_sum() + dot(&q0[aligned8..], &v0[aligned8..]);
                    let xy1 = a1.reduce_sum() + b1.reduce_sum() + dot(&q1[aligned8..], &v0[aligned8..]);
                    mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / vn0));
                    mk1 = mk1.min(f32_to_total_key(1.0 - xy1 / qn1 / vn0));
                    vi += 1;
                }
                min_keys[qi] = mk0;
                min_keys[qi + 1] = mk1;
                qi += 2;
            }
            while qi < nq {
                let q0 = &query[qi * dim..(qi + 1) * dim];
                let qn0 = query_norms[qi];
                let mut mk0 = min_keys[qi];
                for (vi, &vn) in doc_norms.iter().take(tile_nd).enumerate() {
                    let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                    let mut a0 = f32x16::zeros();
                    for i in (0..unrolled16).step_by(16) {
                        // SAFETY: `i + 16 <= dim` is in bounds of both slices.
                        unsafe {
                            a0.multiply_add(
                                f32x16::load_unaligned(q0.as_ptr().add(i)),
                                f32x16::load_unaligned(v0.as_ptr().add(i)),
                            );
                        }
                    }
                    let mut b0 = f32x8::zeros();
                    for i in (unrolled16..aligned8).step_by(8) {
                        // SAFETY: `i + 8 <= dim` is in bounds of both slices.
                        unsafe {
                            b0.multiply_add(
                                f32x8::load_unaligned(q0.as_ptr().add(i)),
                                f32x8::load_unaligned(v0.as_ptr().add(i)),
                            );
                        }
                    }
                    let xy0 = a0.reduce_sum() + b0.reduce_sum() + dot(&q0[aligned8..], &v0[aligned8..]);
                    mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / vn));
                }
                min_keys[qi] = mk0;
                qi += 1;
            }
        }
        sum_min_keys(min_keys)
    }
}

#[cfg(not(target_arch = "x86_64"))]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(MULTIVEC_COSINE_F64_PORTABLE: MultivecRowKernel<f64>)]
    fn multivec_cosine_f64_portable(
        query: &[f64],
        query_norms: &[f32],
        row_vals: &[f64],
        dim: usize,
        min_keys_scratch: &mut Vec<i32>,
    ) -> f32 {
        use crate::simd::{FloatSimd, SIMD, f64::{f64x4, f64x8}};

        let (nq, nd) = validate_multivec_row_shape(query, query_norms, row_vals, dim);
        if nq <= 1 || nd == 0 || !query_norms.iter().copied().all(is_finite_positive) {
            return cosine_row_with_pair(
                query,
                query_norms,
                row_vals,
                dim,
                super::cosine::cosine_f64_portable,
            );
        }
        let unrolled8 = (dim / 8) * 8;
        let aligned4 = (dim / 4) * 4;
        let mut doc_norms = [0.0f32; DOC_TILE];
        let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
        let min_keys = init_min_keys(nq, &mut stack_keys, min_keys_scratch);

        for tile_start in (0..nd).step_by(DOC_TILE) {
            let tile_end = (tile_start + DOC_TILE).min(nd);
            let tile_nd = tile_end - tile_start;
            let tile_vals = &row_vals[tile_start * dim..tile_end * dim];

            for (vi, dn) in doc_norms.iter_mut().take(tile_nd).enumerate() {
                let v = &tile_vals[vi * dim..(vi + 1) * dim];
                let mut y8 = f64x8::zeros();
                for i in (0..unrolled8).step_by(8) {
                    // SAFETY: `i + 8 <= dim` is in bounds of `v`.
                    let yv = unsafe { f64x8::load_unaligned(v.as_ptr().add(i)) };
                    y8.multiply_add(yv, yv);
                }
                let mut y4 = f64x4::zeros();
                for i in (unrolled8..aligned4).step_by(4) {
                    // SAFETY: `i + 4 <= dim` is in bounds of `v`.
                    let yv = unsafe { f64x4::load_unaligned(v.as_ptr().add(i)) };
                    y4.multiply_add(yv, yv);
                }
                let tail_y: f64 = v[aligned4..].iter().map(|&x| x * x).sum();
                let yn = ((y8.reduce_sum() + y4.reduce_sum() + tail_y) as f32).sqrt();
                if !is_finite_positive(yn) {
                    return cosine_row_with_pair(
                        query,
                        query_norms,
                        row_vals,
                        dim,
                        super::cosine::cosine_f64_portable,
                    );
                }
                *dn = yn;
            }

            let mut qi = 0;
            while qi + 2 <= nq {
                let q0 = &query[qi * dim..(qi + 1) * dim];
                let q1 = &query[(qi + 1) * dim..(qi + 2) * dim];
                let qn0 = query_norms[qi];
                let qn1 = query_norms[qi + 1];
                let mut mk0 = min_keys[qi];
                let mut mk1 = min_keys[qi + 1];

                let mut vi = 0;
                while vi + 2 <= tile_nd {
                    let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                    let v1 = &tile_vals[(vi + 1) * dim..(vi + 2) * dim];
                    let mut a00 = f64x8::zeros();
                    let mut a01 = f64x8::zeros();
                    let mut a10 = f64x8::zeros();
                    let mut a11 = f64x8::zeros();
                    for i in (0..unrolled8).step_by(8) {
                        // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                        unsafe {
                            let qv0 = f64x8::load_unaligned(q0.as_ptr().add(i));
                            let qv1 = f64x8::load_unaligned(q1.as_ptr().add(i));
                            let vv0 = f64x8::load_unaligned(v0.as_ptr().add(i));
                            let vv1 = f64x8::load_unaligned(v1.as_ptr().add(i));
                            a00.multiply_add(qv0, vv0);
                            a01.multiply_add(qv0, vv1);
                            a10.multiply_add(qv1, vv0);
                            a11.multiply_add(qv1, vv1);
                        }
                    }
                    let mut b00 = f64x4::zeros();
                    let mut b01 = f64x4::zeros();
                    let mut b10 = f64x4::zeros();
                    let mut b11 = f64x4::zeros();
                    for i in (unrolled8..aligned4).step_by(4) {
                        // SAFETY: `i + 4 <= dim` is in bounds of all slices.
                        unsafe {
                            let qv0 = f64x4::load_unaligned(q0.as_ptr().add(i));
                            let qv1 = f64x4::load_unaligned(q1.as_ptr().add(i));
                            let vv0 = f64x4::load_unaligned(v0.as_ptr().add(i));
                            let vv1 = f64x4::load_unaligned(v1.as_ptr().add(i));
                            b00.multiply_add(qv0, vv0);
                            b01.multiply_add(qv0, vv1);
                            b10.multiply_add(qv1, vv0);
                            b11.multiply_add(qv1, vv1);
                        }
                    }
                    let tail00: f64 = q0[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                    let tail01: f64 = q0[aligned4..].iter().zip(&v1[aligned4..]).map(|(&a, &b)| a * b).sum();
                    let tail10: f64 = q1[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                    let tail11: f64 = q1[aligned4..].iter().zip(&v1[aligned4..]).map(|(&a, &b)| a * b).sum();
                    let xy00 = (a00.reduce_sum() + b00.reduce_sum() + tail00) as f32;
                    let xy01 = (a01.reduce_sum() + b01.reduce_sum() + tail01) as f32;
                    let xy10 = (a10.reduce_sum() + b10.reduce_sum() + tail10) as f32;
                    let xy11 = (a11.reduce_sum() + b11.reduce_sum() + tail11) as f32;
                    let vn0 = doc_norms[vi];
                    let vn1 = doc_norms[vi + 1];
                    mk0 = mk0.min(f32_to_total_key(1.0 - xy00 / qn0 / vn0));
                    mk0 = mk0.min(f32_to_total_key(1.0 - xy01 / qn0 / vn1));
                    mk1 = mk1.min(f32_to_total_key(1.0 - xy10 / qn1 / vn0));
                    mk1 = mk1.min(f32_to_total_key(1.0 - xy11 / qn1 / vn1));
                    vi += 2;
                }
                while vi < tile_nd {
                    let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                    let vn0 = doc_norms[vi];
                    let mut a0 = f64x8::zeros();
                    let mut a1 = f64x8::zeros();
                    for i in (0..unrolled8).step_by(8) {
                        // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                        unsafe {
                            let vv0 = f64x8::load_unaligned(v0.as_ptr().add(i));
                            a0.multiply_add(f64x8::load_unaligned(q0.as_ptr().add(i)), vv0);
                            a1.multiply_add(f64x8::load_unaligned(q1.as_ptr().add(i)), vv0);
                        }
                    }
                    let mut b0 = f64x4::zeros();
                    let mut b1 = f64x4::zeros();
                    for i in (unrolled8..aligned4).step_by(4) {
                        // SAFETY: `i + 4 <= dim` is in bounds of all slices.
                        unsafe {
                            let vv0 = f64x4::load_unaligned(v0.as_ptr().add(i));
                            b0.multiply_add(f64x4::load_unaligned(q0.as_ptr().add(i)), vv0);
                            b1.multiply_add(f64x4::load_unaligned(q1.as_ptr().add(i)), vv0);
                        }
                    }
                    let tail0: f64 = q0[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                    let tail1: f64 = q1[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                    let xy0 = (a0.reduce_sum() + b0.reduce_sum() + tail0) as f32;
                    let xy1 = (a1.reduce_sum() + b1.reduce_sum() + tail1) as f32;
                    mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / vn0));
                    mk1 = mk1.min(f32_to_total_key(1.0 - xy1 / qn1 / vn0));
                    vi += 1;
                }
                min_keys[qi] = mk0;
                min_keys[qi + 1] = mk1;
                qi += 2;
            }
            while qi < nq {
                let q0 = &query[qi * dim..(qi + 1) * dim];
                let qn0 = query_norms[qi];
                let mut mk0 = min_keys[qi];
                for (vi, &vn) in doc_norms.iter().take(tile_nd).enumerate() {
                    let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                    let mut a0 = f64x8::zeros();
                    for i in (0..unrolled8).step_by(8) {
                        // SAFETY: `i + 8 <= dim` is in bounds of both slices.
                        unsafe {
                            a0.multiply_add(
                                f64x8::load_unaligned(q0.as_ptr().add(i)),
                                f64x8::load_unaligned(v0.as_ptr().add(i)),
                            );
                        }
                    }
                    let mut b0 = f64x4::zeros();
                    for i in (unrolled8..aligned4).step_by(4) {
                        // SAFETY: `i + 4 <= dim` is in bounds of both slices.
                        unsafe {
                            b0.multiply_add(
                                f64x4::load_unaligned(q0.as_ptr().add(i)),
                                f64x4::load_unaligned(v0.as_ptr().add(i)),
                            );
                        }
                    }
                    let tail0: f64 = q0[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                    let xy0 = (a0.reduce_sum() + b0.reduce_sum() + tail0) as f32;
                    mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / vn));
                }
                min_keys[qi] = mk0;
                qi += 1;
            }
        }
        sum_min_keys(min_keys)
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    use super::{
        DOC_TILE, MultivecRowKernel, STACK_MIN_KEYS, cosine_f32_norm_in_range,
        cosine_row_with_pair, f32_to_total_key, init_min_keys, is_finite_positive, sum_min_keys,
        validate_multivec_row_shape,
    };
    use crate::distance::cosine::x86 as cosine_x86;
    use crate::distance::dot::dot;
    use crate::distance::norm_l2::norm_l2_impl;
    use crate::simd::f32::{f32x8, f32x16};
    use crate::simd::f64::{f64x4, f64x8};
    use crate::simd::x86::{hsum256_pd, hsum256_ps};
    use crate::simd::{FloatSimd, SIMD};

    /// 4-way horizontal sum of four `__m512` accumulators using the same
    /// pairwise reduction tree as `_mm512_reduce_add_ps` (`(c[0]+c[2])+(c[1]+c[3])`).
    ///
    /// On strictly finite inputs (guaranteed when both vector norms are finite),
    /// floating-point addition is bit-exact commutative so this matches four
    /// independent `_mm512_reduce_add_ps` calls to 0 ULP.
    #[inline]
    #[target_feature(enable = "avx512f")]
    unsafe fn hsum4_512_ps_exact(a0: __m512, a1: __m512, a2: __m512, a3: __m512) -> __m128 {
        let hi0 = _mm256_castsi256_ps(_mm512_extracti64x4_epi64::<1>(_mm512_castps_si512(a0)));
        let hi1 = _mm256_castsi256_ps(_mm512_extracti64x4_epi64::<1>(_mm512_castps_si512(a1)));
        let hi2 = _mm256_castsi256_ps(_mm512_extracti64x4_epi64::<1>(_mm512_castps_si512(a2)));
        let hi3 = _mm256_castsi256_ps(_mm512_extracti64x4_epi64::<1>(_mm512_castps_si512(a3)));
        let b0 = _mm256_add_ps(_mm512_castps512_ps256(a0), hi0);
        let b1 = _mm256_add_ps(_mm512_castps512_ps256(a1), hi1);
        let b2 = _mm256_add_ps(_mm512_castps512_ps256(a2), hi2);
        let b3 = _mm256_add_ps(_mm512_castps512_ps256(a3), hi3);
        let c0 = _mm_add_ps(_mm256_castps256_ps128(b0), _mm256_extractf128_ps::<1>(b0));
        let c1 = _mm_add_ps(_mm256_castps256_ps128(b1), _mm256_extractf128_ps::<1>(b1));
        let c2 = _mm_add_ps(_mm256_castps256_ps128(b2), _mm256_extractf128_ps::<1>(b2));
        let c3 = _mm_add_ps(_mm256_castps256_ps128(b3), _mm256_extractf128_ps::<1>(b3));
        let t0 = _mm_unpacklo_ps(c0, c1);
        let t1 = _mm_unpackhi_ps(c0, c1);
        let t2 = _mm_unpacklo_ps(c2, c3);
        let t3 = _mm_unpackhi_ps(c2, c3);
        let r0 = _mm_movelh_ps(t0, t2);
        let r1 = _mm_movehl_ps(t2, t0);
        let r2 = _mm_movelh_ps(t1, t3);
        let r3 = _mm_movehl_ps(t3, t1);
        _mm_add_ps(_mm_add_ps(r0, r2), _mm_add_ps(r1, r3))
    }

    #[inline]
    #[target_feature(enable = "avx512f")]
    unsafe fn f32x4_to_total_key(v: __m128) -> __m128i {
        let bits = _mm_castps_si128(v);
        let mask = _mm_srli_epi32::<1>(_mm_srai_epi32::<31>(bits));
        _mm_xor_si128(bits, mask)
    }

    #[inline]
    #[target_feature(enable = "avx512f")]
    unsafe fn hmin_i32x4(v: __m128i) -> i32 {
        let hi = _mm_shuffle_epi32::<0b01_00_11_10>(v);
        let m1 = _mm_min_epi32(v, hi);
        let m2 = _mm_shuffle_epi32::<0b00_00_00_01>(m1);
        _mm_cvtsi128_si32(_mm_min_epi32(m1, m2))
    }

    #[inline]
    #[target_feature(enable = "avx512f")]
    unsafe fn all_four_f32_norms_in_range(v: __m128, dim: usize) -> bool {
        let squared = _mm_mul_ps(v, v);
        let lower = _mm_set1_ps(f32::MIN_POSITIVE * dim as f32);
        let inf = _mm_set1_ps(f32::INFINITY);
        let ok = _mm_and_ps(_mm_cmpge_ps(squared, lower), _mm_cmplt_ps(squared, inf));
        _mm_movemask_ps(ok) == 0xF
    }

    /// Processes one doc tile `tile_vals` (`tile_nd <= DOC_TILE`), updating
    /// `min_keys[0..nq]`. Returns `false` if any document vector has a zero or
    /// non-finite norm so the caller can fall back to exact `cosine_f32_avx512`.
    #[inline]
    #[target_feature(enable = "avx512f")]
    unsafe fn avx512_f32_tile(
        query: &[f32],
        query_norms: &[f32],
        tile_vals: &[f32],
        dim: usize,
        min_keys: &mut [i32],
    ) -> bool {
        let nq = query_norms.len();
        let tile_nd = tile_vals.len() / dim;
        let unrolled = (dim / 16) * 16;
        let q_base = query.as_ptr();
        let v_base = tile_vals.as_ptr();
        let ones = _mm_set1_ps(1.0);
        let mut doc_norms = [0.0f32; DOC_TILE];

        if nq >= 4 {
            // Fused first query tile (qi = 0..4): compute doc norms while
            // streaming `tile_vals` once from L2/L3/DRAM.
            let q0 = q_base;
            let q1 = q_base.add(dim);
            let q2 = q_base.add(2 * dim);
            let q3 = q_base.add(3 * dim);
            let qn0 = _mm_set1_ps(query_norms[0]);
            let qn1 = _mm_set1_ps(query_norms[1]);
            let qn2 = _mm_set1_ps(query_norms[2]);
            let qn3 = _mm_set1_ps(query_norms[3]);

            let mut mk0 = _mm_set1_epi32(min_keys[0]);
            let mut mk1 = _mm_set1_epi32(min_keys[1]);
            let mut mk2 = _mm_set1_epi32(min_keys[2]);
            let mut mk3 = _mm_set1_epi32(min_keys[3]);

            let mut vi = 0usize;
            while vi + 4 <= tile_nd {
                let v0 = v_base.add(vi * dim);
                let v1 = v_base.add((vi + 1) * dim);
                let v2 = v_base.add((vi + 2) * dim);
                let v3 = v_base.add((vi + 3) * dim);

                let mut a00 = _mm512_setzero_ps();
                let mut a01 = _mm512_setzero_ps();
                let mut a02 = _mm512_setzero_ps();
                let mut a03 = _mm512_setzero_ps();
                let mut a10 = _mm512_setzero_ps();
                let mut a11 = _mm512_setzero_ps();
                let mut a12 = _mm512_setzero_ps();
                let mut a13 = _mm512_setzero_ps();
                let mut a20 = _mm512_setzero_ps();
                let mut a21 = _mm512_setzero_ps();
                let mut a22 = _mm512_setzero_ps();
                let mut a23 = _mm512_setzero_ps();
                let mut a30 = _mm512_setzero_ps();
                let mut a31 = _mm512_setzero_ps();
                let mut a32 = _mm512_setzero_ps();
                let mut a33 = _mm512_setzero_ps();
                let mut yy0 = _mm512_setzero_ps();
                let mut yy1 = _mm512_setzero_ps();
                let mut yy2 = _mm512_setzero_ps();
                let mut yy3 = _mm512_setzero_ps();

                let mut k = 0usize;
                while k < unrolled {
                    let qv0 = _mm512_loadu_ps(q0.add(k));
                    let qv1 = _mm512_loadu_ps(q1.add(k));
                    let qv2 = _mm512_loadu_ps(q2.add(k));
                    let qv3 = _mm512_loadu_ps(q3.add(k));

                    let vv0 = _mm512_loadu_ps(v0.add(k));
                    yy0 = _mm512_fmadd_ps(vv0, vv0, yy0);
                    a00 = _mm512_fmadd_ps(qv0, vv0, a00);
                    a10 = _mm512_fmadd_ps(qv1, vv0, a10);
                    a20 = _mm512_fmadd_ps(qv2, vv0, a20);
                    a30 = _mm512_fmadd_ps(qv3, vv0, a30);

                    let vv1 = _mm512_loadu_ps(v1.add(k));
                    yy1 = _mm512_fmadd_ps(vv1, vv1, yy1);
                    a01 = _mm512_fmadd_ps(qv0, vv1, a01);
                    a11 = _mm512_fmadd_ps(qv1, vv1, a11);
                    a21 = _mm512_fmadd_ps(qv2, vv1, a21);
                    a31 = _mm512_fmadd_ps(qv3, vv1, a31);

                    let vv2 = _mm512_loadu_ps(v2.add(k));
                    yy2 = _mm512_fmadd_ps(vv2, vv2, yy2);
                    a02 = _mm512_fmadd_ps(qv0, vv2, a02);
                    a12 = _mm512_fmadd_ps(qv1, vv2, a12);
                    a22 = _mm512_fmadd_ps(qv2, vv2, a22);
                    a32 = _mm512_fmadd_ps(qv3, vv2, a32);

                    let vv3 = _mm512_loadu_ps(v3.add(k));
                    yy3 = _mm512_fmadd_ps(vv3, vv3, yy3);
                    a03 = _mm512_fmadd_ps(qv0, vv3, a03);
                    a13 = _mm512_fmadd_ps(qv1, vv3, a13);
                    a23 = _mm512_fmadd_ps(qv2, vv3, a23);
                    a33 = _mm512_fmadd_ps(qv3, vv3, a33);

                    k += 16;
                }

                let y_sq = hsum4_512_ps_exact(yy0, yy1, yy2, yy3);
                let s0 = hsum4_512_ps_exact(a00, a01, a02, a03);
                let s1 = hsum4_512_ps_exact(a10, a11, a12, a13);
                let s2 = hsum4_512_ps_exact(a20, a21, a22, a23);
                let s3 = hsum4_512_ps_exact(a30, a31, a32, a33);

                if unrolled == dim {
                    let vn = _mm_sqrt_ps(y_sq);
                    if !all_four_f32_norms_in_range(vn, dim) {
                        return false;
                    }
                    _mm_storeu_ps(doc_norms.as_mut_ptr().add(vi), vn);
                    let d0 = _mm_sub_ps(ones, _mm_div_ps(_mm_div_ps(s0, qn0), vn));
                    let d1 = _mm_sub_ps(ones, _mm_div_ps(_mm_div_ps(s1, qn1), vn));
                    let d2 = _mm_sub_ps(ones, _mm_div_ps(_mm_div_ps(s2, qn2), vn));
                    let d3 = _mm_sub_ps(ones, _mm_div_ps(_mm_div_ps(s3, qn3), vn));
                    mk0 = _mm_min_epi32(mk0, f32x4_to_total_key(d0));
                    mk1 = _mm_min_epi32(mk1, f32x4_to_total_key(d1));
                    mk2 = _mm_min_epi32(mk2, f32x4_to_total_key(d2));
                    mk3 = _mm_min_epi32(mk3, f32x4_to_total_key(d3));
                } else {
                    let mut y_arr = [0.0f32; 4];
                    let mut t = [[0.0f32; 4]; 4];
                    _mm_storeu_ps(y_arr.as_mut_ptr(), y_sq);
                    _mm_storeu_ps(t[0].as_mut_ptr(), s0);
                    _mm_storeu_ps(t[1].as_mut_ptr(), s1);
                    _mm_storeu_ps(t[2].as_mut_ptr(), s2);
                    _mm_storeu_ps(t[3].as_mut_ptr(), s3);
                    for idx in unrolled..dim {
                        let qs = [*q0.add(idx), *q1.add(idx), *q2.add(idx), *q3.add(idx)];
                        let vs = [*v0.add(idx), *v1.add(idx), *v2.add(idx), *v3.add(idx)];
                        for c in 0..4 {
                            y_arr[c] += vs[c] * vs[c];
                            for r in 0..4 {
                                t[r][c] += qs[r] * vs[c];
                            }
                        }
                    }
                    for y in &mut y_arr {
                        *y = y.sqrt();
                        if !cosine_f32_norm_in_range(*y * *y, dim) {
                            return false;
                        }
                    }
                    doc_norms[vi..vi + 4].copy_from_slice(&y_arr);
                    let vn = _mm_loadu_ps(y_arr.as_ptr());
                    let d0 = _mm_sub_ps(
                        ones,
                        _mm_div_ps(_mm_div_ps(_mm_loadu_ps(t[0].as_ptr()), qn0), vn),
                    );
                    let d1 = _mm_sub_ps(
                        ones,
                        _mm_div_ps(_mm_div_ps(_mm_loadu_ps(t[1].as_ptr()), qn1), vn),
                    );
                    let d2 = _mm_sub_ps(
                        ones,
                        _mm_div_ps(_mm_div_ps(_mm_loadu_ps(t[2].as_ptr()), qn2), vn),
                    );
                    let d3 = _mm_sub_ps(
                        ones,
                        _mm_div_ps(_mm_div_ps(_mm_loadu_ps(t[3].as_ptr()), qn3), vn),
                    );
                    mk0 = _mm_min_epi32(mk0, f32x4_to_total_key(d0));
                    mk1 = _mm_min_epi32(mk1, f32x4_to_total_key(d1));
                    mk2 = _mm_min_epi32(mk2, f32x4_to_total_key(d2));
                    mk3 = _mm_min_epi32(mk3, f32x4_to_total_key(d3));
                }
                vi += 4;
            }

            let mut m0 = hmin_i32x4(mk0);
            let mut m1 = hmin_i32x4(mk1);
            let mut m2 = hmin_i32x4(mk2);
            let mut m3 = hmin_i32x4(mk3);

            while vi < tile_nd {
                let v0 = v_base.add(vi * dim);
                let mut a0 = _mm512_setzero_ps();
                let mut a1 = _mm512_setzero_ps();
                let mut a2 = _mm512_setzero_ps();
                let mut a3 = _mm512_setzero_ps();
                let mut yy = _mm512_setzero_ps();
                let mut k = 0usize;
                while k < unrolled {
                    let vv = _mm512_loadu_ps(v0.add(k));
                    yy = _mm512_fmadd_ps(vv, vv, yy);
                    a0 = _mm512_fmadd_ps(_mm512_loadu_ps(q0.add(k)), vv, a0);
                    a1 = _mm512_fmadd_ps(_mm512_loadu_ps(q1.add(k)), vv, a1);
                    a2 = _mm512_fmadd_ps(_mm512_loadu_ps(q2.add(k)), vv, a2);
                    a3 = _mm512_fmadd_ps(_mm512_loadu_ps(q3.add(k)), vv, a3);
                    k += 16;
                }
                let mut y_sq = _mm512_reduce_add_ps(yy);
                let mut s = [0.0f32; 4];
                _mm_storeu_ps(s.as_mut_ptr(), hsum4_512_ps_exact(a0, a1, a2, a3));
                for t in unrolled..dim {
                    let vt = *v0.add(t);
                    y_sq += vt * vt;
                    s[0] += *q0.add(t) * vt;
                    s[1] += *q1.add(t) * vt;
                    s[2] += *q2.add(t) * vt;
                    s[3] += *q3.add(t) * vt;
                }
                let vn = y_sq.sqrt();
                if !cosine_f32_norm_in_range(vn * vn, dim) {
                    return false;
                }
                doc_norms[vi] = vn;
                m0 = m0.min(f32_to_total_key(1.0 - s[0] / query_norms[0] / vn));
                m1 = m1.min(f32_to_total_key(1.0 - s[1] / query_norms[1] / vn));
                m2 = m2.min(f32_to_total_key(1.0 - s[2] / query_norms[2] / vn));
                m3 = m3.min(f32_to_total_key(1.0 - s[3] / query_norms[3] / vn));
                vi += 1;
            }
            min_keys[0] = m0;
            min_keys[1] = m1;
            min_keys[2] = m2;
            min_keys[3] = m3;
        } else if nq == 2 {
            // Single fused pass over `tile_vals`: loads each document token once
            // for both query dot products and its L2 norm (half the memory traffic
            // of separate pair calls, and 1/3 the traffic of a separate norm pass).
            let q0 = q_base;
            let q1 = q_base.add(dim);
            let qn0 = query_norms[0];
            let qn1 = query_norms[1];
            let mut m0 = min_keys[0];
            let mut m1 = min_keys[1];
            for vi in 0..tile_nd {
                let v0 = v_base.add(vi * dim);
                let mut yy = _mm512_setzero_ps();
                let mut a0 = _mm512_setzero_ps();
                let mut a1 = _mm512_setzero_ps();
                let mut k = 0usize;
                while k < unrolled {
                    let vv = _mm512_loadu_ps(v0.add(k));
                    yy = _mm512_fmadd_ps(vv, vv, yy);
                    a0 = _mm512_fmadd_ps(_mm512_loadu_ps(q0.add(k)), vv, a0);
                    a1 = _mm512_fmadd_ps(_mm512_loadu_ps(q1.add(k)), vv, a1);
                    k += 16;
                }
                let mut y_sq = _mm512_reduce_add_ps(yy);
                let mut s0 = _mm512_reduce_add_ps(a0);
                let mut s1 = _mm512_reduce_add_ps(a1);
                for t in unrolled..dim {
                    let vt = *v0.add(t);
                    y_sq += vt * vt;
                    s0 += *q0.add(t) * vt;
                    s1 += *q1.add(t) * vt;
                }
                let vn = y_sq.sqrt();
                if !cosine_f32_norm_in_range(vn * vn, dim) {
                    return false;
                }
                m0 = m0.min(f32_to_total_key(1.0 - s0 / qn0 / vn));
                m1 = m1.min(f32_to_total_key(1.0 - s1 / qn1 / vn));
            }
            min_keys[0] = m0;
            min_keys[1] = m1;
            return true;
        } else if nq == 3 {
            // `nq == 3`: single fused pass over `tile_vals` for all 3 queries + norm.
            let q0 = q_base;
            let q1 = q_base.add(dim);
            let q2 = q_base.add(2 * dim);
            let qn0 = query_norms[0];
            let qn1 = query_norms[1];
            let qn2 = query_norms[2];
            let mut m0 = min_keys[0];
            let mut m1 = min_keys[1];
            let mut m2 = min_keys[2];
            for vi in 0..tile_nd {
                let v0 = v_base.add(vi * dim);
                let mut yy = _mm512_setzero_ps();
                let mut a0 = _mm512_setzero_ps();
                let mut a1 = _mm512_setzero_ps();
                let mut a2 = _mm512_setzero_ps();
                let mut k = 0usize;
                while k < unrolled {
                    let vv = _mm512_loadu_ps(v0.add(k));
                    yy = _mm512_fmadd_ps(vv, vv, yy);
                    a0 = _mm512_fmadd_ps(_mm512_loadu_ps(q0.add(k)), vv, a0);
                    a1 = _mm512_fmadd_ps(_mm512_loadu_ps(q1.add(k)), vv, a1);
                    a2 = _mm512_fmadd_ps(_mm512_loadu_ps(q2.add(k)), vv, a2);
                    k += 16;
                }
                let mut y_sq = _mm512_reduce_add_ps(yy);
                let mut s0 = _mm512_reduce_add_ps(a0);
                let mut s1 = _mm512_reduce_add_ps(a1);
                let mut s2 = _mm512_reduce_add_ps(a2);
                for t in unrolled..dim {
                    let vt = *v0.add(t);
                    y_sq += vt * vt;
                    s0 += *q0.add(t) * vt;
                    s1 += *q1.add(t) * vt;
                    s2 += *q2.add(t) * vt;
                }
                let vn = y_sq.sqrt();
                if !cosine_f32_norm_in_range(vn * vn, dim) {
                    return false;
                }
                m0 = m0.min(f32_to_total_key(1.0 - s0 / qn0 / vn));
                m1 = m1.min(f32_to_total_key(1.0 - s1 / qn1 / vn));
                m2 = m2.min(f32_to_total_key(1.0 - s2 / qn2 / vn));
            }
            min_keys[0] = m0;
            min_keys[1] = m1;
            min_keys[2] = m2;
            return true;
        } else {
            // Callers validate `nq >= 2` before entering `avx512_f32_tile`.
            unreachable!("avx512_f32_tile requires nq >= 2");
        }

        let mut qi = 4usize;
        while qi + 4 <= nq {
            let q0 = q_base.add(qi * dim);
            let q1 = q_base.add((qi + 1) * dim);
            let q2 = q_base.add((qi + 2) * dim);
            let q3 = q_base.add((qi + 3) * dim);
            let qn0 = _mm_set1_ps(query_norms[qi]);
            let qn1 = _mm_set1_ps(query_norms[qi + 1]);
            let qn2 = _mm_set1_ps(query_norms[qi + 2]);
            let qn3 = _mm_set1_ps(query_norms[qi + 3]);

            let mut mk0 = _mm_set1_epi32(min_keys[qi]);
            let mut mk1 = _mm_set1_epi32(min_keys[qi + 1]);
            let mut mk2 = _mm_set1_epi32(min_keys[qi + 2]);
            let mut mk3 = _mm_set1_epi32(min_keys[qi + 3]);

            let mut vi = 0usize;
            while vi + 4 <= tile_nd {
                let v0 = v_base.add(vi * dim);
                let v1 = v_base.add((vi + 1) * dim);
                let v2 = v_base.add((vi + 2) * dim);
                let v3 = v_base.add((vi + 3) * dim);

                let mut a00 = _mm512_setzero_ps();
                let mut a01 = _mm512_setzero_ps();
                let mut a02 = _mm512_setzero_ps();
                let mut a03 = _mm512_setzero_ps();
                let mut a10 = _mm512_setzero_ps();
                let mut a11 = _mm512_setzero_ps();
                let mut a12 = _mm512_setzero_ps();
                let mut a13 = _mm512_setzero_ps();
                let mut a20 = _mm512_setzero_ps();
                let mut a21 = _mm512_setzero_ps();
                let mut a22 = _mm512_setzero_ps();
                let mut a23 = _mm512_setzero_ps();
                let mut a30 = _mm512_setzero_ps();
                let mut a31 = _mm512_setzero_ps();
                let mut a32 = _mm512_setzero_ps();
                let mut a33 = _mm512_setzero_ps();

                let mut k = 0usize;
                while k < unrolled {
                    let qv0 = _mm512_loadu_ps(q0.add(k));
                    let qv1 = _mm512_loadu_ps(q1.add(k));
                    let qv2 = _mm512_loadu_ps(q2.add(k));
                    let qv3 = _mm512_loadu_ps(q3.add(k));

                    let vv0 = _mm512_loadu_ps(v0.add(k));
                    a00 = _mm512_fmadd_ps(qv0, vv0, a00);
                    a10 = _mm512_fmadd_ps(qv1, vv0, a10);
                    a20 = _mm512_fmadd_ps(qv2, vv0, a20);
                    a30 = _mm512_fmadd_ps(qv3, vv0, a30);

                    let vv1 = _mm512_loadu_ps(v1.add(k));
                    a01 = _mm512_fmadd_ps(qv0, vv1, a01);
                    a11 = _mm512_fmadd_ps(qv1, vv1, a11);
                    a21 = _mm512_fmadd_ps(qv2, vv1, a21);
                    a31 = _mm512_fmadd_ps(qv3, vv1, a31);

                    let vv2 = _mm512_loadu_ps(v2.add(k));
                    a02 = _mm512_fmadd_ps(qv0, vv2, a02);
                    a12 = _mm512_fmadd_ps(qv1, vv2, a12);
                    a22 = _mm512_fmadd_ps(qv2, vv2, a22);
                    a32 = _mm512_fmadd_ps(qv3, vv2, a32);

                    let vv3 = _mm512_loadu_ps(v3.add(k));
                    a03 = _mm512_fmadd_ps(qv0, vv3, a03);
                    a13 = _mm512_fmadd_ps(qv1, vv3, a13);
                    a23 = _mm512_fmadd_ps(qv2, vv3, a23);
                    a33 = _mm512_fmadd_ps(qv3, vv3, a33);

                    k += 16;
                }

                let vn = _mm_loadu_ps(doc_norms.as_ptr().add(vi));
                let s0 = hsum4_512_ps_exact(a00, a01, a02, a03);
                let s1 = hsum4_512_ps_exact(a10, a11, a12, a13);
                let s2 = hsum4_512_ps_exact(a20, a21, a22, a23);
                let s3 = hsum4_512_ps_exact(a30, a31, a32, a33);

                if unrolled == dim {
                    let d0 = _mm_sub_ps(ones, _mm_div_ps(_mm_div_ps(s0, qn0), vn));
                    let d1 = _mm_sub_ps(ones, _mm_div_ps(_mm_div_ps(s1, qn1), vn));
                    let d2 = _mm_sub_ps(ones, _mm_div_ps(_mm_div_ps(s2, qn2), vn));
                    let d3 = _mm_sub_ps(ones, _mm_div_ps(_mm_div_ps(s3, qn3), vn));
                    mk0 = _mm_min_epi32(mk0, f32x4_to_total_key(d0));
                    mk1 = _mm_min_epi32(mk1, f32x4_to_total_key(d1));
                    mk2 = _mm_min_epi32(mk2, f32x4_to_total_key(d2));
                    mk3 = _mm_min_epi32(mk3, f32x4_to_total_key(d3));
                } else {
                    let mut t = [[0.0f32; 4]; 4];
                    _mm_storeu_ps(t[0].as_mut_ptr(), s0);
                    _mm_storeu_ps(t[1].as_mut_ptr(), s1);
                    _mm_storeu_ps(t[2].as_mut_ptr(), s2);
                    _mm_storeu_ps(t[3].as_mut_ptr(), s3);
                    for idx in unrolled..dim {
                        let qs = [*q0.add(idx), *q1.add(idx), *q2.add(idx), *q3.add(idx)];
                        let vs = [*v0.add(idx), *v1.add(idx), *v2.add(idx), *v3.add(idx)];
                        for r in 0..4 {
                            for c in 0..4 {
                                t[r][c] += qs[r] * vs[c];
                            }
                        }
                    }
                    let d0 = _mm_sub_ps(
                        ones,
                        _mm_div_ps(_mm_div_ps(_mm_loadu_ps(t[0].as_ptr()), qn0), vn),
                    );
                    let d1 = _mm_sub_ps(
                        ones,
                        _mm_div_ps(_mm_div_ps(_mm_loadu_ps(t[1].as_ptr()), qn1), vn),
                    );
                    let d2 = _mm_sub_ps(
                        ones,
                        _mm_div_ps(_mm_div_ps(_mm_loadu_ps(t[2].as_ptr()), qn2), vn),
                    );
                    let d3 = _mm_sub_ps(
                        ones,
                        _mm_div_ps(_mm_div_ps(_mm_loadu_ps(t[3].as_ptr()), qn3), vn),
                    );
                    mk0 = _mm_min_epi32(mk0, f32x4_to_total_key(d0));
                    mk1 = _mm_min_epi32(mk1, f32x4_to_total_key(d1));
                    mk2 = _mm_min_epi32(mk2, f32x4_to_total_key(d2));
                    mk3 = _mm_min_epi32(mk3, f32x4_to_total_key(d3));
                }
                vi += 4;
            }

            let mut m0 = hmin_i32x4(mk0);
            let mut m1 = hmin_i32x4(mk1);
            let mut m2 = hmin_i32x4(mk2);
            let mut m3 = hmin_i32x4(mk3);

            while vi < tile_nd {
                let v0 = v_base.add(vi * dim);
                let mut a0 = _mm512_setzero_ps();
                let mut a1 = _mm512_setzero_ps();
                let mut a2 = _mm512_setzero_ps();
                let mut a3 = _mm512_setzero_ps();
                let mut k = 0usize;
                while k < unrolled {
                    let vv = _mm512_loadu_ps(v0.add(k));
                    a0 = _mm512_fmadd_ps(_mm512_loadu_ps(q0.add(k)), vv, a0);
                    a1 = _mm512_fmadd_ps(_mm512_loadu_ps(q1.add(k)), vv, a1);
                    a2 = _mm512_fmadd_ps(_mm512_loadu_ps(q2.add(k)), vv, a2);
                    a3 = _mm512_fmadd_ps(_mm512_loadu_ps(q3.add(k)), vv, a3);
                    k += 16;
                }
                let mut s = [0.0f32; 4];
                _mm_storeu_ps(s.as_mut_ptr(), hsum4_512_ps_exact(a0, a1, a2, a3));
                for t in unrolled..dim {
                    let vt = *v0.add(t);
                    s[0] += *q0.add(t) * vt;
                    s[1] += *q1.add(t) * vt;
                    s[2] += *q2.add(t) * vt;
                    s[3] += *q3.add(t) * vt;
                }
                let vn = doc_norms[vi];
                m0 = m0.min(f32_to_total_key(1.0 - s[0] / query_norms[qi] / vn));
                m1 = m1.min(f32_to_total_key(1.0 - s[1] / query_norms[qi + 1] / vn));
                m2 = m2.min(f32_to_total_key(1.0 - s[2] / query_norms[qi + 2] / vn));
                m3 = m3.min(f32_to_total_key(1.0 - s[3] / query_norms[qi + 3] / vn));
                vi += 1;
            }
            min_keys[qi] = m0;
            min_keys[qi + 1] = m1;
            min_keys[qi + 2] = m2;
            min_keys[qi + 3] = m3;
            qi += 4;
        }

        while qi < nq {
            let q0 = q_base.add(qi * dim);
            let qn0 = query_norms[qi];
            let mut m0 = min_keys[qi];
            for (vi, &vn) in doc_norms.iter().take(tile_nd).enumerate() {
                let v0 = v_base.add(vi * dim);
                let mut a0 = _mm512_setzero_ps();
                let mut k = 0usize;
                while k < unrolled {
                    a0 =
                        _mm512_fmadd_ps(_mm512_loadu_ps(q0.add(k)), _mm512_loadu_ps(v0.add(k)), a0);
                    k += 16;
                }
                let mut s0 = _mm512_reduce_add_ps(a0);
                for t in unrolled..dim {
                    s0 += *q0.add(t) * *v0.add(t);
                }
                m0 = m0.min(f32_to_total_key(1.0 - s0 / qn0 / vn));
            }
            min_keys[qi] = m0;
            qi += 1;
        }
        true
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) MULTIVEC_COSINE_F32_AVX512: MultivecRowKernel<f32>)]
        pub(super) fn multivec_cosine_f32_avx512(
            query: &[f32],
            query_norms: &[f32],
            row_vals: &[f32],
            dim: usize,
            min_keys_scratch: &mut Vec<i32>,
        ) -> f32 {
            let (nq, nd) = validate_multivec_row_shape(query, query_norms, row_vals, dim);
            if nq <= 1 || nd == 0 || !query_norms.iter().copied().all(|norm| cosine_f32_norm_in_range(norm * norm, dim)) {
                return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, v| {
                    cosine_x86::cosine_f32_avx512(q, qn, v)
                });
            }
            let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
            let min_keys = init_min_keys(nq, &mut stack_keys, min_keys_scratch);

            for tile_start in (0..nd).step_by(DOC_TILE) {
                let tile_end = (tile_start + DOC_TILE).min(nd);
                let tile_vals = &row_vals[tile_start * dim..tile_end * dim];
                // SAFETY: AVX-512F is enabled by `target_kernel!`, and `query`
                // and `tile_vals` have lengths `nq * dim` and `tile_nd * dim`.
                let ok = unsafe { avx512_f32_tile(query, query_norms, tile_vals, dim, min_keys) };
                if !ok {
                    return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, v| {
                        cosine_x86::cosine_f32_avx512(q, qn, v)
                    });
                }
            }
            sum_min_keys(min_keys)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) MULTIVEC_COSINE_F32_AVX_FMA: MultivecRowKernel<f32>)]
        pub(super) fn multivec_cosine_f32_avx_fma(
            query: &[f32],
            query_norms: &[f32],
            row_vals: &[f32],
            dim: usize,
            min_keys_scratch: &mut Vec<i32>,
        ) -> f32 {
            let (nq, nd) = validate_multivec_row_shape(query, query_norms, row_vals, dim);
            if nq <= 1 || nd == 0 || !query_norms.iter().copied().all(|norm| cosine_f32_norm_in_range(norm * norm, dim)) {
                return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                    cosine_x86::cosine_f32_avx_fma(q, qn, y)
                });
            }
            let unrolled16 = (dim / 16) * 16;
            let aligned8 = (dim / 8) * 8;
            let mut doc_norms = [0.0f32; DOC_TILE];
            let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
            let min_keys = init_min_keys(nq, &mut stack_keys, min_keys_scratch);

            for tile_start in (0..nd).step_by(DOC_TILE) {
                let tile_end = (tile_start + DOC_TILE).min(nd);
                let tile_nd = tile_end - tile_start;
                let tile_vals = &row_vals[tile_start * dim..tile_end * dim];

                for vi in 0..tile_nd {
                    let v = &tile_vals[vi * dim..(vi + 1) * dim];
                    let mut y16 = f32x16::zeros();
                    for i in (0..unrolled16).step_by(16) {
                        // SAFETY: `i + 16 <= dim` is in bounds of `v`.
                        let yv = unsafe { f32x16::load_unaligned(v.as_ptr().add(i)) };
                        y16.multiply_add(yv, yv);
                    }
                    let mut y8 = f32x8::zeros();
                    for i in (unrolled16..aligned8).step_by(8) {
                        // SAFETY: `i + 8 <= dim` is in bounds of `v`.
                        let yv = unsafe { f32x8::load_unaligned(v.as_ptr().add(i)) };
                        y8.multiply_add(yv, yv);
                    }
                    let tail_norm = norm_l2_impl::<f32, f32, 16>(&v[aligned8..]);
                    let yn = (y16.reduce_sum() + y8.reduce_sum() + tail_norm.powi(2)).sqrt();
                    if !cosine_f32_norm_in_range(yn * yn, dim) {
                        return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                            cosine_x86::cosine_f32_avx_fma(q, qn, y)
                        });
                    }
                    doc_norms[vi] = yn;
                }

                let mut qi = 0;
                while qi + 2 <= nq {
                    let q0 = &query[qi * dim..(qi + 1) * dim];
                    let q1 = &query[(qi + 1) * dim..(qi + 2) * dim];
                    let qn0 = query_norms[qi];
                    let qn1 = query_norms[qi + 1];
                    let mut mk0 = min_keys[qi];
                    let mut mk1 = min_keys[qi + 1];

                    let mut vi = 0;
                    while vi + 2 <= tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let v1 = &tile_vals[(vi + 1) * dim..(vi + 2) * dim];
                        let mut a00 = f32x16::zeros();
                        let mut a01 = f32x16::zeros();
                        let mut a10 = f32x16::zeros();
                        let mut a11 = f32x16::zeros();
                        for i in (0..unrolled16).step_by(16) {
                            // SAFETY: `i + 16 <= dim` is in bounds of all slices.
                            unsafe {
                                let qv0 = f32x16::load_unaligned(q0.as_ptr().add(i));
                                let qv1 = f32x16::load_unaligned(q1.as_ptr().add(i));
                                let vv0 = f32x16::load_unaligned(v0.as_ptr().add(i));
                                let vv1 = f32x16::load_unaligned(v1.as_ptr().add(i));
                                a00.multiply_add(qv0, vv0);
                                a01.multiply_add(qv0, vv1);
                                a10.multiply_add(qv1, vv0);
                                a11.multiply_add(qv1, vv1);
                            }
                        }
                        let mut b00 = f32x8::zeros();
                        let mut b01 = f32x8::zeros();
                        let mut b10 = f32x8::zeros();
                        let mut b11 = f32x8::zeros();
                        for i in (unrolled16..aligned8).step_by(8) {
                            // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                            unsafe {
                                let qv0 = f32x8::load_unaligned(q0.as_ptr().add(i));
                                let qv1 = f32x8::load_unaligned(q1.as_ptr().add(i));
                                let vv0 = f32x8::load_unaligned(v0.as_ptr().add(i));
                                let vv1 = f32x8::load_unaligned(v1.as_ptr().add(i));
                                b00.multiply_add(qv0, vv0);
                                b01.multiply_add(qv0, vv1);
                                b10.multiply_add(qv1, vv0);
                                b11.multiply_add(qv1, vv1);
                            }
                        }
                        let xy00 = a00.reduce_sum() + b00.reduce_sum() + dot(&q0[aligned8..], &v0[aligned8..]);
                        let xy01 = a01.reduce_sum() + b01.reduce_sum() + dot(&q0[aligned8..], &v1[aligned8..]);
                        let xy10 = a10.reduce_sum() + b10.reduce_sum() + dot(&q1[aligned8..], &v0[aligned8..]);
                        let xy11 = a11.reduce_sum() + b11.reduce_sum() + dot(&q1[aligned8..], &v1[aligned8..]);
                        let vn0 = doc_norms[vi];
                        let vn1 = doc_norms[vi + 1];
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy00 / qn0 / vn0));
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy01 / qn0 / vn1));
                        mk1 = mk1.min(f32_to_total_key(1.0 - xy10 / qn1 / vn0));
                        mk1 = mk1.min(f32_to_total_key(1.0 - xy11 / qn1 / vn1));
                        vi += 2;
                    }
                    while vi < tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let vn0 = doc_norms[vi];
                        let mut a0 = f32x16::zeros();
                        let mut a1 = f32x16::zeros();
                        for i in (0..unrolled16).step_by(16) {
                            // SAFETY: `i + 16 <= dim` is in bounds of all slices.
                            unsafe {
                                let vv0 = f32x16::load_unaligned(v0.as_ptr().add(i));
                                a0.multiply_add(f32x16::load_unaligned(q0.as_ptr().add(i)), vv0);
                                a1.multiply_add(f32x16::load_unaligned(q1.as_ptr().add(i)), vv0);
                            }
                        }
                        let mut b0 = f32x8::zeros();
                        let mut b1 = f32x8::zeros();
                        for i in (unrolled16..aligned8).step_by(8) {
                            // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                            unsafe {
                                let vv0 = f32x8::load_unaligned(v0.as_ptr().add(i));
                                b0.multiply_add(f32x8::load_unaligned(q0.as_ptr().add(i)), vv0);
                                b1.multiply_add(f32x8::load_unaligned(q1.as_ptr().add(i)), vv0);
                            }
                        }
                        let xy0 = a0.reduce_sum() + b0.reduce_sum() + dot(&q0[aligned8..], &v0[aligned8..]);
                        let xy1 = a1.reduce_sum() + b1.reduce_sum() + dot(&q1[aligned8..], &v0[aligned8..]);
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / vn0));
                        mk1 = mk1.min(f32_to_total_key(1.0 - xy1 / qn1 / vn0));
                        vi += 1;
                    }
                    min_keys[qi] = mk0;
                    min_keys[qi + 1] = mk1;
                    qi += 2;
                }
                while qi < nq {
                    let q0 = &query[qi * dim..(qi + 1) * dim];
                    let qn0 = query_norms[qi];
                    let mut mk0 = min_keys[qi];
                    for vi in 0..tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let mut a0 = f32x16::zeros();
                        for i in (0..unrolled16).step_by(16) {
                            // SAFETY: `i + 16 <= dim` is in bounds of both slices.
                            unsafe {
                                a0.multiply_add(
                                    f32x16::load_unaligned(q0.as_ptr().add(i)),
                                    f32x16::load_unaligned(v0.as_ptr().add(i)),
                                );
                            }
                        }
                        let mut b0 = f32x8::zeros();
                        for i in (unrolled16..aligned8).step_by(8) {
                            // SAFETY: `i + 8 <= dim` is in bounds of both slices.
                            unsafe {
                                b0.multiply_add(
                                    f32x8::load_unaligned(q0.as_ptr().add(i)),
                                    f32x8::load_unaligned(v0.as_ptr().add(i)),
                                );
                            }
                        }
                        let xy0 = a0.reduce_sum() + b0.reduce_sum() + dot(&q0[aligned8..], &v0[aligned8..]);
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / doc_norms[vi]));
                    }
                    min_keys[qi] = mk0;
                    qi += 1;
                }
            }
            sum_min_keys(min_keys)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) MULTIVEC_COSINE_F32_AVX: MultivecRowKernel<f32>)]
        pub(super) fn multivec_cosine_f32_avx(
            query: &[f32],
            query_norms: &[f32],
            row_vals: &[f32],
            dim: usize,
            min_keys_scratch: &mut Vec<i32>,
        ) -> f32 {
            let (nq, nd) = validate_multivec_row_shape(query, query_norms, row_vals, dim);
            if nq <= 1 || nd == 0 || !query_norms.iter().copied().all(|norm| cosine_f32_norm_in_range(norm * norm, dim)) {
                return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                    cosine_x86::cosine_f32_avx(q, qn, y)
                });
            }
            let aligned8 = (dim / 8) * 8;
            let mut doc_norms = [0.0f32; DOC_TILE];
            let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
            let min_keys = init_min_keys(nq, &mut stack_keys, min_keys_scratch);

            for tile_start in (0..nd).step_by(DOC_TILE) {
                let tile_end = (tile_start + DOC_TILE).min(nd);
                let tile_nd = tile_end - tile_start;
                let tile_vals = &row_vals[tile_start * dim..tile_end * dim];

                for vi in 0..tile_nd {
                    let v = &tile_vals[vi * dim..(vi + 1) * dim];
                    let mut yy = _mm256_setzero_ps();
                    for i in (0..aligned8).step_by(8) {
                        // SAFETY: `i + 8 <= dim` is in bounds of `v`.
                        let yv = unsafe { _mm256_loadu_ps(v.as_ptr().add(i)) };
                        yy = _mm256_add_ps(yy, _mm256_mul_ps(yv, yv));
                    }
                    // SAFETY: AVX is enabled by `target_kernel!`.
                    let yy_main = unsafe { hsum256_ps(yy) };
                    let tail_norm = norm_l2_impl::<f32, f32, 16>(&v[aligned8..]);
                    let yn = (yy_main + tail_norm.powi(2)).sqrt();
                    if !cosine_f32_norm_in_range(yn * yn, dim) {
                        return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                            cosine_x86::cosine_f32_avx(q, qn, y)
                        });
                    }
                    doc_norms[vi] = yn;
                }

                let mut qi = 0;
                while qi + 2 <= nq {
                    let q0 = &query[qi * dim..(qi + 1) * dim];
                    let q1 = &query[(qi + 1) * dim..(qi + 2) * dim];
                    let qn0 = query_norms[qi];
                    let qn1 = query_norms[qi + 1];
                    let mut mk0 = min_keys[qi];
                    let mut mk1 = min_keys[qi + 1];

                    let mut vi = 0;
                    while vi + 4 <= tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let v1 = &tile_vals[(vi + 1) * dim..(vi + 2) * dim];
                        let v2 = &tile_vals[(vi + 2) * dim..(vi + 3) * dim];
                        let v3 = &tile_vals[(vi + 3) * dim..(vi + 4) * dim];
                        let mut a00 = _mm256_setzero_ps();
                        let mut a01 = _mm256_setzero_ps();
                        let mut a02 = _mm256_setzero_ps();
                        let mut a03 = _mm256_setzero_ps();
                        let mut a10 = _mm256_setzero_ps();
                        let mut a11 = _mm256_setzero_ps();
                        let mut a12 = _mm256_setzero_ps();
                        let mut a13 = _mm256_setzero_ps();
                        for i in (0..aligned8).step_by(8) {
                            // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                            unsafe {
                                let qv0 = _mm256_loadu_ps(q0.as_ptr().add(i));
                                let qv1 = _mm256_loadu_ps(q1.as_ptr().add(i));
                                let vv0 = _mm256_loadu_ps(v0.as_ptr().add(i));
                                a00 = _mm256_add_ps(a00, _mm256_mul_ps(qv0, vv0));
                                a10 = _mm256_add_ps(a10, _mm256_mul_ps(qv1, vv0));
                                let vv1 = _mm256_loadu_ps(v1.as_ptr().add(i));
                                a01 = _mm256_add_ps(a01, _mm256_mul_ps(qv0, vv1));
                                a11 = _mm256_add_ps(a11, _mm256_mul_ps(qv1, vv1));
                                let vv2 = _mm256_loadu_ps(v2.as_ptr().add(i));
                                a02 = _mm256_add_ps(a02, _mm256_mul_ps(qv0, vv2));
                                a12 = _mm256_add_ps(a12, _mm256_mul_ps(qv1, vv2));
                                let vv3 = _mm256_loadu_ps(v3.as_ptr().add(i));
                                a03 = _mm256_add_ps(a03, _mm256_mul_ps(qv0, vv3));
                                a13 = _mm256_add_ps(a13, _mm256_mul_ps(qv1, vv3));
                            }
                        }
                        // SAFETY: AVX is enabled by `target_kernel!`.
                        let (s0, s1) = unsafe {
                            (
                                [
                                    hsum256_ps(a00) + dot(&q0[aligned8..], &v0[aligned8..]),
                                    hsum256_ps(a01) + dot(&q0[aligned8..], &v1[aligned8..]),
                                    hsum256_ps(a02) + dot(&q0[aligned8..], &v2[aligned8..]),
                                    hsum256_ps(a03) + dot(&q0[aligned8..], &v3[aligned8..]),
                                ],
                                [
                                    hsum256_ps(a10) + dot(&q1[aligned8..], &v0[aligned8..]),
                                    hsum256_ps(a11) + dot(&q1[aligned8..], &v1[aligned8..]),
                                    hsum256_ps(a12) + dot(&q1[aligned8..], &v2[aligned8..]),
                                    hsum256_ps(a13) + dot(&q1[aligned8..], &v3[aligned8..]),
                                ],
                            )
                        };
                        for c in 0..4 {
                            let vn = doc_norms[vi + c];
                            mk0 = mk0.min(f32_to_total_key(1.0 - s0[c] / qn0 / vn));
                            mk1 = mk1.min(f32_to_total_key(1.0 - s1[c] / qn1 / vn));
                        }
                        vi += 4;
                    }
                    while vi < tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let vn = doc_norms[vi];
                        let mut a0 = _mm256_setzero_ps();
                        let mut a1 = _mm256_setzero_ps();
                        for i in (0..aligned8).step_by(8) {
                            // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                            unsafe {
                                let vv0 = _mm256_loadu_ps(v0.as_ptr().add(i));
                                a0 = _mm256_add_ps(a0, _mm256_mul_ps(_mm256_loadu_ps(q0.as_ptr().add(i)), vv0));
                                a1 = _mm256_add_ps(a1, _mm256_mul_ps(_mm256_loadu_ps(q1.as_ptr().add(i)), vv0));
                            }
                        }
                        // SAFETY: AVX is enabled by `target_kernel!`.
                        let xy0 = unsafe { hsum256_ps(a0) } + dot(&q0[aligned8..], &v0[aligned8..]);
                        // SAFETY: AVX is enabled for this function by `target_kernel!`.
                        let xy1 = unsafe { hsum256_ps(a1) } + dot(&q1[aligned8..], &v0[aligned8..]);
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / vn));
                        mk1 = mk1.min(f32_to_total_key(1.0 - xy1 / qn1 / vn));
                        vi += 1;
                    }
                    min_keys[qi] = mk0;
                    min_keys[qi + 1] = mk1;
                    qi += 2;
                }
                while qi < nq {
                    let q0 = &query[qi * dim..(qi + 1) * dim];
                    let qn0 = query_norms[qi];
                    let mut mk0 = min_keys[qi];
                    for vi in 0..tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let mut a0 = _mm256_setzero_ps();
                        for i in (0..aligned8).step_by(8) {
                            // SAFETY: `i + 8 <= dim` is in bounds of both slices.
                            unsafe {
                                a0 = _mm256_add_ps(
                                    a0,
                                    _mm256_mul_ps(
                                        _mm256_loadu_ps(q0.as_ptr().add(i)),
                                        _mm256_loadu_ps(v0.as_ptr().add(i)),
                                    ),
                                );
                            }
                        }
                        // SAFETY: AVX is enabled by `target_kernel!`.
                        let xy0 = unsafe { hsum256_ps(a0) } + dot(&q0[aligned8..], &v0[aligned8..]);
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / doc_norms[vi]));
                    }
                    min_keys[qi] = mk0;
                    qi += 1;
                }
            }
            sum_min_keys(min_keys)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) MULTIVEC_COSINE_F64_AVX512: MultivecRowKernel<f64>)]
        pub(super) fn multivec_cosine_f64_avx512(
            query: &[f64],
            query_norms: &[f32],
            row_vals: &[f64],
            dim: usize,
            min_keys_scratch: &mut Vec<i32>,
        ) -> f32 {
            let (nq, nd) = validate_multivec_row_shape(query, query_norms, row_vals, dim);
            if nq <= 1 || nd == 0 || !query_norms.iter().copied().all(is_finite_positive) {
                return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                    cosine_x86::cosine_f64_avx512(q, qn, y)
                });
            }
            let unrolled = (dim / 8) * 8;
            let q_base = query.as_ptr();
            let mut doc_norms = [0.0f32; DOC_TILE];
            let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
            let min_keys = init_min_keys(nq, &mut stack_keys, min_keys_scratch);

            for tile_start in (0..nd).step_by(DOC_TILE) {
                let tile_end = (tile_start + DOC_TILE).min(nd);
                let tile_nd = tile_end - tile_start;
                let tile_vals = &row_vals[tile_start * dim..tile_end * dim];
                let v_base = tile_vals.as_ptr();

                for (vi, dn) in doc_norms.iter_mut().take(tile_nd).enumerate() {
                    // SAFETY: `vi * dim + dim <= tile_vals.len()`.
                    let vp = unsafe { v_base.add(vi * dim) };
                    let mut yy = _mm512_setzero_pd();
                    let mut k = 0usize;
                    while k < unrolled {
                        // SAFETY: `k + 8 <= dim`.
                        let vv = unsafe { _mm512_loadu_pd(vp.add(k)) };
                        yy = _mm512_fmadd_pd(vv, vv, yy);
                        k += 8;
                    }
                    let mut y_sum = _mm512_reduce_add_pd(yy);
                    for i in unrolled..dim {
                        // SAFETY: `i < dim`.
                        let v = unsafe { *vp.add(i) };
                        y_sum += v * v;
                    }
                    let yn = (y_sum as f32).sqrt();
                    if !is_finite_positive(yn) {
                        return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                            cosine_x86::cosine_f64_avx512(q, qn, y)
                        });
                    }
                    *dn = yn;
                }

                let mut qi = 0usize;
                while qi + 4 <= nq {
                    // SAFETY: `(qi + 3) * dim + dim <= query.len()`.
                    let (q0, q1, q2, q3) = unsafe {
                        (
                            q_base.add(qi * dim),
                            q_base.add((qi + 1) * dim),
                            q_base.add((qi + 2) * dim),
                            q_base.add((qi + 3) * dim),
                        )
                    };
                    let qn0 = query_norms[qi];
                    let qn1 = query_norms[qi + 1];
                    let qn2 = query_norms[qi + 2];
                    let qn3 = query_norms[qi + 3];
                    let mut mk0 = min_keys[qi];
                    let mut mk1 = min_keys[qi + 1];
                    let mut mk2 = min_keys[qi + 2];
                    let mut mk3 = min_keys[qi + 3];

                    let mut vi = 0usize;
                    while vi + 4 <= tile_nd {
                        // SAFETY: `(vi + 3) * dim + dim <= tile_vals.len()`.
                        let (v0, v1, v2, v3) = unsafe {
                            (
                                v_base.add(vi * dim),
                                v_base.add((vi + 1) * dim),
                                v_base.add((vi + 2) * dim),
                                v_base.add((vi + 3) * dim),
                            )
                        };
                        let mut a00 = _mm512_setzero_pd();
                        let mut a01 = _mm512_setzero_pd();
                        let mut a02 = _mm512_setzero_pd();
                        let mut a03 = _mm512_setzero_pd();
                        let mut a10 = _mm512_setzero_pd();
                        let mut a11 = _mm512_setzero_pd();
                        let mut a12 = _mm512_setzero_pd();
                        let mut a13 = _mm512_setzero_pd();
                        let mut a20 = _mm512_setzero_pd();
                        let mut a21 = _mm512_setzero_pd();
                        let mut a22 = _mm512_setzero_pd();
                        let mut a23 = _mm512_setzero_pd();
                        let mut a30 = _mm512_setzero_pd();
                        let mut a31 = _mm512_setzero_pd();
                        let mut a32 = _mm512_setzero_pd();
                        let mut a33 = _mm512_setzero_pd();

                        let mut k = 0usize;
                        while k < unrolled {
                            // SAFETY: `k + 8 <= dim` for all 8 vector pointers.
                            unsafe {
                                let qv0 = _mm512_loadu_pd(q0.add(k));
                                let qv1 = _mm512_loadu_pd(q1.add(k));
                                let qv2 = _mm512_loadu_pd(q2.add(k));
                                let qv3 = _mm512_loadu_pd(q3.add(k));

                                let vv0 = _mm512_loadu_pd(v0.add(k));
                                a00 = _mm512_fmadd_pd(qv0, vv0, a00);
                                a10 = _mm512_fmadd_pd(qv1, vv0, a10);
                                a20 = _mm512_fmadd_pd(qv2, vv0, a20);
                                a30 = _mm512_fmadd_pd(qv3, vv0, a30);

                                let vv1 = _mm512_loadu_pd(v1.add(k));
                                a01 = _mm512_fmadd_pd(qv0, vv1, a01);
                                a11 = _mm512_fmadd_pd(qv1, vv1, a11);
                                a21 = _mm512_fmadd_pd(qv2, vv1, a21);
                                a31 = _mm512_fmadd_pd(qv3, vv1, a31);

                                let vv2 = _mm512_loadu_pd(v2.add(k));
                                a02 = _mm512_fmadd_pd(qv0, vv2, a02);
                                a12 = _mm512_fmadd_pd(qv1, vv2, a12);
                                a22 = _mm512_fmadd_pd(qv2, vv2, a22);
                                a32 = _mm512_fmadd_pd(qv3, vv2, a32);

                                let vv3 = _mm512_loadu_pd(v3.add(k));
                                a03 = _mm512_fmadd_pd(qv0, vv3, a03);
                                a13 = _mm512_fmadd_pd(qv1, vv3, a13);
                                a23 = _mm512_fmadd_pd(qv2, vv3, a23);
                                a33 = _mm512_fmadd_pd(qv3, vv3, a33);
                            }
                            k += 8;
                        }
                        let mut dots = [
                            [
                                _mm512_reduce_add_pd(a00),
                                _mm512_reduce_add_pd(a01),
                                _mm512_reduce_add_pd(a02),
                                _mm512_reduce_add_pd(a03),
                            ],
                            [
                                _mm512_reduce_add_pd(a10),
                                _mm512_reduce_add_pd(a11),
                                _mm512_reduce_add_pd(a12),
                                _mm512_reduce_add_pd(a13),
                            ],
                            [
                                _mm512_reduce_add_pd(a20),
                                _mm512_reduce_add_pd(a21),
                                _mm512_reduce_add_pd(a22),
                                _mm512_reduce_add_pd(a23),
                            ],
                            [
                                _mm512_reduce_add_pd(a30),
                                _mm512_reduce_add_pd(a31),
                                _mm512_reduce_add_pd(a32),
                                _mm512_reduce_add_pd(a33),
                            ],
                        ];
                        for idx in unrolled..dim {
                            // SAFETY: `idx < dim`.
                            let (qs, vs) = unsafe {
                                (
                                    [*q0.add(idx), *q1.add(idx), *q2.add(idx), *q3.add(idx)],
                                    [*v0.add(idx), *v1.add(idx), *v2.add(idx), *v3.add(idx)],
                                )
                            };
                            for r in 0..4 {
                                for c in 0..4 {
                                    dots[r][c] += qs[r] * vs[c];
                                }
                            }
                        }
                        for c in 0..4 {
                            let vn = doc_norms[vi + c];
                            mk0 = mk0.min(f32_to_total_key(1.0 - (dots[0][c] as f32) / qn0 / vn));
                            mk1 = mk1.min(f32_to_total_key(1.0 - (dots[1][c] as f32) / qn1 / vn));
                            mk2 = mk2.min(f32_to_total_key(1.0 - (dots[2][c] as f32) / qn2 / vn));
                            mk3 = mk3.min(f32_to_total_key(1.0 - (dots[3][c] as f32) / qn3 / vn));
                        }
                        vi += 4;
                    }
                    while vi < tile_nd {
                        // SAFETY: `vi * dim + dim <= tile_vals.len()`.
                        let v0 = unsafe { v_base.add(vi * dim) };
                        let vn = doc_norms[vi];
                        for (qp, qn, mp) in [
                            (q0, qn0, &mut mk0),
                            (q1, qn1, &mut mk1),
                            (q2, qn2, &mut mk2),
                            (q3, qn3, &mut mk3),
                        ] {
                            let mut a = _mm512_setzero_pd();
                            let mut k = 0usize;
                            while k < unrolled {
                                // SAFETY: `k + 8 <= dim`.
                                unsafe {
                                    a = _mm512_fmadd_pd(
                                        _mm512_loadu_pd(qp.add(k)),
                                        _mm512_loadu_pd(v0.add(k)),
                                        a,
                                    );
                                }
                                k += 8;
                            }
                            let mut s = _mm512_reduce_add_pd(a);
                            for idx in unrolled..dim {
                                // SAFETY: `idx < dim`.
                                s += unsafe { *qp.add(idx) * *v0.add(idx) };
                            }
                            *mp = (*mp).min(f32_to_total_key(1.0 - (s as f32) / qn / vn));
                        }
                        vi += 1;
                    }
                    min_keys[qi] = mk0;
                    min_keys[qi + 1] = mk1;
                    min_keys[qi + 2] = mk2;
                    min_keys[qi + 3] = mk3;
                    qi += 4;
                }
                while qi < nq {
                    // SAFETY: `qi * dim + dim <= query.len()`.
                    let q0 = unsafe { q_base.add(qi * dim) };
                    let qn0 = query_norms[qi];
                    let mut mk0 = min_keys[qi];
                    for (vi, &vn) in doc_norms.iter().take(tile_nd).enumerate() {
                        // SAFETY: `vi * dim + dim <= tile_vals.len()`.
                        let v0 = unsafe { v_base.add(vi * dim) };
                        let mut a = _mm512_setzero_pd();
                        let mut k = 0usize;
                        while k < unrolled {
                            // SAFETY: `k + 8 <= dim`.
                            unsafe {
                                a = _mm512_fmadd_pd(
                                    _mm512_loadu_pd(q0.add(k)),
                                    _mm512_loadu_pd(v0.add(k)),
                                    a,
                                );
                            }
                            k += 8;
                        }
                        let mut s = _mm512_reduce_add_pd(a);
                        for idx in unrolled..dim {
                            // SAFETY: `idx < dim`.
                            s += unsafe { *q0.add(idx) * *v0.add(idx) };
                        }
                        mk0 = mk0.min(f32_to_total_key(1.0 - (s as f32) / qn0 / vn));
                    }
                    min_keys[qi] = mk0;
                    qi += 1;
                }
            }
            sum_min_keys(min_keys)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) MULTIVEC_COSINE_F64_AVX_FMA: MultivecRowKernel<f64>)]
        pub(super) fn multivec_cosine_f64_avx_fma(
            query: &[f64],
            query_norms: &[f32],
            row_vals: &[f64],
            dim: usize,
            min_keys_scratch: &mut Vec<i32>,
        ) -> f32 {
            let (nq, nd) = validate_multivec_row_shape(query, query_norms, row_vals, dim);
            if nq <= 1 || nd == 0 || !query_norms.iter().copied().all(is_finite_positive) {
                return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                    cosine_x86::cosine_f64_avx_fma(q, qn, y)
                });
            }
            let unrolled8 = (dim / 8) * 8;
            let aligned4 = (dim / 4) * 4;
            let mut doc_norms = [0.0f32; DOC_TILE];
            let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
            let min_keys = init_min_keys(nq, &mut stack_keys, min_keys_scratch);

            for tile_start in (0..nd).step_by(DOC_TILE) {
                let tile_end = (tile_start + DOC_TILE).min(nd);
                let tile_nd = tile_end - tile_start;
                let tile_vals = &row_vals[tile_start * dim..tile_end * dim];

                for vi in 0..tile_nd {
                    let v = &tile_vals[vi * dim..(vi + 1) * dim];
                    let mut y8 = f64x8::zeros();
                    for i in (0..unrolled8).step_by(8) {
                        // SAFETY: `i + 8 <= dim` is in bounds of `v`.
                        let yv = unsafe { f64x8::load_unaligned(v.as_ptr().add(i)) };
                        y8.multiply_add(yv, yv);
                    }
                    let mut y4 = f64x4::zeros();
                    for i in (unrolled8..aligned4).step_by(4) {
                        // SAFETY: `i + 4 <= dim` is in bounds of `v`.
                        let yv = unsafe { f64x4::load_unaligned(v.as_ptr().add(i)) };
                        y4.multiply_add(yv, yv);
                    }
                    let tail_y: f64 = v[aligned4..].iter().map(|&x| x * x).sum();
                    let yn = ((y8.reduce_sum() + y4.reduce_sum() + tail_y) as f32).sqrt();
                    if !is_finite_positive(yn) {
                        return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                            cosine_x86::cosine_f64_avx_fma(q, qn, y)
                        });
                    }
                    doc_norms[vi] = yn;
                }

                let mut qi = 0;
                while qi + 2 <= nq {
                    let q0 = &query[qi * dim..(qi + 1) * dim];
                    let q1 = &query[(qi + 1) * dim..(qi + 2) * dim];
                    let qn0 = query_norms[qi];
                    let qn1 = query_norms[qi + 1];
                    let mut mk0 = min_keys[qi];
                    let mut mk1 = min_keys[qi + 1];

                    let mut vi = 0;
                    while vi + 2 <= tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let v1 = &tile_vals[(vi + 1) * dim..(vi + 2) * dim];
                        let mut a00 = f64x8::zeros();
                        let mut a01 = f64x8::zeros();
                        let mut a10 = f64x8::zeros();
                        let mut a11 = f64x8::zeros();
                        for i in (0..unrolled8).step_by(8) {
                            // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                            unsafe {
                                let qv0 = f64x8::load_unaligned(q0.as_ptr().add(i));
                                let qv1 = f64x8::load_unaligned(q1.as_ptr().add(i));
                                let vv0 = f64x8::load_unaligned(v0.as_ptr().add(i));
                                let vv1 = f64x8::load_unaligned(v1.as_ptr().add(i));
                                a00.multiply_add(qv0, vv0);
                                a01.multiply_add(qv0, vv1);
                                a10.multiply_add(qv1, vv0);
                                a11.multiply_add(qv1, vv1);
                            }
                        }
                        let mut b00 = f64x4::zeros();
                        let mut b01 = f64x4::zeros();
                        let mut b10 = f64x4::zeros();
                        let mut b11 = f64x4::zeros();
                        for i in (unrolled8..aligned4).step_by(4) {
                            // SAFETY: `i + 4 <= dim` is in bounds of all slices.
                            unsafe {
                                let qv0 = f64x4::load_unaligned(q0.as_ptr().add(i));
                                let qv1 = f64x4::load_unaligned(q1.as_ptr().add(i));
                                let vv0 = f64x4::load_unaligned(v0.as_ptr().add(i));
                                let vv1 = f64x4::load_unaligned(v1.as_ptr().add(i));
                                b00.multiply_add(qv0, vv0);
                                b01.multiply_add(qv0, vv1);
                                b10.multiply_add(qv1, vv0);
                                b11.multiply_add(qv1, vv1);
                            }
                        }
                        let tail00: f64 = q0[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                        let tail01: f64 = q0[aligned4..].iter().zip(&v1[aligned4..]).map(|(&a, &b)| a * b).sum();
                        let tail10: f64 = q1[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                        let tail11: f64 = q1[aligned4..].iter().zip(&v1[aligned4..]).map(|(&a, &b)| a * b).sum();
                        let xy00 = (a00.reduce_sum() + b00.reduce_sum() + tail00) as f32;
                        let xy01 = (a01.reduce_sum() + b01.reduce_sum() + tail01) as f32;
                        let xy10 = (a10.reduce_sum() + b10.reduce_sum() + tail10) as f32;
                        let xy11 = (a11.reduce_sum() + b11.reduce_sum() + tail11) as f32;
                        let vn0 = doc_norms[vi];
                        let vn1 = doc_norms[vi + 1];
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy00 / qn0 / vn0));
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy01 / qn0 / vn1));
                        mk1 = mk1.min(f32_to_total_key(1.0 - xy10 / qn1 / vn0));
                        mk1 = mk1.min(f32_to_total_key(1.0 - xy11 / qn1 / vn1));
                        vi += 2;
                    }
                    while vi < tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let vn0 = doc_norms[vi];
                        let mut a0 = f64x8::zeros();
                        let mut a1 = f64x8::zeros();
                        for i in (0..unrolled8).step_by(8) {
                            // SAFETY: `i + 8 <= dim` is in bounds of all slices.
                            unsafe {
                                let vv0 = f64x8::load_unaligned(v0.as_ptr().add(i));
                                a0.multiply_add(f64x8::load_unaligned(q0.as_ptr().add(i)), vv0);
                                a1.multiply_add(f64x8::load_unaligned(q1.as_ptr().add(i)), vv0);
                            }
                        }
                        let mut b0 = f64x4::zeros();
                        let mut b1 = f64x4::zeros();
                        for i in (unrolled8..aligned4).step_by(4) {
                            // SAFETY: `i + 4 <= dim` is in bounds of all slices.
                            unsafe {
                                let vv0 = f64x4::load_unaligned(v0.as_ptr().add(i));
                                b0.multiply_add(f64x4::load_unaligned(q0.as_ptr().add(i)), vv0);
                                b1.multiply_add(f64x4::load_unaligned(q1.as_ptr().add(i)), vv0);
                            }
                        }
                        let tail0: f64 = q0[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                        let tail1: f64 = q1[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                        let xy0 = (a0.reduce_sum() + b0.reduce_sum() + tail0) as f32;
                        let xy1 = (a1.reduce_sum() + b1.reduce_sum() + tail1) as f32;
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / vn0));
                        mk1 = mk1.min(f32_to_total_key(1.0 - xy1 / qn1 / vn0));
                        vi += 1;
                    }
                    min_keys[qi] = mk0;
                    min_keys[qi + 1] = mk1;
                    qi += 2;
                }
                while qi < nq {
                    let q0 = &query[qi * dim..(qi + 1) * dim];
                    let qn0 = query_norms[qi];
                    let mut mk0 = min_keys[qi];
                    for vi in 0..tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let mut a0 = f64x8::zeros();
                        for i in (0..unrolled8).step_by(8) {
                            // SAFETY: `i + 8 <= dim` is in bounds of both slices.
                            unsafe {
                                a0.multiply_add(
                                    f64x8::load_unaligned(q0.as_ptr().add(i)),
                                    f64x8::load_unaligned(v0.as_ptr().add(i)),
                                );
                            }
                        }
                        let mut b0 = f64x4::zeros();
                        for i in (unrolled8..aligned4).step_by(4) {
                            // SAFETY: `i + 4 <= dim` is in bounds of both slices.
                            unsafe {
                                b0.multiply_add(
                                    f64x4::load_unaligned(q0.as_ptr().add(i)),
                                    f64x4::load_unaligned(v0.as_ptr().add(i)),
                                );
                            }
                        }
                        let tail0: f64 = q0[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                        let xy0 = (a0.reduce_sum() + b0.reduce_sum() + tail0) as f32;
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / doc_norms[vi]));
                    }
                    min_keys[qi] = mk0;
                    qi += 1;
                }
            }
            sum_min_keys(min_keys)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) MULTIVEC_COSINE_F64_AVX: MultivecRowKernel<f64>)]
        pub(super) fn multivec_cosine_f64_avx(
            query: &[f64],
            query_norms: &[f32],
            row_vals: &[f64],
            dim: usize,
            min_keys_scratch: &mut Vec<i32>,
        ) -> f32 {
            let (nq, nd) = validate_multivec_row_shape(query, query_norms, row_vals, dim);
            if nq <= 1 || nd == 0 || !query_norms.iter().copied().all(is_finite_positive) {
                return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                    cosine_x86::cosine_f64_avx(q, qn, y)
                });
            }
            let aligned4 = (dim / 4) * 4;
            let mut doc_norms = [0.0f32; DOC_TILE];
            let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
            let min_keys = init_min_keys(nq, &mut stack_keys, min_keys_scratch);

            for tile_start in (0..nd).step_by(DOC_TILE) {
                let tile_end = (tile_start + DOC_TILE).min(nd);
                let tile_nd = tile_end - tile_start;
                let tile_vals = &row_vals[tile_start * dim..tile_end * dim];

                for vi in 0..tile_nd {
                    let v = &tile_vals[vi * dim..(vi + 1) * dim];
                    let mut yy = _mm256_setzero_pd();
                    for i in (0..aligned4).step_by(4) {
                        // SAFETY: `i + 4 <= dim` is in bounds of `v`.
                        let yv = unsafe { _mm256_loadu_pd(v.as_ptr().add(i)) };
                        yy = _mm256_add_pd(yy, _mm256_mul_pd(yv, yv));
                    }
                    // SAFETY: AVX is enabled by `target_kernel!`.
                    let yy_main = unsafe { hsum256_pd(yy) };
                    let tail_y: f64 = v[aligned4..].iter().map(|&x| x * x).sum();
                    let yn = ((yy_main + tail_y) as f32).sqrt();
                    if !is_finite_positive(yn) {
                        return cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, y| {
                            cosine_x86::cosine_f64_avx(q, qn, y)
                        });
                    }
                    doc_norms[vi] = yn;
                }

                let mut qi = 0;
                while qi + 2 <= nq {
                    let q0 = &query[qi * dim..(qi + 1) * dim];
                    let q1 = &query[(qi + 1) * dim..(qi + 2) * dim];
                    let qn0 = query_norms[qi];
                    let qn1 = query_norms[qi + 1];
                    let mut mk0 = min_keys[qi];
                    let mut mk1 = min_keys[qi + 1];

                    let mut vi = 0;
                    while vi + 4 <= tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let v1 = &tile_vals[(vi + 1) * dim..(vi + 2) * dim];
                        let v2 = &tile_vals[(vi + 2) * dim..(vi + 3) * dim];
                        let v3 = &tile_vals[(vi + 3) * dim..(vi + 4) * dim];
                        let mut a00 = _mm256_setzero_pd();
                        let mut a01 = _mm256_setzero_pd();
                        let mut a02 = _mm256_setzero_pd();
                        let mut a03 = _mm256_setzero_pd();
                        let mut a10 = _mm256_setzero_pd();
                        let mut a11 = _mm256_setzero_pd();
                        let mut a12 = _mm256_setzero_pd();
                        let mut a13 = _mm256_setzero_pd();
                        for i in (0..aligned4).step_by(4) {
                            // SAFETY: `i + 4 <= dim` is in bounds of all slices.
                            unsafe {
                                let qv0 = _mm256_loadu_pd(q0.as_ptr().add(i));
                                let qv1 = _mm256_loadu_pd(q1.as_ptr().add(i));
                                let vv0 = _mm256_loadu_pd(v0.as_ptr().add(i));
                                a00 = _mm256_add_pd(a00, _mm256_mul_pd(qv0, vv0));
                                a10 = _mm256_add_pd(a10, _mm256_mul_pd(qv1, vv0));
                                let vv1 = _mm256_loadu_pd(v1.as_ptr().add(i));
                                a01 = _mm256_add_pd(a01, _mm256_mul_pd(qv0, vv1));
                                a11 = _mm256_add_pd(a11, _mm256_mul_pd(qv1, vv1));
                                let vv2 = _mm256_loadu_pd(v2.as_ptr().add(i));
                                a02 = _mm256_add_pd(a02, _mm256_mul_pd(qv0, vv2));
                                a12 = _mm256_add_pd(a12, _mm256_mul_pd(qv1, vv2));
                                let vv3 = _mm256_loadu_pd(v3.as_ptr().add(i));
                                a03 = _mm256_add_pd(a03, _mm256_mul_pd(qv0, vv3));
                                a13 = _mm256_add_pd(a13, _mm256_mul_pd(qv1, vv3));
                            }
                        }
                        let tail = |q: &[f64], v: &[f64]| -> f64 {
                            q[aligned4..].iter().zip(&v[aligned4..]).map(|(&a, &b)| a * b).sum()
                        };
                        // SAFETY: AVX is enabled by `target_kernel!`.
                        let (s0, s1) = unsafe {
                            (
                                [
                                    (hsum256_pd(a00) + tail(q0, v0)) as f32,
                                    (hsum256_pd(a01) + tail(q0, v1)) as f32,
                                    (hsum256_pd(a02) + tail(q0, v2)) as f32,
                                    (hsum256_pd(a03) + tail(q0, v3)) as f32,
                                ],
                                [
                                    (hsum256_pd(a10) + tail(q1, v0)) as f32,
                                    (hsum256_pd(a11) + tail(q1, v1)) as f32,
                                    (hsum256_pd(a12) + tail(q1, v2)) as f32,
                                    (hsum256_pd(a13) + tail(q1, v3)) as f32,
                                ],
                            )
                        };
                        for c in 0..4 {
                            let vn = doc_norms[vi + c];
                            mk0 = mk0.min(f32_to_total_key(1.0 - s0[c] / qn0 / vn));
                            mk1 = mk1.min(f32_to_total_key(1.0 - s1[c] / qn1 / vn));
                        }
                        vi += 4;
                    }
                    while vi < tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let vn = doc_norms[vi];
                        let mut a0 = _mm256_setzero_pd();
                        let mut a1 = _mm256_setzero_pd();
                        for i in (0..aligned4).step_by(4) {
                            // SAFETY: `i + 4 <= dim` is in bounds of all slices.
                            unsafe {
                                let vv0 = _mm256_loadu_pd(v0.as_ptr().add(i));
                                a0 = _mm256_add_pd(a0, _mm256_mul_pd(_mm256_loadu_pd(q0.as_ptr().add(i)), vv0));
                                a1 = _mm256_add_pd(a1, _mm256_mul_pd(_mm256_loadu_pd(q1.as_ptr().add(i)), vv0));
                            }
                        }
                        let t0: f64 = q0[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                        let t1: f64 = q1[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                        // SAFETY: AVX is enabled by `target_kernel!`.
                        let xy0 = (unsafe { hsum256_pd(a0) } + t0) as f32;
                        // SAFETY: AVX is enabled for this function by `target_kernel!`.
                        let xy1 = (unsafe { hsum256_pd(a1) } + t1) as f32;
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / vn));
                        mk1 = mk1.min(f32_to_total_key(1.0 - xy1 / qn1 / vn));
                        vi += 1;
                    }
                    min_keys[qi] = mk0;
                    min_keys[qi + 1] = mk1;
                    qi += 2;
                }
                while qi < nq {
                    let q0 = &query[qi * dim..(qi + 1) * dim];
                    let qn0 = query_norms[qi];
                    let mut mk0 = min_keys[qi];
                    for vi in 0..tile_nd {
                        let v0 = &tile_vals[vi * dim..(vi + 1) * dim];
                        let mut a0 = _mm256_setzero_pd();
                        for i in (0..aligned4).step_by(4) {
                            // SAFETY: `i + 4 <= dim` is in bounds of both slices.
                            unsafe {
                                a0 = _mm256_add_pd(
                                    a0,
                                    _mm256_mul_pd(
                                        _mm256_loadu_pd(q0.as_ptr().add(i)),
                                        _mm256_loadu_pd(v0.as_ptr().add(i)),
                                    ),
                                );
                            }
                        }
                        let t0: f64 = q0[aligned4..].iter().zip(&v0[aligned4..]).map(|(&a, &b)| a * b).sum();
                        // SAFETY: AVX is enabled by `target_kernel!`.
                        let xy0 = (unsafe { hsum256_pd(a0) } + t0) as f32;
                        mk0 = mk0.min(f32_to_total_key(1.0 - xy0 / qn0 / doc_norms[vi]));
                    }
                    min_keys[qi] = mk0;
                    qi += 1;
                }
            }
            sum_min_keys(min_keys)
        }
    }
}

// ---------------------------------------------------------------------------
// Exact 32-lane non-FMA widened kernels for `f16`/`bf16` when the scalar Rust
// `cosine_f16_scalar` / `cosine_bf16_scalar` candidate is active.
// ---------------------------------------------------------------------------

type Half32TileKernel = unsafe fn(&[f32], &[f32], &[f32], &[f32], usize, &mut [i32]);
type Half32NormKernel = unsafe fn(&[f32], usize, &mut [f32]) -> bool;

lance_core::dispatch! {
    static HALF32_TILE: Dispatch<Half32TileKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                half32_x86::HALF32_TILE_AVX512,
                half32_x86::HALF32_TILE_AVX,
                HALF32_TILE_SCALAR,
            ]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[half32_neon::HALF32_TILE_NEON, HALF32_TILE_SCALAR]
        }
        #[cfg(not(any(
            target_arch = "x86_64",
            all(target_arch = "aarch64", target_endian = "little")
        )))]
        {
            &[HALF32_TILE_SCALAR]
        }
    };
}

lance_core::dispatch! {
    static HALF32_NORM: Dispatch<Half32NormKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                half32_x86::HALF32_NORM_AVX512,
                half32_x86::HALF32_NORM_AVX,
                HALF32_NORM_SCALAR,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[HALF32_NORM_SCALAR]
        }
    };
}

#[inline]
fn dot_32lane_nonfma_scalar(x: &[f32], y: &[f32]) -> f32 {
    let (x_chunks, x_rem) = x.as_chunks::<32>();
    let (y_chunks, y_rem) = y.as_chunks::<32>();
    let rem: f32 = x_rem.iter().zip(y_rem).map(|(&a, &b)| a * b).sum();
    let mut sums = [0.0f32; 32];
    for (xc, yc) in x_chunks.iter().zip(y_chunks) {
        for i in 0..32 {
            sums[i] += xc[i] * yc[i];
        }
    }
    rem + sums.iter().copied().sum::<f32>()
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(HALF32_NORM_SCALAR: Half32NormKernel)]
    fn half32_norm_scalar(v_f32: &[f32], dim: usize, out: &mut [f32]) -> bool {
        validate_half32_norm_shape(v_f32, dim, out);
        for (dst, v) in out.iter_mut().zip(v_f32.chunks_exact(dim)) {
            let yn = dot_32lane_nonfma_scalar(v, v).sqrt();
            if !is_finite_positive(yn) {
                return false;
            }
            *dst = yn;
        }
        true
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(HALF32_TILE_SCALAR: Half32TileKernel)]
    fn half32_tile_scalar(
        q_f32: &[f32],
        q_norms: &[f32],
        v_f32: &[f32],
        v_norms: &[f32],
        dim: usize,
        min_keys: &mut [i32],
    ) {
        let _ = validate_half32_tile_shape(q_f32, q_norms, v_f32, v_norms, dim, min_keys);
        for ((q, &qn), mk) in q_f32
            .chunks_exact(dim)
            .zip(q_norms)
            .zip(min_keys.iter_mut())
        {
            let mut m = *mk;
            for (v, &vn) in v_f32.chunks_exact(dim).zip(v_norms) {
                let xy = dot_32lane_nonfma_scalar(q, v);
                let d = 1.0 - xy / (qn * vn);
                m = m.min(f32_to_total_key(d));
            }
            *mk = m;
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod half32_x86 {
    use std::arch::x86_64::*;

    use super::{
        Half32NormKernel, Half32TileKernel, f32_to_total_key, is_finite_positive,
        validate_half32_norm_shape, validate_half32_tile_shape,
    };

    #[inline]
    #[target_feature(enable = "avx512f")]
    unsafe fn fold32_avx512(
        lo: __m512,
        hi: __m512,
        qp: *const f32,
        vp: *const f32,
        chunked: usize,
        dim: usize,
    ) -> f32 {
        let mut rem = 0.0f32;
        for i in chunked..dim {
            rem += *qp.add(i) * *vp.add(i);
        }
        let mut buf = [0.0f32; 32];
        _mm512_storeu_ps(buf.as_mut_ptr(), lo);
        _mm512_storeu_ps(buf.as_mut_ptr().add(16), hi);
        rem + buf.iter().copied().sum::<f32>()
    }

    #[inline]
    #[target_feature(enable = "avx512f")]
    unsafe fn pair32_avx512(qp: *const f32, vp: *const f32, chunked: usize, dim: usize) -> f32 {
        let mut lo = _mm512_setzero_ps();
        let mut hi = _mm512_setzero_ps();
        let mut k = 0usize;
        while k < chunked {
            lo = _mm512_add_ps(
                lo,
                _mm512_mul_ps(_mm512_loadu_ps(qp.add(k)), _mm512_loadu_ps(vp.add(k))),
            );
            hi = _mm512_add_ps(
                hi,
                _mm512_mul_ps(
                    _mm512_loadu_ps(qp.add(k + 16)),
                    _mm512_loadu_ps(vp.add(k + 16)),
                ),
            );
            k += 32;
        }
        fold32_avx512(lo, hi, qp, vp, chunked, dim)
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) HALF32_NORM_AVX512: Half32NormKernel)]
        pub(super) fn half32_norm_avx512(v_f32: &[f32], dim: usize, out: &mut [f32]) -> bool {
            validate_half32_norm_shape(v_f32, dim, out);
            let chunked = (dim / 32) * 32;
            for (dst, v) in out.iter_mut().zip(v_f32.chunks_exact(dim)) {
                // SAFETY: AVX-512F enabled by `target_kernel!`; `v.len() == dim`.
                let yn = unsafe { pair32_avx512(v.as_ptr(), v.as_ptr(), chunked, dim) }.sqrt();
                if !is_finite_positive(yn) {
                    return false;
                }
                *dst = yn;
            }
            true
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) HALF32_TILE_AVX512: Half32TileKernel)]
        pub(super) fn half32_tile_avx512(
            q_f32: &[f32],
            q_norms: &[f32],
            v_f32: &[f32],
            v_norms: &[f32],
            dim: usize,
            min_keys: &mut [i32],
        ) {
            let (nq, nd) =
                validate_half32_tile_shape(q_f32, q_norms, v_f32, v_norms, dim, min_keys);
            let chunked = (dim / 32) * 32;
            let q_base = q_f32.as_ptr();
            let v_base = v_f32.as_ptr();

            let mut qi = 0usize;
            while qi + 4 <= nq {
                // SAFETY: `(qi + 3) * dim + dim <= q_f32.len()`.
                let (q0, q1, q2, q3) = unsafe {
                    (
                        q_base.add(qi * dim),
                        q_base.add((qi + 1) * dim),
                        q_base.add((qi + 2) * dim),
                        q_base.add((qi + 3) * dim),
                    )
                };
                let qn0 = q_norms[qi];
                let qn1 = q_norms[qi + 1];
                let qn2 = q_norms[qi + 2];
                let qn3 = q_norms[qi + 3];
                let mut m0 = min_keys[qi];
                let mut m1 = min_keys[qi + 1];
                let mut m2 = min_keys[qi + 2];
                let mut m3 = min_keys[qi + 3];

                let mut vi = 0usize;
                while vi + 2 <= nd {
                    // SAFETY: `(vi + 1) * dim + dim <= v_f32.len()`.
                    let (v0, v1) = unsafe { (v_base.add(vi * dim), v_base.add((vi + 1) * dim)) };
                    let mut a00_lo = _mm512_setzero_ps();
                    let mut a00_hi = _mm512_setzero_ps();
                    let mut a10_lo = _mm512_setzero_ps();
                    let mut a10_hi = _mm512_setzero_ps();
                    let mut a20_lo = _mm512_setzero_ps();
                    let mut a20_hi = _mm512_setzero_ps();
                    let mut a30_lo = _mm512_setzero_ps();
                    let mut a30_hi = _mm512_setzero_ps();
                    let mut a01_lo = _mm512_setzero_ps();
                    let mut a01_hi = _mm512_setzero_ps();
                    let mut a11_lo = _mm512_setzero_ps();
                    let mut a11_hi = _mm512_setzero_ps();
                    let mut a21_lo = _mm512_setzero_ps();
                    let mut a21_hi = _mm512_setzero_ps();
                    let mut a31_lo = _mm512_setzero_ps();
                    let mut a31_hi = _mm512_setzero_ps();

                    let mut k = 0usize;
                    while k < chunked {
                        // SAFETY: `k + 32 <= dim` for all 6 vector pointers.
                        unsafe {
                            let q0_l = _mm512_loadu_ps(q0.add(k));
                            let q0_h = _mm512_loadu_ps(q0.add(k + 16));
                            let q1_l = _mm512_loadu_ps(q1.add(k));
                            let q1_h = _mm512_loadu_ps(q1.add(k + 16));
                            let q2_l = _mm512_loadu_ps(q2.add(k));
                            let q2_h = _mm512_loadu_ps(q2.add(k + 16));
                            let q3_l = _mm512_loadu_ps(q3.add(k));
                            let q3_h = _mm512_loadu_ps(q3.add(k + 16));

                            let v0_l = _mm512_loadu_ps(v0.add(k));
                            let v0_h = _mm512_loadu_ps(v0.add(k + 16));
                            a00_lo = _mm512_add_ps(a00_lo, _mm512_mul_ps(q0_l, v0_l));
                            a00_hi = _mm512_add_ps(a00_hi, _mm512_mul_ps(q0_h, v0_h));
                            a10_lo = _mm512_add_ps(a10_lo, _mm512_mul_ps(q1_l, v0_l));
                            a10_hi = _mm512_add_ps(a10_hi, _mm512_mul_ps(q1_h, v0_h));
                            a20_lo = _mm512_add_ps(a20_lo, _mm512_mul_ps(q2_l, v0_l));
                            a20_hi = _mm512_add_ps(a20_hi, _mm512_mul_ps(q2_h, v0_h));
                            a30_lo = _mm512_add_ps(a30_lo, _mm512_mul_ps(q3_l, v0_l));
                            a30_hi = _mm512_add_ps(a30_hi, _mm512_mul_ps(q3_h, v0_h));

                            let v1_l = _mm512_loadu_ps(v1.add(k));
                            let v1_h = _mm512_loadu_ps(v1.add(k + 16));
                            a01_lo = _mm512_add_ps(a01_lo, _mm512_mul_ps(q0_l, v1_l));
                            a01_hi = _mm512_add_ps(a01_hi, _mm512_mul_ps(q0_h, v1_h));
                            a11_lo = _mm512_add_ps(a11_lo, _mm512_mul_ps(q1_l, v1_l));
                            a11_hi = _mm512_add_ps(a11_hi, _mm512_mul_ps(q1_h, v1_h));
                            a21_lo = _mm512_add_ps(a21_lo, _mm512_mul_ps(q2_l, v1_l));
                            a21_hi = _mm512_add_ps(a21_hi, _mm512_mul_ps(q2_h, v1_h));
                            a31_lo = _mm512_add_ps(a31_lo, _mm512_mul_ps(q3_l, v1_l));
                            a31_hi = _mm512_add_ps(a31_hi, _mm512_mul_ps(q3_h, v1_h));
                        }
                        k += 32;
                    }
                    let vn0 = v_norms[vi];
                    let vn1 = v_norms[vi + 1];
                    // SAFETY: AVX-512F enabled; pointers valid for `dim` elements.
                    unsafe {
                        m0 = m0.min(f32_to_total_key(1.0 - fold32_avx512(a00_lo, a00_hi, q0, v0, chunked, dim) / (qn0 * vn0)));
                        m0 = m0.min(f32_to_total_key(1.0 - fold32_avx512(a01_lo, a01_hi, q0, v1, chunked, dim) / (qn0 * vn1)));
                        m1 = m1.min(f32_to_total_key(1.0 - fold32_avx512(a10_lo, a10_hi, q1, v0, chunked, dim) / (qn1 * vn0)));
                        m1 = m1.min(f32_to_total_key(1.0 - fold32_avx512(a11_lo, a11_hi, q1, v1, chunked, dim) / (qn1 * vn1)));
                        m2 = m2.min(f32_to_total_key(1.0 - fold32_avx512(a20_lo, a20_hi, q2, v0, chunked, dim) / (qn2 * vn0)));
                        m2 = m2.min(f32_to_total_key(1.0 - fold32_avx512(a21_lo, a21_hi, q2, v1, chunked, dim) / (qn2 * vn1)));
                        m3 = m3.min(f32_to_total_key(1.0 - fold32_avx512(a30_lo, a30_hi, q3, v0, chunked, dim) / (qn3 * vn0)));
                        m3 = m3.min(f32_to_total_key(1.0 - fold32_avx512(a31_lo, a31_hi, q3, v1, chunked, dim) / (qn3 * vn1)));
                    }
                    vi += 2;
                }
                while vi < nd {
                    // SAFETY: `vi * dim + dim <= v_f32.len()`.
                    let v0 = unsafe { v_base.add(vi * dim) };
                    let vn0 = v_norms[vi];
                    // SAFETY: AVX-512F enabled; pointers valid for `dim` elements.
                    unsafe {
                        m0 = m0.min(f32_to_total_key(1.0 - pair32_avx512(q0, v0, chunked, dim) / (qn0 * vn0)));
                        m1 = m1.min(f32_to_total_key(1.0 - pair32_avx512(q1, v0, chunked, dim) / (qn1 * vn0)));
                        m2 = m2.min(f32_to_total_key(1.0 - pair32_avx512(q2, v0, chunked, dim) / (qn2 * vn0)));
                        m3 = m3.min(f32_to_total_key(1.0 - pair32_avx512(q3, v0, chunked, dim) / (qn3 * vn0)));
                    }
                    vi += 1;
                }
                min_keys[qi] = m0;
                min_keys[qi + 1] = m1;
                min_keys[qi + 2] = m2;
                min_keys[qi + 3] = m3;
                qi += 4;
            }
            while qi < nq {
                // SAFETY: `qi * dim + dim <= q_f32.len()`.
                let q0 = unsafe { q_base.add(qi * dim) };
                let qn0 = q_norms[qi];
                let mut m0 = min_keys[qi];
                for (vi, &vn) in v_norms.iter().take(nd).enumerate() {
                    // SAFETY: `vi * dim + dim <= v_f32.len()`.
                    let v0 = unsafe { v_base.add(vi * dim) };
                    // SAFETY: AVX-512F enabled; pointers valid for `dim` elements.
                    let xy = unsafe { pair32_avx512(q0, v0, chunked, dim) };
                    m0 = m0.min(f32_to_total_key(1.0 - xy / (qn0 * vn)));
                }
                min_keys[qi] = m0;
                qi += 1;
            }
        }
    }

    #[inline]
    #[target_feature(enable = "avx")]
    unsafe fn pair32_avx(qp: *const f32, vp: *const f32, chunked: usize, dim: usize) -> f32 {
        let mut s0 = _mm256_setzero_ps();
        let mut s1 = _mm256_setzero_ps();
        let mut s2 = _mm256_setzero_ps();
        let mut s3 = _mm256_setzero_ps();
        let mut k = 0usize;
        while k < chunked {
            s0 = _mm256_add_ps(
                s0,
                _mm256_mul_ps(_mm256_loadu_ps(qp.add(k)), _mm256_loadu_ps(vp.add(k))),
            );
            s1 = _mm256_add_ps(
                s1,
                _mm256_mul_ps(
                    _mm256_loadu_ps(qp.add(k + 8)),
                    _mm256_loadu_ps(vp.add(k + 8)),
                ),
            );
            s2 = _mm256_add_ps(
                s2,
                _mm256_mul_ps(
                    _mm256_loadu_ps(qp.add(k + 16)),
                    _mm256_loadu_ps(vp.add(k + 16)),
                ),
            );
            s3 = _mm256_add_ps(
                s3,
                _mm256_mul_ps(
                    _mm256_loadu_ps(qp.add(k + 24)),
                    _mm256_loadu_ps(vp.add(k + 24)),
                ),
            );
            k += 32;
        }
        let mut rem = 0.0f32;
        for i in chunked..dim {
            rem += *qp.add(i) * *vp.add(i);
        }
        let mut buf = [0.0f32; 32];
        _mm256_storeu_ps(buf.as_mut_ptr(), s0);
        _mm256_storeu_ps(buf.as_mut_ptr().add(8), s1);
        _mm256_storeu_ps(buf.as_mut_ptr().add(16), s2);
        _mm256_storeu_ps(buf.as_mut_ptr().add(24), s3);
        rem + buf.iter().copied().sum::<f32>()
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) HALF32_NORM_AVX: Half32NormKernel)]
        pub(super) fn half32_norm_avx(v_f32: &[f32], dim: usize, out: &mut [f32]) -> bool {
            validate_half32_norm_shape(v_f32, dim, out);
            let chunked = (dim / 32) * 32;
            for (dst, v) in out.iter_mut().zip(v_f32.chunks_exact(dim)) {
                // SAFETY: AVX enabled by `target_kernel!`; `v.len() == dim`.
                let yn = unsafe { pair32_avx(v.as_ptr(), v.as_ptr(), chunked, dim) }.sqrt();
                if !is_finite_positive(yn) {
                    return false;
                }
                *dst = yn;
            }
            true
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) HALF32_TILE_AVX: Half32TileKernel)]
        pub(super) fn half32_tile_avx(
            q_f32: &[f32],
            q_norms: &[f32],
            v_f32: &[f32],
            v_norms: &[f32],
            dim: usize,
            min_keys: &mut [i32],
        ) {
            let (nq, nd) =
                validate_half32_tile_shape(q_f32, q_norms, v_f32, v_norms, dim, min_keys);
            let chunked = (dim / 32) * 32;
            let q_base = q_f32.as_ptr();
            let v_base = v_f32.as_ptr();

            let mut qi = 0usize;
            while qi + 2 <= nq {
                // SAFETY: `(qi + 1) * dim + dim <= q_f32.len()`.
                let (q0, q1) = unsafe { (q_base.add(qi * dim), q_base.add((qi + 1) * dim)) };
                let qn0 = q_norms[qi];
                let qn1 = q_norms[qi + 1];
                let mut m0 = min_keys[qi];
                let mut m1 = min_keys[qi + 1];
                for (vi, &vn) in v_norms.iter().take(nd).enumerate() {
                    // SAFETY: `vi * dim + dim <= v_f32.len()`.
                    let v0 = unsafe { v_base.add(vi * dim) };
                    let mut s00 = _mm256_setzero_ps();
                    let mut s01 = _mm256_setzero_ps();
                    let mut s02 = _mm256_setzero_ps();
                    let mut s03 = _mm256_setzero_ps();
                    let mut s10 = _mm256_setzero_ps();
                    let mut s11 = _mm256_setzero_ps();
                    let mut s12 = _mm256_setzero_ps();
                    let mut s13 = _mm256_setzero_ps();
                    let mut k = 0usize;
                    while k < chunked {
                        // SAFETY: `k + 32 <= dim` for all 3 vector pointers.
                        unsafe {
                            let vv0 = _mm256_loadu_ps(v0.add(k));
                            s00 = _mm256_add_ps(s00, _mm256_mul_ps(_mm256_loadu_ps(q0.add(k)), vv0));
                            s10 = _mm256_add_ps(s10, _mm256_mul_ps(_mm256_loadu_ps(q1.add(k)), vv0));
                            let vv1 = _mm256_loadu_ps(v0.add(k + 8));
                            s01 = _mm256_add_ps(s01, _mm256_mul_ps(_mm256_loadu_ps(q0.add(k + 8)), vv1));
                            s11 = _mm256_add_ps(s11, _mm256_mul_ps(_mm256_loadu_ps(q1.add(k + 8)), vv1));
                            let vv2 = _mm256_loadu_ps(v0.add(k + 16));
                            s02 = _mm256_add_ps(s02, _mm256_mul_ps(_mm256_loadu_ps(q0.add(k + 16)), vv2));
                            s12 = _mm256_add_ps(s12, _mm256_mul_ps(_mm256_loadu_ps(q1.add(k + 16)), vv2));
                            let vv3 = _mm256_loadu_ps(v0.add(k + 24));
                            s03 = _mm256_add_ps(s03, _mm256_mul_ps(_mm256_loadu_ps(q0.add(k + 24)), vv3));
                            s13 = _mm256_add_ps(s13, _mm256_mul_ps(_mm256_loadu_ps(q1.add(k + 24)), vv3));
                        }
                        k += 32;
                    }
                    let mut rem0 = -0.0_f32;
                    let mut rem1 = -0.0_f32;
                    for i in chunked..dim {
                        // SAFETY: `i < dim`.
                        unsafe {
                            let vt = *v0.add(i);
                            rem0 += *q0.add(i) * vt;
                            rem1 += *q1.add(i) * vt;
                        }
                    }
                    let mut b0 = [0.0f32; 32];
                    let mut b1 = [0.0f32; 32];
                    // SAFETY: local 32-float buffers.
                    unsafe {
                        _mm256_storeu_ps(b0.as_mut_ptr(), s00);
                        _mm256_storeu_ps(b0.as_mut_ptr().add(8), s01);
                        _mm256_storeu_ps(b0.as_mut_ptr().add(16), s02);
                        _mm256_storeu_ps(b0.as_mut_ptr().add(24), s03);
                        _mm256_storeu_ps(b1.as_mut_ptr(), s10);
                        _mm256_storeu_ps(b1.as_mut_ptr().add(8), s11);
                        _mm256_storeu_ps(b1.as_mut_ptr().add(16), s12);
                        _mm256_storeu_ps(b1.as_mut_ptr().add(24), s13);
                    }
                    let xy0 = rem0 + b0.iter().copied().sum::<f32>();
                    let xy1 = rem1 + b1.iter().copied().sum::<f32>();
                    m0 = m0.min(f32_to_total_key(1.0 - xy0 / (qn0 * vn)));
                    m1 = m1.min(f32_to_total_key(1.0 - xy1 / (qn1 * vn)));
                }
                min_keys[qi] = m0;
                min_keys[qi + 1] = m1;
                qi += 2;
            }
            while qi < nq {
                // SAFETY: `qi * dim + dim <= q_f32.len()`.
                let q0 = unsafe { q_base.add(qi * dim) };
                let qn0 = q_norms[qi];
                let mut m0 = min_keys[qi];
                for (vi, &vn) in v_norms.iter().take(nd).enumerate() {
                    // SAFETY: `vi * dim + dim <= v_f32.len()`.
                    let v0 = unsafe { v_base.add(vi * dim) };
                    // SAFETY: AVX enabled; pointers valid for `dim` elements.
                    let xy = unsafe { pair32_avx(q0, v0, chunked, dim) };
                    m0 = m0.min(f32_to_total_key(1.0 - xy / (qn0 * vn)));
                }
                min_keys[qi] = m0;
                qi += 1;
            }
        }
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
mod half32_neon {
    use std::arch::aarch64::*;

    use super::{
        Half32TileKernel, dot_32lane_nonfma_scalar, f32_to_total_key, validate_half32_tile_shape,
    };

    /// Folds 16 accumulator lanes (4 chunks × 4 rows) into `sums` in strict
    /// left-to-right IEEE-754 order while interleaving 4 independent query rows
    /// to overlap serial `fadd` latency across rows without reordering any row.
    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn fold16_interleaved4(s: &[[float32x4_t; 4]; 4], sums: &mut [f32; 4]) {
        for accs in s {
            sums[0] += vgetq_lane_f32::<0>(accs[0]);
            sums[1] += vgetq_lane_f32::<0>(accs[1]);
            sums[2] += vgetq_lane_f32::<0>(accs[2]);
            sums[3] += vgetq_lane_f32::<0>(accs[3]);
            sums[0] += vgetq_lane_f32::<1>(accs[0]);
            sums[1] += vgetq_lane_f32::<1>(accs[1]);
            sums[2] += vgetq_lane_f32::<1>(accs[2]);
            sums[3] += vgetq_lane_f32::<1>(accs[3]);
            sums[0] += vgetq_lane_f32::<2>(accs[0]);
            sums[1] += vgetq_lane_f32::<2>(accs[1]);
            sums[2] += vgetq_lane_f32::<2>(accs[2]);
            sums[3] += vgetq_lane_f32::<2>(accs[3]);
            sums[0] += vgetq_lane_f32::<3>(accs[0]);
            sums[1] += vgetq_lane_f32::<3>(accs[1]);
            sums[2] += vgetq_lane_f32::<3>(accs[2]);
            sums[3] += vgetq_lane_f32::<3>(accs[3]);
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(super) HALF32_TILE_NEON: Half32TileKernel)]
        /// Exact non-FMA 32-lane multivector cosine tile for little-endian aarch64.
        ///
        /// Tiles 4 query rows × 1 document vector in two 16-lane passes (`<= 16` live
        /// accumulator `vreg`s, zero register spills across the 32-reg NEON bank),
        /// folding lanes `0..16` into `sums` before running lanes `16..32`. Every
        /// multiply-add uses separate `vmulq_f32` + `vaddq_f32` and initializes
        /// `rems` to `-0.0` (`sums` to `-0.0` when `chunked > 0`, `+0.0` otherwise)
        /// to match `dot_32lane_nonfma_scalar` distance keys bit-for-bit on valid
        /// positive-norm vectors without competing NaN payloads.
        pub(super) fn half32_tile_neon(
            q_f32: &[f32],
            q_norms: &[f32],
            v_f32: &[f32],
            v_norms: &[f32],
            dim: usize,
            min_keys: &mut [i32],
        ) {
            let (nq, n_docs) =
                validate_half32_tile_shape(q_f32, q_norms, v_f32, v_norms, dim, min_keys);
            let chunked = (dim / 32) * 32;
            let q_base = q_f32.as_ptr();
            let v_base = v_f32.as_ptr();

            let mut qi = 0usize;
            while qi + 4 <= nq {
                // SAFETY: `validate_half32_tile_shape` ensured `(qi + 3) * dim + dim <= q_f32.len()`.
                let qs = unsafe {
                    [
                        q_base.add(qi * dim),
                        q_base.add((qi + 1) * dim),
                        q_base.add((qi + 2) * dim),
                        q_base.add((qi + 3) * dim),
                    ]
                };
                let qns = [q_norms[qi], q_norms[qi + 1], q_norms[qi + 2], q_norms[qi + 3]];
                let mut ms = [
                    min_keys[qi],
                    min_keys[qi + 1],
                    min_keys[qi + 2],
                    min_keys[qi + 3],
                ];

                for (vi, &vn0) in v_norms.iter().take(n_docs).enumerate() {
                    // SAFETY: `vi < n_docs`, so `vi * dim + dim <= v_f32.len()`.
                    let v0 = unsafe { v_base.add(vi * dim) };
                    let mut sums = if chunked > 0 {
                        [-0.0_f32; 4]
                    } else {
                        [0.0_f32; 4]
                    };
                    if chunked > 0 {
                        // SAFETY: `k + 32 <= chunked <= dim` for all 5 vector pointers.
                        unsafe {
                            for half_off in [0usize, 16] {
                                let mut s = [[vdupq_n_f32(0.0); 4]; 4];
                                let mut k = 0usize;
                                while k < chunked {
                                    for (j, accs) in s.iter_mut().enumerate() {
                                        let off = k + half_off + j * 4;
                                        let vv = vld1q_f32(v0.add(off));
                                        for (acc, &qp) in accs.iter_mut().zip(&qs) {
                                            *acc = vaddq_f32(
                                                *acc,
                                                vmulq_f32(vld1q_f32(qp.add(off)), vv),
                                            );
                                        }
                                    }
                                    k += 32;
                                }
                                fold16_interleaved4(&s, &mut sums);
                            }
                        }
                    }

                    // Initialize to `-0.0` to match `Iterator::sum::<f32>()` identity.
                    let mut rems = [-0.0_f32; 4];
                    for i in chunked..dim {
                        // SAFETY: `i < dim` for `v0` and all 4 `qs[r]`.
                        unsafe {
                            let vt = *v0.add(i);
                            for r in 0..4 {
                                rems[r] += *qs[r].add(i) * vt;
                            }
                        }
                    }
                    for r in 0..4 {
                        let d = 1.0 - (rems[r] + sums[r]) / (qns[r] * vn0);
                        ms[r] = ms[r].min(f32_to_total_key(d));
                    }
                }

                min_keys[qi] = ms[0];
                min_keys[qi + 1] = ms[1];
                min_keys[qi + 2] = ms[2];
                min_keys[qi + 3] = ms[3];
                qi += 4;
            }

            while qi < nq {
                let q = &q_f32[qi * dim..(qi + 1) * dim];
                let qn0 = q_norms[qi];
                let mut m0 = min_keys[qi];
                for (v, &vn0) in v_f32.chunks_exact(dim).zip(v_norms) {
                    let xy = dot_32lane_nonfma_scalar(q, v);
                    m0 = m0.min(f32_to_total_key(1.0 - xy / (qn0 * vn0)));
                }
                min_keys[qi] = m0;
                qi += 1;
            }
        }
    }
}

type WidenF16Kernel = unsafe fn(&[f16], &mut [f32]);

lance_core::dispatch! {
    static WIDEN_F16: Dispatch<WidenF16Kernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                widen_f16_x86::WIDEN_F16_AVX512,
                widen_f16_x86::WIDEN_F16_F16C,
                WIDEN_F16_SCALAR,
            ]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[widen_f16_neon::WIDEN_F16_NEON, WIDEN_F16_SCALAR]
        }
        #[cfg(not(any(
            target_arch = "x86_64",
            all(target_arch = "aarch64", target_endian = "little")
        )))]
        {
            &[WIDEN_F16_SCALAR]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(WIDEN_F16_SCALAR: WidenF16Kernel)]
    fn widen_f16_scalar(src: &[f16], dst: &mut [f32]) {
        for (d, &s) in dst.iter_mut().zip(src) {
            *d = s.to_f32();
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod widen_f16_x86 {
    use half::f16;
    use std::arch::x86_64::*;

    use super::WidenF16Kernel;

    lance_core::target_kernel! {
        #[target_features("avx512f", "f16c")]
        #[candidate(pub(super) WIDEN_F16_AVX512: WidenF16Kernel)]
        pub(super) fn widen_f16_avx512(src: &[f16], dst: &mut [f32]) {
            let n = src.len().min(dst.len());
            let mut i = 0usize;
            while i + 16 <= n {
                // SAFETY: `i + 16 <= n`, `f16` is `#[repr(transparent)]` over `u16`.
                unsafe {
                    let h = _mm256_loadu_si256(src.as_ptr().add(i).cast::<__m256i>());
                    _mm512_storeu_ps(dst.as_mut_ptr().add(i), _mm512_cvtph_ps(h));
                }
                i += 16;
            }
            while i < n {
                dst[i] = src[i].to_f32();
                i += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "f16c")]
        #[candidate(pub(super) WIDEN_F16_F16C: WidenF16Kernel)]
        pub(super) fn widen_f16_f16c(src: &[f16], dst: &mut [f32]) {
            let n = src.len().min(dst.len());
            let mut i = 0usize;
            while i + 8 <= n {
                // SAFETY: `i + 8 <= n`, `f16` is `#[repr(transparent)]` over `u16`.
                unsafe {
                    let h = _mm_loadu_si128(src.as_ptr().add(i).cast::<__m128i>());
                    _mm256_storeu_ps(dst.as_mut_ptr().add(i), _mm256_cvtph_ps(h));
                }
                i += 8;
            }
            while i < n {
                dst[i] = src[i].to_f32();
                i += 1;
            }
        }
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
mod widen_f16_neon {
    use half::f16;
    use std::arch::{aarch64::*, asm};

    use super::WidenF16Kernel;

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(super) WIDEN_F16_NEON: WidenF16Kernel)]
        /// Widens `f16` to `f32` using baseline ARMv8.0-A AdvSIMD `fcvtl`/`fcvtl2`
        /// (no `fp16` extension or `fp16kernels` feature required).
        pub(super) fn widen_f16_neon(src: &[f16], dst: &mut [f32]) {
            let n = src.len().min(dst.len());
            let mut i = 0usize;
            while i + 8 <= n {
                // SAFETY: `i + 8 <= n`; `f16` is `#[repr(transparent)]` over `u16`.
                // `lo` MUST be `out(vreg)` (early clobber) so `fcvtl` cannot alias
                // and overwrite the upper half of `raw` before `fcvtl2` reads it.
                // `pure` is omitted because sNaN inputs raise `FPSR.IOC`.
                unsafe {
                    let raw = vld1q_u16(src.as_ptr().add(i).cast::<u16>());
                    let lo: float32x4_t;
                    let hi: float32x4_t;
                    asm!(
                        "fcvtl  {lo:v}.4s, {raw:v}.4h",
                        "fcvtl2 {hi:v}.4s, {raw:v}.8h",
                        raw = in(vreg) raw,
                        lo = out(vreg) lo,
                        hi = lateout(vreg) hi,
                        options(nomem, nostack),
                    );
                    vst1q_f32(dst.as_mut_ptr().add(i), lo);
                    vst1q_f32(dst.as_mut_ptr().add(i + 4), hi);
                }
                i += 8;
            }
            while i < n {
                dst[i] = src[i].to_f32();
                i += 1;
            }
        }
    }
}

#[inline]
fn widen_f16_to_f32(src: &[f16], dst: &mut [f32]) {
    let kernel = WIDEN_F16.get().as_fn();
    // SAFETY: `WIDEN_F16.get()` verified host CPU features for `kernel`.
    unsafe { kernel(src, dst) };
}

#[inline]
fn widen_bf16_to_f32(src: &[bf16], dst: &mut [f32]) {
    for (d, &s) in dst.iter_mut().zip(src) {
        *d = f32::from_bits(u32::from(s.to_bits()) << 16);
    }
}

/// Bounded-scratch exact 32-lane non-FMA multivector cosine over `f16`/`bf16`.
///
/// - For `dim <= MAX_HALF_WIDEN_DIM` (`4096`): widens query tiles (`<= 32 KiB`)
///   and document tiles (`<= 32 KiB`) so total widened heap scratch is strictly
///   `<= 64 KiB` regardless of `nd`, `nq`, or `dim`.
/// - For `dim > MAX_HALF_WIDEN_DIM`: bypasses widening and uses zero-widening
///   norm-reuse (`512 B` stack `doc_norms`, `0 B` widened heap scratch).
fn multivec_half_scalar32_rows<T: Cosine + Copy>(
    query: &[T],
    query_norms: &[f32],
    values: &[T],
    dim: usize,
    rows: &ListArray,
    widen: fn(&[T], &mut [f32]),
) -> Vec<f32> {
    let nq = query_norms.len();
    if nq <= 1 || !query_norms.iter().copied().all(is_finite_positive) {
        return multivec_rows_fallback(query, query_norms, values, dim, rows);
    }

    let mut min_keys_scratch = Vec::new();
    if dim > MAX_HALF_WIDEN_DIM {
        return rows
            .value_offsets()
            .windows(2)
            .enumerate()
            .map(|(row, offsets)| {
                if rows.is_null(row) || offsets[0] == offsets[1] {
                    return f32::NAN;
                }
                let row_vals = &values[offsets[0] as usize * dim..offsets[1] as usize * dim];
                cosine_scalar_norm_reuse_row(
                    query,
                    query_norms,
                    row_vals,
                    dim,
                    &mut min_keys_scratch,
                    is_finite_positive,
                    T::cosine_fast,
                )
            })
            .collect();
    }

    let tile_kernel = HALF32_TILE.get().as_fn();
    let norm_kernel = HALF32_NORM.get().as_fn();
    let q_tile = (HALF_TILE_FLOATS / dim).clamp(1, 32);
    let doc_tile = (HALF_TILE_FLOATS / dim).clamp(1, 32);
    debug_assert!(q_tile * dim <= HALF_TILE_FLOATS);
    debug_assert!(doc_tile * dim <= HALF_TILE_FLOATS);

    let single_q_tile = nq <= q_tile;
    let mut q_buf = vec![0.0f32; nq.min(q_tile) * dim];
    if single_q_tile {
        widen(query, &mut q_buf);
    }
    let mut v_buf = vec![0.0f32; doc_tile * dim];
    let mut doc_norms = [0.0f32; 32];

    rows.value_offsets()
        .windows(2)
        .enumerate()
        .map(|(row, offsets)| {
            if rows.is_null(row) || offsets[0] == offsets[1] {
                return f32::NAN;
            }
            let row_vals = &values[offsets[0] as usize * dim..offsets[1] as usize * dim];
            let nd = row_vals.len() / dim;
            let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
            let min_keys = init_min_keys(nq, &mut stack_keys, &mut min_keys_scratch);

            for v_start in (0..nd).step_by(doc_tile) {
                let v_end = (v_start + doc_tile).min(nd);
                let v_count = v_end - v_start;
                let v_slice = &mut v_buf[..v_count * dim];
                widen(&row_vals[v_start * dim..v_end * dim], v_slice);
                let v_norms = &mut doc_norms[..v_count];
                // SAFETY: `HALF32_NORM.get()` verified host CPU features for `norm_kernel`.
                if !unsafe { norm_kernel(v_slice, dim, v_norms) } {
                    return cosine_row_with_pair(query, query_norms, row_vals, dim, T::cosine_fast);
                }

                if single_q_tile {
                    // SAFETY: `HALF32_TILE.get()` verified host CPU features for `tile_kernel`.
                    unsafe { tile_kernel(&q_buf, query_norms, v_slice, v_norms, dim, min_keys) };
                } else {
                    for q_start in (0..nq).step_by(q_tile) {
                        let q_end = (q_start + q_tile).min(nq);
                        let q_count = q_end - q_start;
                        let q_slice = &mut q_buf[..q_count * dim];
                        widen(&query[q_start * dim..q_end * dim], q_slice);
                        // SAFETY: `HALF32_TILE.get()` verified host CPU features for `tile_kernel`.
                        unsafe {
                            tile_kernel(
                                q_slice,
                                &query_norms[q_start..q_end],
                                v_slice,
                                v_norms,
                                dim,
                                &mut min_keys[q_start..q_end],
                            );
                        }
                    }
                }
            }

            sum_min_keys(min_keys)
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Exact F16C norm-reusing L1d-blocked multivector cosine kernels for `f16`
// on x86_64. Matches `cosine::x86::cosine_f16_f16c` bit-for-bit across both
// the fixed-width `dim in {8, 16, 32}` f32 path and the general 128-element
// f64-folded path, using O(1) stack scratch (0 B widened heap allocation).
// ---------------------------------------------------------------------------

#[cfg(target_arch = "x86_64")]
mod f16c_x86 {
    use std::arch::x86_64::*;

    use arrow_array::{Array, ListArray};
    use half::f16;

    use super::{
        MultivecRowKernel, STACK_MIN_KEYS, cosine_row_with_pair, f32_to_total_key, init_min_keys,
        is_finite_positive, multivec_rows_fallback, sum_min_keys, validate_multivec_row_shape,
    };
    use crate::distance::cosine::x86::cosine_f16_f16c;
    use crate::simd::x86::{hsum_add_f64, hsum4_256_ps, hsum256_ps, load_f16x8};

    /// Documents per L1d strip (`32 * 128 * 4 B = 16 KiB` widened block).
    const V_STRIP: usize = 32;
    /// Queries per L1d group (`32 * 32 * 8 B = 8 KiB` dot-product accumulators).
    const Q_GROUP: usize = 32;

    pub(super) const F16C_ROW_CANDIDATES: &[lance_core::utils::cpu::Candidate<
        MultivecRowKernel<f16>,
    >] = &[MULTIVEC_COSINE_F16C_AVX512, MULTIVEC_COSINE_F16C_FMA];

    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn f16c_pair_fallback(
        query: &[f16],
        query_norms: &[f32],
        row_vals: &[f16],
        dim: usize,
    ) -> f32 {
        cosine_row_with_pair(query, query_norms, row_vals, dim, |q, qn, v| {
            cosine_f16_f16c(q, qn, v)
        })
    }

    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn multivec_fixed_fma<const N: usize>(
        query: &[f16],
        query_norms: &[f32],
        row_vals: &[f16],
        min_keys: &mut [i32],
    ) -> f32 {
        const FIXED_STRIP: usize = 32;
        let dim = N * 8;
        let (nq, nd) = (query_norms.len(), row_vals.len() / dim);
        let (qb, vb) = (query.as_ptr(), row_vals.as_ptr());
        let mut v_blk = [[0.0f32; 32]; FIXED_STRIP];
        let mut v_norms = [0.0f32; FIXED_STRIP];
        let one4 = _mm_set1_ps(1.0);

        // SAFETY: AVX, FMA, F16C enabled; caller validated `query` and `row_vals` shapes.
        unsafe {
            for v_start in (0..nd).step_by(FIXED_STRIP) {
                let v_len = (v_start + FIXED_STRIP).min(nd) - v_start;
                for vi in 0..v_len {
                    let vp = vb.add((v_start + vi) * dim);
                    let dst = v_blk[vi].as_mut_ptr();
                    let y0 = load_f16x8(vp);
                    _mm256_storeu_ps(dst, y0);
                    let mut yy = _mm256_mul_ps(y0, y0);
                    for k in 1..N {
                        let yk = load_f16x8(vp.add(k * 8));
                        _mm256_storeu_ps(dst.add(k * 8), yk);
                        yy = _mm256_fmadd_ps(yk, yk, yy);
                    }
                    let yn = hsum256_ps(yy).sqrt();
                    if !is_finite_positive(yn) {
                        return f16c_pair_fallback(query, query_norms, row_vals, dim);
                    }
                    v_norms[vi] = yn;
                }

                for qi in 0..nq {
                    let qp = qb.add(qi * dim);
                    let q: [__m256; N] = std::array::from_fn(|k| load_f16x8(qp.add(k * 8)));
                    let qn = query_norms[qi];
                    let qn4 = _mm_set1_ps(qn);
                    let mut mk = min_keys[qi];
                    let mut vi = 0usize;
                    while vi + 4 <= v_len {
                        let mut xys = [_mm256_setzero_ps(); 4];
                        for (r, xy) in xys.iter_mut().enumerate() {
                            let vp = v_blk[vi + r].as_ptr();
                            let mut acc = _mm256_mul_ps(q[0], _mm256_loadu_ps(vp));
                            for (k, &qk) in q.iter().enumerate().skip(1) {
                                acc = _mm256_fmadd_ps(qk, _mm256_loadu_ps(vp.add(k * 8)), acc);
                            }
                            *xy = acc;
                        }
                        let xy4 = hsum4_256_ps(xys[0], xys[1], xys[2], xys[3]);
                        let vn4 = _mm_loadu_ps(v_norms.as_ptr().add(vi));
                        let res = _mm_sub_ps(one4, _mm_div_ps(xy4, _mm_mul_ps(qn4, vn4)));
                        let mut d = [0.0f32; 4];
                        _mm_storeu_ps(d.as_mut_ptr(), res);
                        for &x in &d {
                            mk = mk.min(f32_to_total_key(x));
                        }
                        vi += 4;
                    }
                    while vi < v_len {
                        let vp = v_blk[vi].as_ptr();
                        let mut xy = _mm256_mul_ps(q[0], _mm256_loadu_ps(vp));
                        for (k, &qk) in q.iter().enumerate().skip(1) {
                            xy = _mm256_fmadd_ps(qk, _mm256_loadu_ps(vp.add(k * 8)), xy);
                        }
                        let d = 1.0 - hsum256_ps(xy) / (qn * v_norms[vi]);
                        mk = mk.min(f32_to_total_key(d));
                        vi += 1;
                    }
                    min_keys[qi] = mk;
                }
            }
        }
        sum_min_keys(min_keys)
    }

    /// Shared pointers and dimensions for one multivector row.
    #[derive(Clone, Copy)]
    struct RowCtx {
        qb: *const f16,
        vb: *const f16,
        dim: usize,
        vec_end: usize,
    }

    /// Coordinates of one `<= 128`-element SIMD block over one `<= V_STRIP` doc strip.
    #[derive(Clone, Copy)]
    struct BlockCtx {
        v_start: usize,
        v_len: usize,
        block_start: usize,
        steps: usize,
    }

    /// Widens one `<= 128`-element block of `blk.v_len` document tokens from `f16` into `v_blk`,
    /// optionally fusing `tyy` squared-norm accumulation in the exact `cosine_f16_tile` order.
    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn widen_v_block_f16(
        ctx: RowCtx,
        blk: BlockCtx,
        v_blk: &mut [[f32; 128]; V_STRIP],
        tyy: Option<&mut [f64; V_STRIP]>,
    ) {
        // SAFETY: AVX, FMA, F16C enabled; `blk.steps <= 16` and `blk.block_start + blk.steps*8 <= ctx.dim`.
        unsafe {
            match tyy {
                Some(tyy) => {
                    let mut vi = 0usize;
                    while vi + 4 <= blk.v_len {
                        let vp: [*const f16; 4] = std::array::from_fn(|r| {
                            ctx.vb
                                .add((blk.v_start + vi + r) * ctx.dim + blk.block_start)
                        });
                        let mut yy = [_mm256_setzero_ps(); 4];
                        for s in 0..blk.steps {
                            let off = s * 8;
                            for r in 0..4 {
                                let y = load_f16x8(vp[r].add(off));
                                _mm256_storeu_ps(v_blk[vi + r].as_mut_ptr().add(off), y);
                                yy[r] = _mm256_fmadd_ps(y, y, yy[r]);
                            }
                        }
                        let mut t = [tyy[vi], tyy[vi + 1], tyy[vi + 2], tyy[vi + 3]];
                        hsum_add_f64(&mut t, &yy);
                        tyy[vi..vi + 4].copy_from_slice(&t);
                        vi += 4;
                    }
                    while vi < blk.v_len {
                        let vp = ctx.vb.add((blk.v_start + vi) * ctx.dim + blk.block_start);
                        let dst = v_blk[vi].as_mut_ptr();
                        let mut yy = _mm256_setzero_ps();
                        for s in 0..blk.steps {
                            let off = s * 8;
                            let y = load_f16x8(vp.add(off));
                            _mm256_storeu_ps(dst.add(off), y);
                            yy = _mm256_fmadd_ps(y, y, yy);
                        }
                        tyy[vi] += hsum256_ps(yy) as f64;
                        vi += 1;
                    }
                }
                None => {
                    for (vi, dst_arr) in v_blk.iter_mut().take(blk.v_len).enumerate() {
                        let vp = ctx.vb.add((blk.v_start + vi) * ctx.dim + blk.block_start);
                        let dst = dst_arr.as_mut_ptr();
                        for s in 0..blk.steps {
                            let off = s * 8;
                            _mm256_storeu_ps(dst.add(off), load_f16x8(vp.add(off)));
                        }
                    }
                }
            }
        }
    }

    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn finalize_v_norms(
        ctx: RowCtx,
        v_start: usize,
        v_len: usize,
        tyy: &mut [f64; V_STRIP],
        v_norms: &mut [f64; V_STRIP],
    ) -> bool {
        // SAFETY: Caller validated `v_start + v_len <= nd` and `ctx.vec_end <= ctx.dim`.
        unsafe {
            for vi in 0..v_len {
                if ctx.vec_end < ctx.dim {
                    let vp = ctx.vb.add((v_start + vi) * ctx.dim);
                    for j in ctx.vec_end..ctx.dim {
                        let yf = (*vp.add(j)).to_f32() as f64;
                        tyy[vi] += yf * yf;
                    }
                }
                let yn = tyy[vi].sqrt();
                if !(yn > 0.0 && yn.is_finite()) {
                    return false;
                }
                v_norms[vi] = yn;
            }
        }
        true
    }

    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn update_min_keys_group(
        ctx: RowCtx,
        q_range: (usize, usize),
        v_range: (usize, usize),
        query_norms: &[f32],
        v_norms: &[f64; V_STRIP],
        tot: &[[f64; V_STRIP]; Q_GROUP],
        min_keys: &mut [i32],
    ) {
        let ((q_start, q_len), (v_start, v_len)) = (q_range, v_range);
        // SAFETY: AVX enabled; caller verified all bounds.
        unsafe {
            let one4 = _mm256_set1_pd(1.0);
            for (ql, q_tot) in tot.iter().take(q_len).enumerate() {
                let qi = q_start + ql;
                let qn = query_norms[qi] as f64;
                let mut mk = min_keys[qi];
                if ctx.vec_end < ctx.dim {
                    let qp = ctx.qb.add(qi * ctx.dim);
                    for (vi, &base_xy) in q_tot.iter().take(v_len).enumerate() {
                        let vp = ctx.vb.add((v_start + vi) * ctx.dim);
                        let mut t = base_xy;
                        for j in ctx.vec_end..ctx.dim {
                            t += ((*qp.add(j)).to_f32() as f64) * ((*vp.add(j)).to_f32() as f64);
                        }
                        let d = (1.0 - t / (qn * v_norms[vi])) as f32;
                        mk = mk.min(f32_to_total_key(d));
                    }
                } else {
                    let qn4 = _mm256_set1_pd(qn);
                    let mut vi = 0usize;
                    while vi + 4 <= v_len {
                        let xy = _mm256_loadu_pd(q_tot.as_ptr().add(vi));
                        let vn = _mm256_loadu_pd(v_norms.as_ptr().add(vi));
                        let res = _mm256_sub_pd(one4, _mm256_div_pd(xy, _mm256_mul_pd(qn4, vn)));
                        let mut d = [0.0f32; 4];
                        _mm_storeu_ps(d.as_mut_ptr(), _mm256_cvtpd_ps(res));
                        for &x in &d {
                            mk = mk.min(f32_to_total_key(x));
                        }
                        vi += 4;
                    }
                    while vi < v_len {
                        let d = (1.0 - q_tot[vi] / (qn * v_norms[vi])) as f32;
                        mk = mk.min(f32_to_total_key(d));
                        vi += 1;
                    }
                }
                min_keys[qi] = mk;
            }
        }
    }

    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn score_q_block_fma<const Q_BLK: usize>(
        ctx: RowCtx,
        blk: BlockCtx,
        q_pos: (usize, usize),
        v_blk: &[[f32; 128]; V_STRIP],
        q_blk: &mut [[f32; 128]; 2],
        tot: &mut [[f64; V_STRIP]; Q_GROUP],
    ) {
        let (q_abs, q_loc) = q_pos;
        // SAFETY: AVX, FMA, F16C enabled; caller verified all bounds (`Q_BLK <= 2`).
        unsafe {
            for (q, dst_arr) in q_blk.iter_mut().take(Q_BLK).enumerate() {
                let qp = ctx.qb.add((q_abs + q) * ctx.dim + blk.block_start);
                let dst = dst_arr.as_mut_ptr();
                for s in 0..blk.steps {
                    let off = s * 8;
                    _mm256_storeu_ps(dst.add(off), load_f16x8(qp.add(off)));
                }
            }
            let mut vi = 0usize;
            while vi + 4 <= blk.v_len {
                let mut xy = [[_mm256_setzero_ps(); 4]; Q_BLK];
                for s in 0..blk.steps {
                    let off = s * 8;
                    let qv: [__m256; Q_BLK] =
                        std::array::from_fn(|q| _mm256_loadu_ps(q_blk[q].as_ptr().add(off)));
                    for r in 0..4 {
                        let vv = _mm256_loadu_ps(v_blk[vi + r].as_ptr().add(off));
                        for q in 0..Q_BLK {
                            xy[q][r] = _mm256_fmadd_ps(qv[q], vv, xy[q][r]);
                        }
                    }
                }
                for (q, row_xy) in xy.iter().enumerate() {
                    let dst = &mut tot[q_loc + q];
                    let mut t = [dst[vi], dst[vi + 1], dst[vi + 2], dst[vi + 3]];
                    hsum_add_f64(&mut t, row_xy);
                    dst[vi..vi + 4].copy_from_slice(&t);
                }
                vi += 4;
            }
            while vi < blk.v_len {
                let mut xy = [_mm256_setzero_ps(); Q_BLK];
                for s in 0..blk.steps {
                    let off = s * 8;
                    let vv = _mm256_loadu_ps(v_blk[vi].as_ptr().add(off));
                    for q in 0..Q_BLK {
                        let qv = _mm256_loadu_ps(q_blk[q].as_ptr().add(off));
                        xy[q] = _mm256_fmadd_ps(qv, vv, xy[q]);
                    }
                }
                for (q, &acc) in xy.iter().enumerate() {
                    tot[q_loc + q][vi] += hsum256_ps(acc) as f64;
                }
                vi += 1;
            }
        }
    }

    /// Packed-pair AVX-512 block scorer: packs two queries' 8-float chunks into one
    /// ZMM (`[q_a[0..8], q_b[0..8]]`) and broadcasts each L1d-resident document chunk
    /// across both halves via `_mm512_broadcast_f32x8`. Each ZMM FMA advances two
    /// independent 8-lane accumulators bit-identically to two YMM FMAs.
    #[inline]
    #[target_feature(
        enable = "avx512f",
        enable = "avx512dq",
        enable = "avx512vl",
        enable = "fma",
        enable = "f16c"
    )]
    unsafe fn score_q_block_avx512<const Q_PAIRS: usize>(
        ctx: RowCtx,
        blk: BlockCtx,
        q_pos: (usize, usize),
        v_blk: &[[f32; 128]; V_STRIP],
        q_blk: &mut [[f32; 256]; 4],
        tot: &mut [[f64; V_STRIP]; Q_GROUP],
    ) {
        let (q_abs, q_loc) = q_pos;
        // SAFETY: AVX-512F/DQ, FMA, F16C enabled; caller verified all bounds (`Q_PAIRS <= 4`).
        unsafe {
            for (p, dst_arr) in q_blk.iter_mut().take(Q_PAIRS).enumerate() {
                let qa = ctx.qb.add((q_abs + 2 * p) * ctx.dim + blk.block_start);
                let qb_p = ctx.qb.add((q_abs + 2 * p + 1) * ctx.dim + blk.block_start);
                let dst = dst_arr.as_mut_ptr();
                for s in 0..blk.steps {
                    let off = s * 8;
                    _mm256_storeu_ps(dst.add(s * 16), load_f16x8(qa.add(off)));
                    _mm256_storeu_ps(dst.add(s * 16 + 8), load_f16x8(qb_p.add(off)));
                }
            }
            let mut vi = 0usize;
            while vi + 4 <= blk.v_len {
                let mut acc = [[_mm512_setzero_ps(); 4]; Q_PAIRS];
                macro_rules! run_steps {
                    ($n:expr) => {
                        for s in 0..$n {
                            let qv: [__m512; Q_PAIRS] = std::array::from_fn(|p| {
                                _mm512_loadu_ps(q_blk[p].as_ptr().add(s * 16))
                            });
                            let off = s * 8;
                            for r in 0..4 {
                                let vb = _mm512_broadcast_f32x8(_mm256_loadu_ps(
                                    v_blk[vi + r].as_ptr().add(off),
                                ));
                                for p in 0..Q_PAIRS {
                                    acc[p][r] = _mm512_fmadd_ps(qv[p], vb, acc[p][r]);
                                }
                            }
                        }
                    };
                }
                if blk.steps == 16 {
                    run_steps!(16);
                } else {
                    run_steps!(blk.steps);
                }
                for (p, row_acc) in acc.iter().enumerate() {
                    let lo = [
                        _mm512_castps512_ps256(row_acc[0]),
                        _mm512_castps512_ps256(row_acc[1]),
                        _mm512_castps512_ps256(row_acc[2]),
                        _mm512_castps512_ps256(row_acc[3]),
                    ];
                    let hi = [
                        _mm512_extractf32x8_ps::<1>(row_acc[0]),
                        _mm512_extractf32x8_ps::<1>(row_acc[1]),
                        _mm512_extractf32x8_ps::<1>(row_acc[2]),
                        _mm512_extractf32x8_ps::<1>(row_acc[3]),
                    ];
                    let dst_lo = &mut tot[q_loc + 2 * p];
                    let mut t_lo = [dst_lo[vi], dst_lo[vi + 1], dst_lo[vi + 2], dst_lo[vi + 3]];
                    hsum_add_f64(&mut t_lo, &lo);
                    dst_lo[vi..vi + 4].copy_from_slice(&t_lo);
                    let dst_hi = &mut tot[q_loc + 2 * p + 1];
                    let mut t_hi = [dst_hi[vi], dst_hi[vi + 1], dst_hi[vi + 2], dst_hi[vi + 3]];
                    hsum_add_f64(&mut t_hi, &hi);
                    dst_hi[vi..vi + 4].copy_from_slice(&t_hi);
                }
                vi += 4;
            }
            while vi < blk.v_len {
                let mut acc = [_mm512_setzero_ps(); Q_PAIRS];
                for s in 0..blk.steps {
                    let vb = _mm512_broadcast_f32x8(_mm256_loadu_ps(v_blk[vi].as_ptr().add(s * 8)));
                    for p in 0..Q_PAIRS {
                        let qv = _mm512_loadu_ps(q_blk[p].as_ptr().add(s * 16));
                        acc[p] = _mm512_fmadd_ps(qv, vb, acc[p]);
                    }
                }
                for (p, &a) in acc.iter().enumerate() {
                    tot[q_loc + 2 * p][vi] += hsum256_ps(_mm512_castps512_ps256(a)) as f64;
                    tot[q_loc + 2 * p + 1][vi] += hsum256_ps(_mm512_extractf32x8_ps::<1>(a)) as f64;
                }
                vi += 1;
            }
        }
    }

    /// Expands the shared L1d-blocked `v_start / q_start / block_start` driver
    /// directly inside each `#[target_feature]` kernel so `score_q_block_avx512`
    /// inlines with zero target-feature boundary or `vzeroupper` penalty.
    macro_rules! run_f16c_row_body {
        ($query:expr, $query_norms:expr, $row_vals:expr, $dim:expr, $min_keys_scratch:expr, |$ctx:ident, $blk:ident, $q_start:ident, $q_len:ident, $v_blk:ident, $tot:ident| $score:block) => {{
            let (nq, nd) = validate_multivec_row_shape($query, $query_norms, $row_vals, $dim);
            if nq <= 1 || nd == 0 || !$query_norms.iter().copied().all(is_finite_positive) {
                // SAFETY: AVX, FMA, and F16C are enabled by the enclosing `target_kernel!`.
                return unsafe { f16c_pair_fallback($query, $query_norms, $row_vals, $dim) };
            }
            let mut stack_keys = [i32::MAX; STACK_MIN_KEYS];
            let min_keys = init_min_keys(nq, &mut stack_keys, $min_keys_scratch);
            // SAFETY: Target features enabled by enclosing `target_kernel!`; shapes validated above.
            unsafe {
                match $dim {
                    8 => return multivec_fixed_fma::<1>($query, $query_norms, $row_vals, min_keys),
                    16 => {
                        return multivec_fixed_fma::<2>($query, $query_norms, $row_vals, min_keys);
                    }
                    32 => {
                        return multivec_fixed_fma::<4>($query, $query_norms, $row_vals, min_keys);
                    }
                    _ => {}
                }
                let $ctx = RowCtx {
                    qb: $query.as_ptr(),
                    vb: $row_vals.as_ptr(),
                    dim: $dim,
                    vec_end: $dim & !7,
                };
                let mut $v_blk = [[0.0f32; 128]; V_STRIP];
                let mut v_norms = [0.0f64; V_STRIP];
                let mut $tot = [[0.0f64; V_STRIP]; Q_GROUP];

                for v_start in (0..nd).step_by(V_STRIP) {
                    let v_len = (v_start + V_STRIP).min(nd) - v_start;
                    let mut tyy = [0.0f64; V_STRIP];

                    for $q_start in (0..nq).step_by(Q_GROUP) {
                        let $q_len = ($q_start + Q_GROUP).min(nq) - $q_start;
                        for row_tot in $tot.iter_mut().take($q_len) {
                            row_tot[..v_len].fill(0.0);
                        }
                        let mut block_start = 0usize;
                        while block_start < $ctx.vec_end {
                            let block_end = (block_start + 128).min($ctx.vec_end);
                            let $blk = BlockCtx {
                                v_start,
                                v_len,
                                block_start,
                                steps: (block_end - block_start) >> 3,
                            };
                            widen_v_block_f16(
                                $ctx,
                                $blk,
                                &mut $v_blk,
                                ($q_start == 0).then_some(&mut tyy),
                            );
                            $score
                            block_start = block_end;
                        }
                        if $q_start == 0
                            && !finalize_v_norms($ctx, v_start, v_len, &mut tyy, &mut v_norms)
                        {
                            return f16c_pair_fallback($query, $query_norms, $row_vals, $dim);
                        }
                        update_min_keys_group(
                            $ctx,
                            ($q_start, $q_len),
                            (v_start, v_len),
                            $query_norms,
                            &v_norms,
                            &$tot,
                            min_keys,
                        );
                    }
                }
            }
            sum_min_keys(min_keys)
        }};
    }

    lance_core::target_kernel! {
        #[target_features("avx512f", "avx512dq", "avx512vl", "fma", "f16c")]
        #[candidate(pub(super) MULTIVEC_COSINE_F16C_AVX512: MultivecRowKernel<f16>)]
        pub(super) fn multivec_cosine_f16c_avx512(
            query: &[f16],
            query_norms: &[f32],
            row_vals: &[f16],
            dim: usize,
            min_keys_scratch: &mut Vec<i32>,
        ) -> f32 {
            let mut q_blk = [[0.0f32; 256]; 4];
            let mut q_blk_fma = [[0.0f32; 128]; 2];
            run_f16c_row_body!(
                query,
                query_norms,
                row_vals,
                dim,
                min_keys_scratch,
                |ctx, blk, q_start, q_len, v_blk, tot| {
                    let mut ql = 0usize;
                    while ql + 8 <= q_len {
                        score_q_block_avx512::<4>(
                            ctx, blk, (q_start + ql, ql), &v_blk, &mut q_blk, &mut tot,
                        );
                        ql += 8;
                    }
                    while ql + 4 <= q_len {
                        score_q_block_avx512::<2>(
                            ctx, blk, (q_start + ql, ql), &v_blk, &mut q_blk, &mut tot,
                        );
                        ql += 4;
                    }
                    while ql + 2 <= q_len {
                        score_q_block_avx512::<1>(
                            ctx, blk, (q_start + ql, ql), &v_blk, &mut q_blk, &mut tot,
                        );
                        ql += 2;
                    }
                    if ql < q_len {
                        score_q_block_fma::<1>(
                            ctx, blk, (q_start + ql, ql), &v_blk, &mut q_blk_fma, &mut tot,
                        );
                    }
                }
            )
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma", "f16c")]
        #[candidate(pub(super) MULTIVEC_COSINE_F16C_FMA: MultivecRowKernel<f16>)]
        pub(super) fn multivec_cosine_f16c_fma(
            query: &[f16],
            query_norms: &[f32],
            row_vals: &[f16],
            dim: usize,
            min_keys_scratch: &mut Vec<i32>,
        ) -> f32 {
            let mut q_blk_fma = [[0.0f32; 128]; 2];
            run_f16c_row_body!(
                query,
                query_norms,
                row_vals,
                dim,
                min_keys_scratch,
                |ctx, blk, q_start, q_len, v_blk, tot| {
                    let mut ql = 0usize;
                    while ql + 2 <= q_len {
                        score_q_block_fma::<2>(
                            ctx, blk, (q_start + ql, ql), &v_blk, &mut q_blk_fma, &mut tot,
                        );
                        ql += 2;
                    }
                    if ql < q_len {
                        score_q_block_fma::<1>(
                            ctx, blk, (q_start + ql, ql), &v_blk, &mut q_blk_fma, &mut tot,
                        );
                    }
                }
            )
        }
    }

    pub(super) fn multivec_f16c_rows(
        query: &[f16],
        query_norms: &[f32],
        values: &[f16],
        dim: usize,
        rows: &ListArray,
    ) -> Vec<f32> {
        let nq = query_norms.len();
        if nq <= 1 || !query_norms.iter().copied().all(is_finite_positive) {
            return multivec_rows_fallback(query, query_norms, values, dim, rows);
        }
        let Some(kernel) = F16C_ROW_CANDIDATES.iter().find_map(|c| c.kernel()) else {
            return multivec_rows_fallback(query, query_norms, values, dim, rows);
        };
        let row_fn = kernel.as_fn();
        let mut min_keys_scratch = Vec::new();
        rows.value_offsets()
            .windows(2)
            .enumerate()
            .map(|(row, offsets)| {
                if rows.is_null(row) || offsets[0] == offsets[1] {
                    return f32::NAN;
                }
                let row_vals = &values[offsets[0] as usize * dim..offsets[1] as usize * dim];
                // SAFETY: `F16C_ROW_CANDIDATES` verified host CPU features for `row_fn`.
                unsafe { row_fn(query, query_norms, row_vals, dim, &mut min_keys_scratch) }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::types::{Float16Type, Float64Type};
    use arrow_array::{FixedSizeListArray, Float32Array, ListArray, PrimitiveArray};
    use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
    use arrow_schema::Field;
    use half::{bf16, f16};
    use proptest::prelude::*;
    use rstest::rstest;

    use super::*;
    use crate::distance::cosine::{
        COSINE_BF16, COSINE_F16, COSINE_F32, COSINE_F64, cosine_bf16_scalar, cosine_f16_scalar,
    };
    use crate::distance::{DistanceType, norm_l2};
    use crate::test_utils::{
        arbitrary_bf16, arbitrary_f16, arbitrary_f32, arbitrary_f64, dimension_shard,
    };

    fn make_list_f32(rows: &[&[f32]], dim: usize) -> ListArray {
        let lengths = rows.iter().map(|r| r.len() / dim).collect::<Vec<_>>();
        let flat: Vec<f32> = rows.iter().flat_map(|r| r.iter().copied()).collect();
        let fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", arrow_schema::DataType::Float32, true)),
            dim as i32,
            Arc::new(Float32Array::from(flat)),
            None,
        )
        .unwrap();
        ListArray::try_new(
            Arc::new(Field::new("item", fsl.data_type().clone(), true)),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(fsl),
            None,
        )
        .unwrap()
    }

    fn make_list_prim<T: arrow_array::ArrowPrimitiveType>(
        rows: &[&[T::Native]],
        dim: usize,
    ) -> ListArray {
        let lengths = rows.iter().map(|r| r.len() / dim).collect::<Vec<_>>();
        let flat: Vec<T::Native> = rows.iter().flat_map(|r| r.iter().copied()).collect();
        let prim = PrimitiveArray::<T>::new(ScalarBuffer::from(flat), None);
        let fsl = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", T::DATA_TYPE, true)),
            dim as i32,
            Arc::new(prim),
            None,
        )
        .unwrap();
        ListArray::try_new(
            Arc::new(Field::new("item", fsl.data_type().clone(), true)),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(fsl),
            None,
        )
        .unwrap()
    }

    /// Gate 1 r1 Finding #1 regression: two NaNs with opposite signs (`+NaN`
    /// `0x7fc00001` at lane 0, `-NaN` `0xffc00002` at lane 2) in `dim=16, nq=4, nd=4`.
    /// Every host-supported `f32` candidate must produce the exact same bit pattern
    /// as its paired `COSINE_F32` candidate (preserving whether the row is finite or NaN).
    #[test]
    fn test_f32_nan_payload_order_matches_paired_cosine() {
        let dim = 16usize;
        let nq = 4usize;
        let nd = 4usize;
        let query = vec![1.0f32; nq * dim];
        let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
        let mut row = vec![1.0f32; nd * dim];
        row[0] = f32::from_bits(0x7fc0_0001);
        row[2] = f32::from_bits(0xffc0_0002);

        let mut scratch = Vec::new();
        for (mv_cand, pair_cand) in MULTIVEC_COSINE_F32
            .candidates()
            .iter()
            .zip(COSINE_F32.candidates())
        {
            assert_eq!(mv_cand.features(), pair_cand.features());
            let (Some(mv_k), Some(pair_k)) = (mv_cand.kernel(), pair_cand.kernel()) else {
                continue;
            };
            // SAFETY: `kernel()` checked the host features, and the constructed query, row, norm
            // and dimension lengths satisfy the kernel contract.
            let got = unsafe { (mv_k.as_fn())(&query, &q_norms, &row, dim, &mut scratch) };
            let want = cosine_row_with_pair(&query, &q_norms, &row, dim, |q, qn, v| {
                pair_k.call(q, qn, v)
            });
            assert_eq!(
                got.to_bits(),
                want.to_bits(),
                "NaN payload mismatch on {}: got={:#010x} want={:#010x}",
                mv_cand.name(),
                got.to_bits(),
                want.to_bits()
            );
        }
    }

    /// Gate 1 r1 Finding #1 regression: `Iterator::sum::<f32>()` initializes from
    /// `-0.0_f32`, so summing `-0.0` terms must preserve `-0.0` (`0x80000000`).
    #[test]
    fn test_row_sum_preserves_negative_zero_identity() {
        let neg_zero_key = f32_to_total_key(-0.0_f32);
        let sum = sum_min_keys(&[neg_zero_key; 4]);
        assert_eq!(sum.to_bits(), (-0.0_f32).to_bits());
        assert_eq!(
            sum.to_bits(),
            [-0.0_f32; 4].into_iter().sum::<f32>().to_bits()
        );
    }

    /// Verify `f32_to_total_key` / `total_key_to_f32` bijection and ordering across
    /// all IEEE-754 special values and `i32::MAX` sentinel.
    #[test]
    fn test_total_key_bijection_and_ordering() {
        let specials = [
            f32::from_bits(0xFFFF_FFFF),
            f32::from_bits(0xFFC0_0002),
            f32::from_bits(0xFFC0_0000),
            f32::NEG_INFINITY,
            -f32::MAX,
            -1.0,
            -f32::MIN_POSITIVE,
            -f32::from_bits(1),
            -0.0,
            0.0,
            f32::from_bits(1),
            f32::MIN_POSITIVE,
            1.0,
            f32::MAX,
            f32::INFINITY,
            f32::from_bits(0x7FC0_0000),
            f32::from_bits(0x7FC0_0001),
            f32::from_bits(0x7FFF_FFFF),
        ];
        for &x in &specials {
            let k = f32_to_total_key(x);
            assert_eq!(total_key_to_f32(k).to_bits(), x.to_bits());
        }
        for w in specials.windows(2) {
            assert_eq!(
                w[0].total_cmp(&w[1]),
                f32_to_total_key(w[0]).cmp(&f32_to_total_key(w[1]))
            );
        }
    }

    /// Gate 1 r1 Finding #2 regressions:
    /// 1. `[0.125; 128]` self-match on `f16` and internal `bf16` (both default & `fp16kernels`)
    /// 2. `[1.0, 1.0]` self-match on `f64` (including x86 portable `cosine_scalar`)
    #[test]
    fn test_self_match_edge_cases_bit_exact() {
        // 1. [0.125; 128] on f16 and bf16
        let dim = 128usize;
        let q_f16 = vec![f16::from_f32(0.125); 4 * dim];
        let v_f16 = vec![f16::from_f32(0.125); 4 * dim];
        let q_f16_norms: Vec<f32> = q_f16.chunks_exact(dim).map(norm_l2).collect();
        let list_f16 = make_list_prim::<Float16Type>(&[&v_f16], dim);
        let got_f16 = f16::multivec_cosine_rows(&q_f16, &q_f16_norms, &v_f16, dim, &list_f16);
        let want_f16 = cosine_row_with_pair(&q_f16, &q_f16_norms, &v_f16, dim, f16::cosine_fast);
        assert_eq!(
            got_f16[0].to_bits(),
            want_f16.to_bits(),
            "f16 [0.125; 128]: got={:#010x} want={:#010x}",
            got_f16[0].to_bits(),
            want_f16.to_bits()
        );

        let q_bf16 = vec![bf16::from_f32(0.125); 4 * dim];
        let v_bf16 = vec![bf16::from_f32(0.125); 4 * dim];
        let q_bf16_norms: Vec<f32> = q_bf16.chunks_exact(dim).map(norm_l2).collect();
        // Dummy ListArray offsets matching 1 row of 4 sub-vectors.
        let list_bf16 = make_list_f32(&[&vec![0.0f32; 4 * dim]], dim);
        let got_bf16 = bf16::multivec_cosine_rows(&q_bf16, &q_bf16_norms, &v_bf16, dim, &list_bf16);
        let want_bf16 =
            cosine_row_with_pair(&q_bf16, &q_bf16_norms, &v_bf16, dim, bf16::cosine_fast);
        assert_eq!(
            got_bf16[0].to_bits(),
            want_bf16.to_bits(),
            "bf16 [0.125; 128]: got={:#010x} want={:#010x}",
            got_bf16[0].to_bits(),
            want_bf16.to_bits()
        );

        // 2. [1.0, 1.0] self-match on every host-supported f64 candidate
        let q_f64 = vec![1.0_f64, 1.0, 1.0, 1.0];
        let v_f64 = vec![1.0_f64, 1.0, 1.0, 1.0];
        let q_f64_norms: Vec<f32> = q_f64
            .as_chunks::<2>()
            .0
            .iter()
            .map(|chunk| norm_l2(chunk))
            .collect();
        let mut scratch = Vec::new();
        for (mv_cand, pair_cand) in MULTIVEC_COSINE_F64
            .candidates()
            .iter()
            .zip(COSINE_F64.candidates())
        {
            let (Some(mv_k), Some(pair_k)) = (mv_cand.kernel(), pair_cand.kernel()) else {
                continue;
            };
            // SAFETY: `kernel()` checked the host features, and the constructed query, row, norm
            // and dimension lengths satisfy the kernel contract.
            let got = unsafe { (mv_k.as_fn())(&q_f64, &q_f64_norms, &v_f64, 2, &mut scratch) };
            let want = cosine_row_with_pair(&q_f64, &q_f64_norms, &v_f64, 2, |q, qn, v| {
                pair_k.call(q, qn, v)
            });
            assert_eq!(
                got.to_bits(),
                want.to_bits(),
                "f64 [1, 1] mismatch on {}: got={:#010x} want={:#010x}",
                mv_cand.name(),
                got.to_bits(),
                want.to_bits()
            );
        }
    }

    /// Gate 1 r1 Finding #3 regression: wide half vectors (`nq=2, dim=16_384`)
    /// must take the zero-widening fallback (`dim > MAX_HALF_WIDEN_DIM`) and match
    /// pairwise `cosine_fast` bit-for-bit without exceeding bounded scratch.
    #[test]
    fn test_wide_dim_16384_half_and_f32_bit_exact() {
        let dim = 16_384usize;
        let nq = 2usize;
        let nd = 3usize;
        let q_f16: Vec<f16> = (0..nq * dim)
            .map(|i| f16::from_f32(((i % 17) as f32 - 8.0) * 0.125))
            .collect();
        let v_f16: Vec<f16> = (0..nd * dim)
            .map(|i| f16::from_f32(((i % 13) as f32 - 6.0) * 0.125))
            .collect();
        let q_f16_norms: Vec<f32> = q_f16.chunks_exact(dim).map(norm_l2).collect();
        let list_f16 = make_list_prim::<Float16Type>(&[&v_f16], dim);
        let got_f16 = f16::multivec_cosine_rows(&q_f16, &q_f16_norms, &v_f16, dim, &list_f16);
        let want_f16 = cosine_row_with_pair(&q_f16, &q_f16_norms, &v_f16, dim, f16::cosine_fast);
        assert_eq!(got_f16[0].to_bits(), want_f16.to_bits());

        let q_bf16: Vec<bf16> = q_f16.iter().map(|&x| bf16::from_f32(x.to_f32())).collect();
        let v_bf16: Vec<bf16> = v_f16.iter().map(|&x| bf16::from_f32(x.to_f32())).collect();
        let q_bf16_norms: Vec<f32> = q_bf16.chunks_exact(dim).map(norm_l2).collect();
        let list_bf16 = make_list_f32(&[&vec![0.0f32; nd * dim]], dim);
        let got_bf16 = bf16::multivec_cosine_rows(&q_bf16, &q_bf16_norms, &v_bf16, dim, &list_bf16);
        let want_bf16 =
            cosine_row_with_pair(&q_bf16, &q_bf16_norms, &v_bf16, dim, bf16::cosine_fast);
        assert_eq!(got_bf16[0].to_bits(), want_bf16.to_bits());

        // Also verify `f32` at dim = 16_384 and `f16`/`bf16` at MAX_HALF_WIDEN_DIM
        // (4096, multi-q-tile nq=5 > q_tile=2) and MAX_HALF_WIDEN_DIM + 1 (4097).
        let q_f32: Vec<f32> = q_f16.iter().map(|&x| x.to_f32()).collect();
        let v_f32: Vec<f32> = v_f16.iter().map(|&x| x.to_f32()).collect();
        let q_f32_norms: Vec<f32> = q_f32.chunks_exact(dim).map(norm_l2).collect();
        let list_f32 = make_list_f32(&[&v_f32], dim);
        let got_f32 = f32::multivec_cosine_rows(&q_f32, &q_f32_norms, &v_f32, dim, &list_f32);
        let want_f32 = cosine_row_with_pair(&q_f32, &q_f32_norms, &v_f32, dim, f32::cosine_fast);
        assert_eq!(got_f32[0].to_bits(), want_f32.to_bits());

        for &boundary_dim in &[MAX_HALF_WIDEN_DIM, MAX_HALF_WIDEN_DIM + 1] {
            let b_nq = 5usize;
            let b_nd = 4usize;
            let bq_f16: Vec<f16> = (0..b_nq * boundary_dim)
                .map(|i| f16::from_f32(((i % 19) as f32 - 9.0) * 0.125))
                .collect();
            let bv_f16: Vec<f16> = (0..b_nd * boundary_dim)
                .map(|i| f16::from_f32(((i % 15) as f32 - 7.0) * 0.125))
                .collect();
            let bq_norms: Vec<f32> = bq_f16.chunks_exact(boundary_dim).map(norm_l2).collect();
            let blist = make_list_prim::<Float16Type>(&[&bv_f16], boundary_dim);
            let bgot = f16::multivec_cosine_rows(&bq_f16, &bq_norms, &bv_f16, boundary_dim, &blist);
            let bwant =
                cosine_row_with_pair(&bq_f16, &bq_norms, &bv_f16, boundary_dim, f16::cosine_fast);
            assert_eq!(
                bgot[0].to_bits(),
                bwant.to_bits(),
                "f16 boundary dim={boundary_dim}"
            );
        }
    }

    /// Verify multi-tile (`nd > DOC_TILE`, `nq > STACK_MIN_KEYS`) and second-tile
    /// non-finite fallback on every host-supported `f32` and `f64` candidate.
    #[test]
    fn test_f32_and_f64_multi_tile_all_candidates() {
        let dim = 23usize;
        let nq = 70usize;
        let nd = 140usize;
        let q32: Vec<f32> = (0..nq * dim)
            .map(|i| ((i % 29) as f32 - 14.0) * 0.1 + 0.05)
            .collect();
        let q32_norms: Vec<f32> = q32.chunks_exact(dim).map(norm_l2).collect();
        let v32_fin: Vec<f32> = (0..nd * dim)
            .map(|i| (((i * 3) % 31) as f32 - 15.0) * 0.1 + 0.05)
            .collect();
        let mut v32_nan = v32_fin.clone();
        v32_nan[135 * dim] = f32::from_bits(0x7fc0_0001);
        v32_nan[135 * dim + 2] = f32::from_bits(0xffc0_0002);

        let mut scratch = Vec::new();
        for row in [&v32_fin, &v32_nan] {
            for (mv_c, pair_c) in MULTIVEC_COSINE_F32
                .candidates()
                .iter()
                .zip(COSINE_F32.candidates())
            {
                let (Some(mv_k), Some(pair_k)) = (mv_c.kernel(), pair_c.kernel()) else {
                    continue;
                };
                // SAFETY: `kernel()` checked the host features, and the constructed query, row,
                // norm and dimension lengths satisfy the kernel contract.
                let got = unsafe { (mv_k.as_fn())(&q32, &q32_norms, row, dim, &mut scratch) };
                let want = cosine_row_with_pair(&q32, &q32_norms, row, dim, |q, qn, v| {
                    pair_k.call(q, qn, v)
                });
                assert_eq!(
                    got.to_bits(),
                    want.to_bits(),
                    "f32 multi-tile {}",
                    mv_c.name()
                );
            }
        }

        let q64: Vec<f64> = q32.iter().map(|&x| x as f64).collect();
        let q64_norms: Vec<f32> = q64.chunks_exact(dim).map(norm_l2).collect();
        let v64_fin: Vec<f64> = v32_fin.iter().map(|&x| x as f64).collect();
        let mut v64_zero = v64_fin.clone();
        v64_zero[135 * dim..136 * dim].fill(0.0);
        for row in [&v64_fin, &v64_zero] {
            for (mv_c, pair_c) in MULTIVEC_COSINE_F64
                .candidates()
                .iter()
                .zip(COSINE_F64.candidates())
            {
                let (Some(mv_k), Some(pair_k)) = (mv_c.kernel(), pair_c.kernel()) else {
                    continue;
                };
                // SAFETY: `kernel()` checked the host features, and the constructed query, row,
                // norm and dimension lengths satisfy the kernel contract.
                let got = unsafe { (mv_k.as_fn())(&q64, &q64_norms, row, dim, &mut scratch) };
                let want = cosine_row_with_pair(&q64, &q64_norms, row, dim, |q, qn, v| {
                    pair_k.call(q, qn, v)
                });
                assert_eq!(
                    got.to_bits(),
                    want.to_bits(),
                    "f64 multi-tile {}",
                    mv_c.name()
                );
            }
        }
    }

    /// Multi-tile row (`nd > DOC_TILE`), cross-`DOC_TILE` tie-breaks, large `nq > 64`,
    /// combined sliced `query`, sliced `ListArray`, sliced inner `FixedSizeListArray`,
    /// null rows, empty rows, zero vectors, and `±Inf` / `NaN` rows.
    #[test]
    fn test_f32_multi_tile_slices_nulls_empty_and_nonfinite() {
        let dim = 19usize; // exercises SIMD main loop + scalar tail
        let nq = 70usize; // > STACK_MIN_KEYS (64)
        let query_full: Vec<f32> = (0..(nq + 2) * dim)
            .map(|i| ((i % 23) as f32 - 11.0) * 0.25 + 0.1)
            .collect();
        let query_arr = Float32Array::from(query_full.clone()).slice(dim, nq * dim);
        let query = &query_full[dim..(nq + 1) * dim];

        // Row 0 (sliced away): dummy
        // Row 1: nd = 160 (> DOC_TILE = 128) with exact tie across DOC_TILE boundary
        let mut row1: Vec<f32> = (0..160 * dim)
            .map(|i| ((i % 29) as f32 - 14.0) * 0.1 + 0.05)
            .collect();
        let copy_tok = row1[5 * dim..6 * dim].to_vec();
        row1[140 * dim..141 * dim].copy_from_slice(&copy_tok);
        // Row 2: empty
        let row2: Vec<f32> = vec![];
        // Row 3: null (with non-empty underlying values)
        let row3 = vec![1.0f32; 3 * dim];
        // Row 4: contains a zero vector + normal vectors (cross-tile)
        let mut row4 = vec![0.5f32; 135 * dim];
        row4[130 * dim..131 * dim].fill(0.0);
        // Row 5: contains +Inf in second tile
        let mut row5 = vec![0.5f32; 135 * dim];
        row5[132 * dim] = f32::INFINITY;

        let dummy_prefix = vec![99.0f32; 2 * dim];
        let mut all_vals = Vec::new();
        all_vals.extend_from_slice(&dummy_prefix); // inner FSL slice offset = 2
        let row_slices: [&[f32]; 6] = [&[42.0; 19], &row1, &row2, &row3, &row4, &row5];
        for r in row_slices {
            all_vals.extend_from_slice(r);
        }
        let fsl_full = FixedSizeListArray::try_new(
            Arc::new(Field::new("item", arrow_schema::DataType::Float32, true)),
            dim as i32,
            Arc::new(Float32Array::from(all_vals)),
            None,
        )
        .unwrap();
        let total_fsl_rows = fsl_full.len();
        let fsl_sliced = fsl_full.slice(2, total_fsl_rows - 2);
        let lengths = row_slices.iter().map(|r| r.len() / dim).collect::<Vec<_>>();
        let nulls = NullBuffer::from(vec![true, true, true, false, true, true]);
        let list_full = ListArray::try_new(
            Arc::new(Field::new("item", fsl_sliced.data_type().clone(), true)),
            OffsetBuffer::from_lengths(lengths),
            Arc::new(fsl_sliced),
            Some(nulls),
        )
        .unwrap();
        let list_sliced = list_full.slice(1, 5);

        let got = DistanceType::Cosine
            .multivec(&query_arr, &list_sliced)
            .unwrap();
        assert_eq!(got.len(), 5);

        let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
        // Row 1: multi-tile finite
        let want1 = cosine_row_with_pair(query, &q_norms, &row1, dim, f32::cosine_fast);
        assert_eq!(got[0].to_bits(), want1.to_bits());
        // Row 2: empty -> NaN
        assert!(got[1].is_nan());
        // Row 3: null -> NaN
        assert!(got[2].is_nan());
        // Row 4: zero vector in tile 2 -> exact parity with pairwise fallback
        let want4 = cosine_row_with_pair(query, &q_norms, &row4, dim, f32::cosine_fast);
        assert_eq!(got[3].to_bits(), want4.to_bits());
        // Row 5: +Inf in tile 2 -> exact parity with pairwise fallback
        let want5 = cosine_row_with_pair(query, &q_norms, &row5, dim, f32::cosine_fast);
        assert_eq!(got[4].to_bits(), want5.to_bits());
    }

    /// A zero document token has no cosine distance (NaN). It must not be
    /// picked as a query token's nearest token, or the row's MaxSim becomes
    /// NaN and the document drops out of search results even though its
    /// other tokens match the query exactly.
    #[rstest]
    #[case::single_query_token(1)]
    #[case::tiled_kernel(4)]
    fn test_zero_doc_token_does_not_make_row_nan(#[case] nq: usize) {
        let dim = 8usize;
        let query: Vec<f32> = (0..nq * dim).map(|i| (i % 7) as f32 + 1.0).collect();
        for zero_at in [0, nq] {
            let mut row = query.clone();
            row.splice(
                zero_at * dim..zero_at * dim,
                std::iter::repeat_n(0.0f32, dim),
            );
            let list = make_list_f32(&[&row], dim);
            let got = DistanceType::Cosine
                .multivec(&Float32Array::from(query.clone()), &list)
                .unwrap();
            assert!(
                got[0].abs() < 1e-5,
                "nq={nq} zero token at {zero_at}: expected ~0, got {}",
                got[0]
            );
        }
        // A row with only zero tokens has no defined distance.
        let zeros = vec![0.0f32; 2 * dim];
        let list = make_list_f32(&[&zeros], dim);
        let got = DistanceType::Cosine
            .multivec(&Float32Array::from(query), &list)
            .unwrap();
        assert!(got[0].is_nan());
    }

    /// Giant row (`nd = 4096` -> 32 `DOC_TILE` tiles, same code path as 100K-token
    /// OSS-3289 rows) verifies bounded-scratch tiling and 0-ULP parity.
    #[test]
    fn test_f32_large_doc_row_bit_exact() {
        let dim = 128usize;
        let nq = 8usize;
        let nd = 4096usize;
        let query: Vec<f32> = (0..nq * dim)
            .map(|i| ((i % 31) as f32 - 15.0) * 0.05)
            .collect();
        let row: Vec<f32> = (0..nd * dim)
            .map(|i| (((i * 7) % 37) as f32 - 18.0) * 0.05)
            .collect();
        let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
        let list = make_list_f32(&[&row], dim);
        let got = f32::multivec_cosine_rows(&query, &q_norms, &row, dim, &list);
        let want = cosine_row_with_pair(&query, &q_norms, &row, dim, f32::cosine_fast);
        assert_eq!(got[0].to_bits(), want.to_bits());
    }

    /// Extreme FLOAT32 tokens retain the repaired single-pair distances through
    /// the tiled kernels, including a nearest token beyond the first tile.
    #[rstest]
    #[case::large_candidate(1e20, 1.0)]
    #[case::tiny_query(1e-30, 1e-30)]
    #[case::subnormal_squares(1e-20, 1e-20)]
    #[case::tiny_candidate(1e-20, 1.0)]
    #[case::tiny_query_only(1.0, 1e-20)]
    #[case::large_query(1.0, f32::MAX)]
    fn test_f32_multivec_extreme_ranges(
        #[case] candidate_scale: f32,
        #[case] query_scale: f32,
        #[values(2, 8, 16, 33)] dim: usize,
        #[values(2, 4, 5)] nq: usize,
        #[values(1, 4, DOC_TILE + 1)] nd: usize,
    ) {
        let mut token = vec![0.0; dim];
        token[0] = query_scale;
        let query = token.repeat(nq);
        let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
        token[0] = -1.0;
        let mut row = token.repeat(nd);
        row[(nd - 1) * dim..].fill(0.0);
        row[(nd - 1) * dim] = candidate_scale * 0.5;
        row[(nd - 1) * dim + 1] = candidate_scale * 0.8660254;
        let mut scratch = Vec::new();
        for (mv_cand, pair_cand) in MULTIVEC_COSINE_F32
            .candidates()
            .iter()
            .zip(COSINE_F32.candidates())
        {
            let (Some(mv_k), Some(pair_k)) = (mv_cand.kernel(), pair_cand.kernel()) else {
                continue;
            };
            let want = cosine_row_with_pair(&query, &q_norms, &row, dim, |q, qn, v| {
                pair_k.call(q, qn, v)
            });
            assert!(want.is_finite() && (want - nq as f32 * 0.5).abs() < 1e-6 * nq as f32);
            // SAFETY: `kernel()` checked the host features for this candidate.
            let got = unsafe { (mv_k.as_fn())(&query, &q_norms, &row, dim, &mut scratch) };
            assert_eq!(got.to_bits(), want.to_bits(), "{}", mv_cand.name());
        }
        let rows = make_list_f32(&[&row], dim);
        let got = DistanceType::Cosine
            .multivec(&Float32Array::from(query), &rows)
            .unwrap();
        assert!(got[0].is_finite() && (got[0] - nq as f32 * 0.5).abs() < 1e-6 * nq as f32);
    }

    /// Every host-supported `f32` multivec candidate must match its paired
    /// `COSINE_F32` candidate bit-for-bit across dimensions, query counts, and
    /// document token counts (including multi-tile `nd > DOC_TILE` and tails).
    #[rstest]
    fn test_f32_all_candidates_bit_exact(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        let mut runner =
            proptest::test_runner::TestRunner::new(proptest::test_runner::Config::with_cases(16));
        let strategy =
            (dimension_shard(shard), 1usize..=9, 1usize..=10).prop_flat_map(|(dim, nq, nd)| {
                (
                    Just(dim),
                    proptest::collection::vec(arbitrary_f32(), nq * dim),
                    proptest::collection::vec(arbitrary_f32(), nd * dim),
                )
            });

        runner
            .run(&strategy, |(dim, query, row)| {
                let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
                let all_q_ok = q_norms.len() > 1 && q_norms.iter().copied().all(is_finite_positive);
                if !all_q_ok {
                    return Ok(());
                }
                let mut scratch = Vec::new();
                for (mv_cand, pair_cand) in MULTIVEC_COSINE_F32
                    .candidates()
                    .iter()
                    .zip(COSINE_F32.candidates())
                {
                    prop_assert_eq!(mv_cand.features(), pair_cand.features());
                    let (Some(mv_k), Some(pair_k)) = (mv_cand.kernel(), pair_cand.kernel()) else {
                        continue;
                    };
                    // SAFETY: `kernel()` checked the host features, and the constructed query, row,
                    // norm and dimension lengths satisfy the kernel contract.
                    let got = unsafe { (mv_k.as_fn())(&query, &q_norms, &row, dim, &mut scratch) };
                    let want = cosine_row_with_pair(&query, &q_norms, &row, dim, |q, qn, v| {
                        pair_k.call(q, qn, v)
                    });
                    prop_assert_eq!(
                        got.to_bits(),
                        want.to_bits(),
                        "f32 {} dim={} nq={} nd={}: got={:#010x} want={:#010x}",
                        mv_cand.name(),
                        dim,
                        q_norms.len(),
                        row.len() / dim,
                        got.to_bits(),
                        want.to_bits()
                    );
                }
                Ok(())
            })
            .unwrap();
    }

    /// Every host-supported `f64` multivec candidate must match its paired
    /// `COSINE_F64` candidate bit-for-bit.
    #[rstest]
    fn test_f64_all_candidates_bit_exact(#[values(0, 1, 2, 3, 4, 5, 6, 7)] shard: usize) {
        let mut runner =
            proptest::test_runner::TestRunner::new(proptest::test_runner::Config::with_cases(16));
        let strategy =
            (dimension_shard(shard), 2usize..=7, 1usize..=8).prop_flat_map(|(dim, nq, nd)| {
                (
                    Just(dim),
                    proptest::collection::vec(arbitrary_f64(), nq * dim),
                    proptest::collection::vec(arbitrary_f64(), nd * dim),
                )
            });

        runner
            .run(&strategy, |(dim, query, row)| {
                let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
                if !q_norms.iter().copied().all(is_finite_positive) {
                    return Ok(());
                }
                let mut scratch = Vec::new();
                for (mv_cand, pair_cand) in MULTIVEC_COSINE_F64
                    .candidates()
                    .iter()
                    .zip(COSINE_F64.candidates())
                {
                    prop_assert_eq!(mv_cand.features(), pair_cand.features());
                    let (Some(mv_k), Some(pair_k)) = (mv_cand.kernel(), pair_cand.kernel()) else {
                        continue;
                    };
                    // SAFETY: `kernel()` checked the host features, and the constructed query, row,
                    // norm and dimension lengths satisfy the kernel contract.
                    let got = unsafe { (mv_k.as_fn())(&query, &q_norms, &row, dim, &mut scratch) };
                    let want = cosine_row_with_pair(&query, &q_norms, &row, dim, |q, qn, v| {
                        pair_k.call(q, qn, v)
                    });
                    prop_assert_eq!(
                        got.to_bits(),
                        want.to_bits(),
                        "f64 {} dim={} nq={} nd={}: got={:#010x} want={:#010x}",
                        mv_cand.name(),
                        dim,
                        q_norms.len(),
                        row.len() / dim,
                        got.to_bits(),
                        want.to_bits()
                    );
                }
                Ok(())
            })
            .unwrap();
    }

    /// Every host-supported `HALF32_TILE` / `HALF32_NORM` candidate must match
    /// `cosine_f16_scalar` and `cosine_bf16_scalar` bit-for-bit, and `f16`/`bf16`
    /// `MultivecCosine::multivec_cosine_rows` must match `T::cosine_fast` bit-for-bit
    /// (both with and without `fp16kernels`).
    #[rstest]
    fn test_f16_and_bf16_all_candidates_bit_exact(#[values(0, 1, 2, 3, 15, 31)] shard: usize) {
        let mut runner =
            proptest::test_runner::TestRunner::new(proptest::test_runner::Config::with_cases(12));
        let strategy_f16 =
            (dimension_shard(shard % 16), 2usize..=7, 1usize..=7).prop_flat_map(|(dim, nq, nd)| {
                (
                    Just(dim),
                    proptest::collection::vec(arbitrary_f16(), nq * dim),
                    proptest::collection::vec(arbitrary_f16(), nd * dim),
                )
            });

        runner
            .run(&strategy_f16, |(dim, query, row)| {
                let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
                // 1. Public-internal MultivecCosine matches active `f16::cosine_fast`.
                let list = make_list_prim::<Float16Type>(&[&row], dim);
                let got_active = f16::multivec_cosine_rows(&query, &q_norms, &row, dim, &list);
                let want_active =
                    cosine_row_with_pair(&query, &q_norms, &row, dim, f16::cosine_fast);
                prop_assert_eq!(got_active[0].to_bits(), want_active.to_bits());

                // 2. Direct 32-lane SIMD candidates match `cosine_f16_scalar` bit-for-bit
                // when the scalar norm/dot path is used (using scalar `dot(q,q).sqrt()`).
                let q_f32: Vec<f32> = query.iter().map(|&x| x.to_f32()).collect();
                let v_f32: Vec<f32> = row.iter().map(|&x| x.to_f32()).collect();
                let q_scalar_norms: Vec<f32> = q_f32
                    .chunks_exact(dim)
                    .map(|q| dot_32lane_nonfma_scalar(q, q).sqrt())
                    .collect();
                if !q_scalar_norms.iter().copied().all(is_finite_positive) {
                    return Ok(());
                }
                let want_scalar = if COSINE_F16.selected().features().is_empty() {
                    cosine_row_with_pair(&query, &q_scalar_norms, &row, dim, cosine_f16_scalar)
                } else {
                    // Under `fp16kernels`, `cosine_f16_scalar` still calls `dot_f16` (C);
                    // compare against pure 32-lane scalar reference on widened f32.
                    cosine_row_with_pair(&q_f32, &q_scalar_norms, &v_f32, dim, |q, qn, v| {
                        let vn = dot_32lane_nonfma_scalar(v, v).sqrt();
                        1.0 - dot_32lane_nonfma_scalar(q, v) / (qn * vn)
                    })
                };
                for tile_c in HALF32_TILE.candidates() {
                    for norm_c in HALF32_NORM.candidates() {
                        let (Some(tk), Some(nk)) = (tile_c.kernel(), norm_c.kernel()) else {
                            continue;
                        };
                        let n_docs = row.len() / dim;
                        let mut v_norms = vec![0.0f32; n_docs];
                        // SAFETY: `kernel()` checked the host features, and the constructed vectors
                        // have `row.len() / dim` output slots.
                        if !unsafe { (nk.as_fn())(&v_f32, dim, &mut v_norms) } {
                            continue;
                        }
                        let mut mk = vec![i32::MAX; q_scalar_norms.len()];
                        // SAFETY: `kernel()` checked the host features, and the constructed query, row,
                        // norm and dimension lengths satisfy the kernel contract.
                        unsafe {
                            (tk.as_fn())(&q_f32, &q_scalar_norms, &v_f32, &v_norms, dim, &mut mk)
                        };
                        let got = sum_min_keys(&mk);
                        prop_assert_eq!(
                            got.to_bits(),
                            want_scalar.to_bits(),
                            "f16 32L {} dim={}: got={:#010x} want={:#010x}",
                            tile_c.name(),
                            dim,
                            got.to_bits(),
                            want_scalar.to_bits()
                        );
                    }
                }
                Ok(())
            })
            .unwrap();

        let strategy_bf16 =
            (dimension_shard(shard % 16), 2usize..=7, 1usize..=7).prop_flat_map(|(dim, nq, nd)| {
                (
                    Just(dim),
                    proptest::collection::vec(arbitrary_bf16(), nq * dim),
                    proptest::collection::vec(arbitrary_bf16(), nd * dim),
                )
            });

        runner
            .run(&strategy_bf16, |(dim, query, row)| {
                let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
                let list = make_list_f32(&[&vec![0.0f32; row.len()]], dim);
                let got_active = bf16::multivec_cosine_rows(&query, &q_norms, &row, dim, &list);
                let want_active =
                    cosine_row_with_pair(&query, &q_norms, &row, dim, bf16::cosine_fast);
                prop_assert_eq!(got_active[0].to_bits(), want_active.to_bits());

                if COSINE_BF16.selected().features().is_empty() {
                    let q_f32: Vec<f32> = query.iter().map(|&x| x.to_f32()).collect();
                    let v_f32: Vec<f32> = row.iter().map(|&x| x.to_f32()).collect();
                    if q_norms.iter().copied().all(is_finite_positive) {
                        let want_scalar =
                            cosine_row_with_pair(&query, &q_norms, &row, dim, cosine_bf16_scalar);
                        for tile_c in HALF32_TILE.candidates() {
                            for norm_c in HALF32_NORM.candidates() {
                                let (Some(tk), Some(nk)) = (tile_c.kernel(), norm_c.kernel())
                                else {
                                    continue;
                                };
                                let n_docs = row.len() / dim;
                                let mut v_norms = vec![0.0f32; n_docs];
                                // SAFETY: `kernel()` checked the host features, and the constructed
                                // vectors have `row.len() / dim` output slots.
                                if !unsafe { (nk.as_fn())(&v_f32, dim, &mut v_norms) } {
                                    continue;
                                }
                                let mut mk = vec![i32::MAX; q_norms.len()];
                                // SAFETY: `kernel()` checked the host features, and the constructed
                                // query, row, norm and dimension lengths satisfy the kernel contract.
                                unsafe {
                                    (tk.as_fn())(&q_f32, &q_norms, &v_f32, &v_norms, dim, &mut mk);
                                }
                                let got = sum_min_keys(&mk);
                                prop_assert_eq!(got.to_bits(), want_scalar.to_bits());
                            }
                        }
                    }
                }
                Ok(())
            })
            .unwrap();
    }

    /// Also verify `WIDEN_F16` candidates match `f16::to_f32` bit-for-bit across
    /// normal, subnormal, zero, Inf, and NaN values.
    #[test]
    fn test_widen_f16_candidates_exact() {
        let src: Vec<f16> = (0u16..=65)
            .map(f16::from_bits)
            .chain([
                f16::ZERO,
                f16::NEG_ZERO,
                f16::ONE,
                f16::NEG_ONE,
                f16::MIN_POSITIVE,
                f16::MAX,
                f16::INFINITY,
                f16::NEG_INFINITY,
                f16::NAN,
            ])
            .collect();
        let want: Vec<f32> = src.iter().map(|&x| x.to_f32()).collect();
        for cand in WIDEN_F16.candidates() {
            let Some(k) = cand.kernel() else { continue };
            let mut got = vec![0.0f32; src.len()];
            // SAFETY: `kernel()` checked the host features, and `got` has one output element for
            // every source element.
            unsafe { (k.as_fn())(&src, &mut got) };
            for (g, w) in got.iter().zip(&want) {
                if w.is_nan() {
                    assert!(g.is_nan(), "{} failed on NaN", cand.name());
                } else {
                    assert_eq!(g.to_bits(), w.to_bits(), "{} mismatch", cand.name());
                }
            }
        }
    }

    /// Verify Arrow `DistanceType::Cosine.multivec` preserves f16/f32/f64 support
    /// and still rejects unsupported dtypes (e.g., Int8) and bad query lengths.
    #[test]
    fn test_arrow_f64_multivec_cosine_exact() {
        let dim = 21usize;
        let query: Vec<f64> = (0..5 * dim).map(|i| (i % 19) as f64 * 0.25 - 2.0).collect();
        let row: Vec<f64> = (0..11 * dim).map(|i| (i % 17) as f64 * 0.5 - 3.5).collect();
        let q_arr = arrow_array::Float64Array::from(query.clone());
        let list = make_list_prim::<Float64Type>(&[&row], dim);
        let got = DistanceType::Cosine.multivec(&q_arr, &list).unwrap();
        let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
        let want = cosine_row_with_pair(&query, &q_norms, &row, dim, f64::cosine_fast);
        assert_eq!(got[0].to_bits(), want.to_bits());
    }

    #[rstest]
    #[case::underflow_at_tile(DOC_TILE, -140, 1, -30, 2.0)]
    #[case::underflow_across_tile(DOC_TILE + 1, -140, 1, -30, 2.0)]
    #[case::overflow_across_tile(DOC_TILE + 1, 100, 37, 30, f32::NEG_INFINITY)]
    fn test_f64_multivec_ignores_undefined_pairs(
        #[case] nd: usize,
        #[case] query_power: i32,
        #[case] extreme_axis: usize,
        #[case] doc_power: i32,
        #[case] sequential_score: f32,
    ) {
        let dim = 38;
        let mut query = vec![0.0; 2 * dim];
        query[dim - 1] = 2.0_f64.powi(query_power);
        query[dim] = 1.0;
        let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();
        assert!(q_norms.iter().copied().all(is_finite_positive));

        // Put the defined, orthogonal token last, across a tile boundary when nd > DOC_TILE.
        let mut extreme = vec![0.0; dim];
        extreme[extreme_axis] = 2.0_f64.powi(doc_power);
        assert!(is_finite_positive(dot(&extreme, &extreme).sqrt()));
        let mut mixed = extreme.repeat(nd - 1);
        mixed.resize(nd * dim, 0.0);
        mixed[(nd - 1) * dim + 1] = 1.0;

        let mut exact_match = vec![0.0; 2 * dim];
        exact_match[dim - 1] = 1.0;
        exact_match[dim] = 1.0;
        let rows = [mixed.as_slice(), extreme.as_slice(), exact_match.as_slice()];
        let mut scratch = Vec::new();
        for (mv_cand, pair_cand) in MULTIVEC_COSINE_F64
            .candidates()
            .iter()
            .zip(COSINE_F64.candidates())
        {
            assert_eq!(mv_cand.features(), pair_cand.features());
            let (Some(mv_k), Some(pair_k)) = (mv_cand.kernel(), pair_cand.kernel()) else {
                continue;
            };
            let portable_x86 = cfg!(target_arch = "x86_64") && mv_cand.features().is_empty();
            let expected_mixed: f32 = if portable_x86 { 2.0 } else { sequential_score };
            for (i, row) in rows.into_iter().enumerate() {
                let want = cosine_row_with_pair(&query, &q_norms, row, dim, |q, qn, v| {
                    pair_k.call(q, qn, v)
                });
                match i {
                    0 => assert_eq!(want.to_bits(), expected_mixed.to_bits()),
                    1 if portable_x86 => assert!(want.is_nan()),
                    2 => assert_eq!(want.to_bits(), 0.0_f32.to_bits()),
                    _ => (),
                }
                // SAFETY: `kernel()` checked the host CPU features for this candidate.
                let got = unsafe { (mv_k.as_fn())(&query, &q_norms, row, dim, &mut scratch) };
                assert_eq!(got.to_bits(), want.to_bits(), "{} row {i}", mv_cand.name());
            }
        }

        let list = make_list_prim::<Float64Type>(&rows, dim);
        let q_arr = arrow_array::Float64Array::from(query.clone());
        let got = DistanceType::Cosine.multivec(&q_arr, &list).unwrap();
        for (distance, row) in got.into_iter().zip(rows) {
            let want = cosine_row_with_pair(&query, &q_norms, row, dim, f64::cosine_fast);
            assert_eq!(distance.to_bits(), want.to_bits());
        }
    }

    /// Gate 2 r1 regression: direct calls to every `target_kernel!` entry point
    /// must be sound and bit-exact for `nq = 0, 1, 2, 3`, `nd = 0`, and non-finite
    /// `query_norms` without relying on outer `arrow.rs` guards.
    #[test]
    fn test_direct_target_kernels_small_empty_and_nonfinite_queries() {
        let dim = 19usize;
        let row32: Vec<f32> = (0..5 * dim).map(|i| (i % 13) as f32 * 0.25 - 1.5).collect();
        let row64: Vec<f64> = row32.iter().map(|&x| x as f64).collect();
        let mut scratch = Vec::new();

        for &nq in &[0usize, 1, 2, 3] {
            let q32: Vec<f32> = (0..nq * dim).map(|i| (i % 11) as f32 * 0.2 - 1.0).collect();
            let q32_norms: Vec<f32> = q32.chunks_exact(dim).map(norm_l2).collect();
            let mut q32_nonfin = q32_norms.clone();
            if !q32_nonfin.is_empty() {
                q32_nonfin[0] = 0.0;
            }
            for (row, qn_slice) in [
                (row32.as_slice(), q32_norms.as_slice()),
                (&[][..], q32_norms.as_slice()),
                (row32.as_slice(), q32_nonfin.as_slice()),
            ] {
                for (mv_c, pair_c) in MULTIVEC_COSINE_F32
                    .candidates()
                    .iter()
                    .zip(COSINE_F32.candidates())
                {
                    let (Some(mv_k), Some(pair_k)) = (mv_c.kernel(), pair_c.kernel()) else {
                        continue;
                    };
                    // SAFETY: `kernel()` checked the host features, and the constructed query, row,
                    // norm and dimension lengths satisfy the kernel contract.
                    let got = unsafe { (mv_k.as_fn())(&q32, qn_slice, row, dim, &mut scratch) };
                    let want = cosine_row_with_pair(&q32, qn_slice, row, dim, |q, qn, v| {
                        pair_k.call(q, qn, v)
                    });
                    if want.is_nan() {
                        assert!(
                            got.is_nan(),
                            "f32 {} nq={nq} nd={}",
                            mv_c.name(),
                            row.len() / dim
                        );
                    } else {
                        assert_eq!(
                            got.to_bits(),
                            want.to_bits(),
                            "f32 {} nq={nq} nd={}",
                            mv_c.name(),
                            row.len() / dim
                        );
                    }
                }
            }

            let q64: Vec<f64> = q32.iter().map(|&x| x as f64).collect();
            let q64_norms: Vec<f32> = q64.chunks_exact(dim).map(norm_l2).collect();
            for row in [row64.as_slice(), &[][..]] {
                for (mv_c, pair_c) in MULTIVEC_COSINE_F64
                    .candidates()
                    .iter()
                    .zip(COSINE_F64.candidates())
                {
                    let (Some(mv_k), Some(pair_k)) = (mv_c.kernel(), pair_c.kernel()) else {
                        continue;
                    };
                    // SAFETY: `kernel()` checked the host features, and the constructed query, row,
                    // norm and dimension lengths satisfy the kernel contract.
                    let got = unsafe { (mv_k.as_fn())(&q64, &q64_norms, row, dim, &mut scratch) };
                    let want = cosine_row_with_pair(&q64, &q64_norms, row, dim, |q, qn, v| {
                        pair_k.call(q, qn, v)
                    });
                    if want.is_nan() {
                        assert!(
                            got.is_nan(),
                            "f64 {} nq={nq} nd={}",
                            mv_c.name(),
                            row.len() / dim
                        );
                    } else {
                        assert_eq!(
                            got.to_bits(),
                            want.to_bits(),
                            "f64 {} nq={nq} nd={}",
                            mv_c.name(),
                            row.len() / dim
                        );
                    }
                }
            }
        }
    }

    /// Gate 2 r1 regression: direct calls to every `target_kernel!` entry point
    /// with mismatched slice/norm lengths or `dim == 0` must panic cleanly before
    /// any raw pointer arithmetic.
    #[test]
    fn test_direct_target_kernels_reject_mismatched_shapes() {
        let dim = 16usize;
        let q32 = vec![1.0f32; dim];
        let v32 = vec![1.0f32; 2 * dim];
        let q64 = vec![1.0f64; dim];
        let v64 = vec![1.0f64; 2 * dim];

        for cand in MULTIVEC_COSINE_F32.candidates() {
            let Some(k) = cand.kernel() else { continue };
            let f = k.as_fn();
            // query shorter than query_norms.len() * dim
            assert!(
                std::panic::catch_unwind(|| {
                    let mut s = Vec::new();
                    // SAFETY: `kernel()` checked the host features; the function must reject this
                    // deliberately invalid shape before any raw access.
                    unsafe { f(&q32, &[1.0, 1.0, 1.0], &v32, dim, &mut s) }
                })
                .is_err(),
                "{} must reject short query",
                cand.name()
            );
            // dim == 0
            assert!(
                std::panic::catch_unwind(|| {
                    let mut s = Vec::new();
                    // SAFETY: `kernel()` checked the host features; the function must reject this
                    // deliberately invalid shape before any raw access.
                    unsafe { f(&[], &[], &[], 0, &mut s) }
                })
                .is_err(),
                "{} must reject dim == 0",
                cand.name()
            );
            // row_vals not multiple of dim
            assert!(
                std::panic::catch_unwind(|| {
                    let mut s = Vec::new();
                    // SAFETY: `kernel()` checked the host features; the function must reject this
                    // deliberately invalid shape before any raw access.
                    unsafe { f(&q32, &[1.0], &v32[..dim + 1], dim, &mut s) }
                })
                .is_err(),
                "{} must reject ragged row_vals",
                cand.name()
            );
        }

        for cand in MULTIVEC_COSINE_F64.candidates() {
            let Some(k) = cand.kernel() else { continue };
            let f = k.as_fn();
            assert!(
                std::panic::catch_unwind(|| {
                    let mut s = Vec::new();
                    // SAFETY: `kernel()` checked the host features; the function must reject this
                    // deliberately invalid shape before any raw access.
                    unsafe { f(&q64, &[1.0, 1.0], &v64, dim, &mut s) }
                })
                .is_err(),
                "{} must reject short query",
                cand.name()
            );
            assert!(
                std::panic::catch_unwind(|| {
                    let mut s = Vec::new();
                    // SAFETY: `kernel()` checked the host features; the function must reject this
                    // deliberately invalid shape before any raw access.
                    unsafe { f(&q64, &[1.0], &v64[..dim + 1], dim, &mut s) }
                })
                .is_err(),
                "{} must reject ragged row_vals",
                cand.name()
            );
        }

        for cand in HALF32_NORM.candidates() {
            let Some(k) = cand.kernel() else { continue };
            let f = k.as_fn();
            assert!(
                std::panic::catch_unwind(|| {
                    let mut out = [0.0f32; 3];
                    // SAFETY: `kernel()` checked the host features; the function must reject this
                    // deliberately invalid shape before any raw access.
                    unsafe { f(&v32, dim, &mut out) }
                })
                .is_err(),
                "{} must reject short v_f32",
                cand.name()
            );
        }

        for cand in HALF32_TILE.candidates() {
            let Some(k) = cand.kernel() else { continue };
            let f = k.as_fn();
            // short q_f32
            assert!(
                std::panic::catch_unwind(|| {
                    let mut mk = [i32::MAX; 4];
                    // SAFETY: `kernel()` checked the host features; the function must reject this
                    // deliberately invalid shape before any raw access.
                    unsafe { f(&q32, &[1.0; 4], &v32, &[1.0; 2], dim, &mut mk) }
                })
                .is_err(),
                "{} must reject short q_f32",
                cand.name()
            );
            // short v_f32
            assert!(
                std::panic::catch_unwind(|| {
                    let mut mk = [i32::MAX; 1];
                    // SAFETY: `kernel()` checked the host features; the function must reject this
                    // deliberately invalid shape before any raw access.
                    unsafe { f(&q32, &[1.0], &v32, &[1.0; 5], dim, &mut mk) }
                })
                .is_err(),
                "{} must reject short v_f32",
                cand.name()
            );
            // short min_keys
            assert!(
                std::panic::catch_unwind(|| {
                    let mut mk = [];
                    // SAFETY: `kernel()` checked the host features; the function must reject this
                    // deliberately invalid shape before any raw access.
                    unsafe { f(&q32, &[1.0], &v32, &[1.0; 2], dim, &mut mk) }
                })
                .is_err(),
                "{} must reject short min_keys",
                cand.name()
            );
        }

        #[cfg(target_arch = "x86_64")]
        {
            let q16 = vec![f16::ONE; dim];
            let v16 = vec![f16::ONE; 2 * dim];
            for cand in f16c_x86::F16C_ROW_CANDIDATES {
                let Some(k) = cand.kernel() else { continue };
                let f = k.as_fn();
                assert!(
                    std::panic::catch_unwind(|| {
                        let mut s = Vec::new();
                        // SAFETY: `kernel()` checked host features; invalid shape must panic.
                        unsafe { f(&q16, &[1.0, 1.0], &v16, dim, &mut s) }
                    })
                    .is_err(),
                    "{} must reject short query",
                    cand.name()
                );
                assert!(
                    std::panic::catch_unwind(|| {
                        let mut s = Vec::new();
                        // SAFETY: `kernel()` checked host features; invalid shape must panic.
                        unsafe { f(&[], &[], &[], 0, &mut s) }
                    })
                    .is_err(),
                    "{} must reject dim == 0",
                    cand.name()
                );
                assert!(
                    std::panic::catch_unwind(|| {
                        let mut s = Vec::new();
                        // SAFETY: `kernel()` checked host features; invalid shape must panic.
                        unsafe { f(&q16, &[1.0], &v16[..dim + 1], dim, &mut s) }
                    })
                    .is_err(),
                    "{} must reject ragged row_vals",
                    cand.name()
                );
            }
        }
    }

    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_f16c_multivec_all_candidates_bit_exact() {
        let Some(f16c_pair) = COSINE_F16
            .candidates()
            .iter()
            .find(|c| c.name().contains("f16c"))
            .and_then(|c| c.kernel())
        else {
            return;
        };
        let dims = [1, 7, 8, 9, 16, 17, 32, 33, 128, 131, 256, 768, 4097];
        let shapes = [(1, 3), (2, 1), (3, 5), (9, 17), (35, 19)];
        let mut scratch = Vec::new();
        for &dim in &dims {
            for &(nq, nd) in &shapes {
                let query: Vec<f16> = (0..nq * dim)
                    .map(|i| f16::from_f32(((i % 29) as f32 - 13.5) * 0.0625))
                    .collect();
                let mut row: Vec<f16> = (0..nd * dim)
                    .map(|i| f16::from_f32(((i % 31) as f32 - 14.5) * 0.0625))
                    .collect();
                let q_norms: Vec<f32> = query.chunks_exact(dim).map(norm_l2).collect();

                for inject_edge in [false, true] {
                    if inject_edge {
                        // Zero out the last document token to exercise the fallback path.
                        row[(nd - 1) * dim..].fill(f16::ZERO);
                    }
                    let want = cosine_row_with_pair(&query, &q_norms, &row, dim, |q, qn, v| {
                        f16c_pair.call(q, qn, v)
                    });
                    for cand in f16c_x86::F16C_ROW_CANDIDATES {
                        let Some(k) = cand.kernel() else { continue };
                        // SAFETY: `kernel()` checked host features; shapes match `nq`/`nd`/`dim`.
                        let got = unsafe { (k.as_fn())(&query, &q_norms, &row, dim, &mut scratch) };
                        assert_eq!(
                            got.to_bits(),
                            want.to_bits(),
                            "{} mismatch at dim={dim}, nq={nq}, nd={nd}, edge={inject_edge}: got={:#010x} want={:#010x}",
                            cand.name(),
                            got.to_bits(),
                            want.to_bits()
                        );
                    }
                }
            }
        }
    }

    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    #[test]
    fn test_widen_f16_neon_exhaustive_and_tails() {
        // First 8 inputs (`0x0000..=0x0007`) also catch `lo = lateout(vreg)`
        // aliasing `raw` before `fcvtl2` reads the upper 4 lanes.
        let all_src: Vec<f16> = (0u16..=u16::MAX).map(f16::from_bits).collect();
        let mut got = vec![0.0f32; all_src.len()];
        let k = widen_f16_neon::WIDEN_F16_NEON
            .kernel()
            .expect("baseline NEON available on aarch64");
        // SAFETY: `kernel()` verified NEON; `got.len() == all_src.len()`.
        unsafe { (k.as_fn())(&all_src, &mut got) };
        for (bits, &g) in got.iter().enumerate() {
            let w = all_src[bits].to_f32();
            if w.is_nan() {
                // Do not assert exact NaN payload (compatible with FPCR.DN=1).
                assert!(g.is_nan(), "f16 bits={bits:#06x}: expected NaN, got {g:?}");
            } else {
                assert_eq!(
                    g.to_bits(),
                    w.to_bits(),
                    "f16 bits={bits:#06x}: got={:#010x} want={:#010x}",
                    g.to_bits(),
                    w.to_bits()
                );
            }
        }

        let tail_src: Vec<f16> = (0u16..17).map(|i| f16::from_f32(i as f32 + 0.5)).collect();
        for len in 0..=tail_src.len() {
            let src = &tail_src[..len];
            let mut dst = vec![-9.0f32; src.len()];
            // SAFETY: `kernel()` verified NEON; slice lengths match.
            unsafe { (k.as_fn())(src, &mut dst) };
            let want: Vec<f32> = src.iter().map(|&x| x.to_f32()).collect();
            assert_eq!(dst, want, "tail mismatch for len={len}");
        }
    }

    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    #[test]
    fn test_half32_tile_neon_matches_scalar_bit_exact() {
        let neon = half32_neon::HALF32_TILE_NEON
            .kernel()
            .expect("baseline NEON available on aarch64");
        let scalar = HALF32_TILE_SCALAR
            .kernel()
            .expect("scalar always available");

        for &dim in &[1usize, 7, 31, 32, 33, 63, 64, 128, 129, 768] {
            for &nq in &[1usize, 2, 3, 4, 5, 7, 8, 9] {
                for &n_docs in &[1usize, 2, 3, 5] {
                    let q: Vec<f32> = (0..nq * dim)
                        .map(|i| ((i % 29) as f32 - 14.0) * 0.0625)
                        .collect();
                    let v: Vec<f32> = (0..n_docs * dim)
                        .map(|i| ((i % 31) as f32 - 15.0) * 0.0625)
                        .collect();
                    let qn: Vec<f32> = (0..nq).map(|i| 1.0 + i as f32 * 0.25).collect();
                    let vn: Vec<f32> = (0..n_docs).map(|i| 0.5 + i as f32 * 0.5).collect();
                    let mut got = vec![i32::MAX; nq];
                    let mut want = vec![i32::MAX; nq];
                    // SAFETY: kernel features verified and slice shapes satisfy contract.
                    unsafe {
                        (neon.as_fn())(&q, &qn, &v, &vn, dim, &mut got);
                        (scalar.as_fn())(&q, &qn, &v, &vn, dim, &mut want);
                    }
                    assert_eq!(got, want, "mismatch at dim={dim}, nq={nq}, n_docs={n_docs}");
                }
            }
        }

        // Edge cases (finite + Inf + signed zeros + subnormals + pre-seeded min_keys):
        // must match `HALF32_TILE_SCALAR` bit-for-bit.
        for &dim in &[1usize, 17, 32, 33, 64] {
            let (nq, n_docs) = (5usize, 3usize);
            let special = [
                -0.0_f32,
                0.0,
                1.0,
                -1.0,
                f32::INFINITY,
                f32::NEG_INFINITY,
                f32::MIN_POSITIVE,
                f32::from_bits(1),
                f32::MAX,
                -f32::MAX,
            ];
            let q: Vec<f32> = (0..nq * dim).map(|i| special[i % special.len()]).collect();
            let v: Vec<f32> = (0..n_docs * dim)
                .map(|i| {
                    if i / dim == 1 {
                        -0.0
                    } else {
                        special[(i * 3 + 1) % special.len()]
                    }
                })
                .collect();
            let qn = [1.0, -0.0, 0.0, f32::INFINITY, f32::NAN];
            let vn = [1.0, -1.0, 2.0];
            let seed = [
                i32::MAX,
                f32_to_total_key(-0.0),
                f32_to_total_key(0.0),
                f32_to_total_key(f32::NAN),
                f32_to_total_key(-2.0),
            ];
            let mut got = seed.to_vec();
            let mut want = seed.to_vec();
            // SAFETY: kernel features verified and slice shapes satisfy contract.
            unsafe {
                (neon.as_fn())(&q, &qn, &v, &vn, dim, &mut got);
                (scalar.as_fn())(&q, &qn, &v, &vn, dim, &mut want);
            }
            assert_eq!(got, want, "edge mismatch at dim={dim}");
        }
    }
}

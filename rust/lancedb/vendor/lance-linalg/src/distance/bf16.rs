// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Pure-Rust SIMD pair and 4-row tiled batch kernels for `bf16` vectors.
//!
//! Because IEEE-754 `bf16` is the exact upper 16 bits of `f32`, widening is a
//! lossless left-shift by 16 bits (`vshll_n_u16::<16>` on aarch64 NEON and
//! `_mm256_slli_epi32::<16>` + `_mm256_cvtepu16_epi32` on x86_64 AVX2) with no
//! dependency on `--features fp16kernels`, C FFI, `fp16`, or `f16c`.
//!
//! General-dimension kernels fold `f32` SIMD accumulators into `f64` every
//! 128 or 256 elements (`<= 16` FMAs per lane per block), keeping relative
//! error below `1e-6` even on wide dynamic range vectors while keeping pair
//! and 4-row batch outputs bit-for-bit identical.

#[cfg(target_arch = "aarch64")]
pub(super) mod arm {
    use std::arch::aarch64::*;

    use half::bf16;

    use crate::distance::cosine::CosineKernel;
    use crate::distance::norm_l2::{NormKernel, norm_l2};
    use crate::distance::{BatchKernel, PairKernel};

    /// Loads 4 `bf16` values from `ptr` and widens them to `f32` via NEON shift.
    ///
    /// # Safety
    /// Host must support NEON and `ptr` must be valid for 4 `bf16` values.
    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn load_bf16x4(ptr: *const bf16) -> float32x4_t {
        // SAFETY: Caller guarantees `ptr` is valid for 4 `bf16` values (8 bytes).
        let raw = unsafe { vld1_u16(ptr.cast()) };
        vreinterpretq_f32_u32(vshll_n_u16::<16>(raw))
    }

    /// Loads 8 `bf16` values from `ptr` and widens them into two `f32x4` vectors.
    ///
    /// # Safety
    /// Host must support NEON and `ptr` must be valid for 8 `bf16` values.
    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn load_bf16x8(ptr: *const bf16) -> (float32x4_t, float32x4_t) {
        // SAFETY: Caller guarantees `ptr` is valid for 8 `bf16` values (16 bytes).
        let raw = unsafe { vld1q_u16(ptr.cast()) };
        let lo = vreinterpretq_f32_u32(vshll_n_u16::<16>(vget_low_u16(raw)));
        let hi = vreinterpretq_f32_u32(vshll_high_n_u16::<16>(raw));
        (lo, hi)
    }

    // -------------------------------------------------------------------------
    // L2 distance
    // -------------------------------------------------------------------------

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn l2_batch_bf16_fixed<const N: usize>(x: &[bf16], batch: &[bf16], out: &mut [f32]) {
        // SAFETY: Caller validates `x.len() == N * 8` and `batch.len() == out.len() * N * 8`.
        unsafe {
            let xp = x.as_ptr();
            let q: [(float32x4_t, float32x4_t); N] =
                std::array::from_fn(|k| load_bf16x8(xp.add(k * 8)));
            macro_rules! row_l2 {
                ($yp:expr) => {{
                    let yp: *const bf16 = $yp;
                    let (y0, y1) = load_bf16x8(yp);
                    let d0 = vsubq_f32(q[0].0, y0);
                    let d1 = vsubq_f32(q[0].1, y1);
                    let mut s0 = vmulq_f32(d0, d0);
                    let mut s1 = vmulq_f32(d1, d1);
                    for (k, &(q0, q1)) in q.iter().enumerate().skip(1) {
                        let (yk0, yk1) = load_bf16x8(yp.add(k * 8));
                        let dk0 = vsubq_f32(q0, yk0);
                        let dk1 = vsubq_f32(q1, yk1);
                        s0 = vfmaq_f32(s0, dk0, dk0);
                        s1 = vfmaq_f32(s1, dk1, dk1);
                    }
                    vaddvq_f32(vaddq_f32(s0, s1))
                }};
            }
            let stride = N * 8;
            let (bp, op, num_rows) = (batch.as_ptr(), out.as_mut_ptr(), out.len());
            let mut row = 0;
            while row + 4 <= num_rows {
                let r0 = row_l2!(bp.add(row * stride));
                let r1 = row_l2!(bp.add((row + 1) * stride));
                let r2 = row_l2!(bp.add((row + 2) * stride));
                let r3 = row_l2!(bp.add((row + 3) * stride));
                *op.add(row) = r0;
                *op.add(row + 1) = r1;
                *op.add(row + 2) = r2;
                *op.add(row + 3) = r3;
                row += 4;
            }
            while row < num_rows {
                *op.add(row) = row_l2!(bp.add(row * stride));
                row += 1;
            }
        }
    }

    /// Processes `ROWS` rows of length `dim` with 16-element NEON stepping and
    /// two-level `f64` folding every 128 elements (`<= 16` FMAs/lane per block,
    /// `< 1e-6` rel error).
    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn l2_bf16_tile<const ROWS: usize>(
        xp: *const bf16,
        bp: *const bf16,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !15;
        // SAFETY: NEON is enabled; caller bounds `xp`, `bp`, and `out`.
        unsafe {
            let p: [*const bf16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut tot, mut i) = ([0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 128).min(vec_end);
                let mut acc = [[vdupq_n_f32(0.0); 2]; ROWS];
                while i < block_end {
                    let (q0, q1) = load_bf16x8(xp.add(i));
                    let (q2, q3) = load_bf16x8(xp.add(i + 8));
                    for r in 0..ROWS {
                        let (y0, y1) = load_bf16x8(p[r].add(i));
                        let d0 = vsubq_f32(q0, y0);
                        let d1 = vsubq_f32(q1, y1);
                        acc[r][0] = vfmaq_f32(acc[r][0], d0, d0);
                        acc[r][1] = vfmaq_f32(acc[r][1], d1, d1);
                        let (y2, y3) = load_bf16x8(p[r].add(i + 8));
                        let d2 = vsubq_f32(q2, y2);
                        let d3 = vsubq_f32(q3, y3);
                        acc[r][0] = vfmaq_f32(acc[r][0], d2, d2);
                        acc[r][1] = vfmaq_f32(acc[r][1], d3, d3);
                    }
                    i += 16;
                }
                for r in 0..ROWS {
                    tot[r] += vaddvq_f32(vaddq_f32(acc[r][0], acc[r][1])) as f64;
                }
            }
            if i + 8 <= dim {
                let (q0, q1) = load_bf16x8(xp.add(i));
                for r in 0..ROWS {
                    let (y0, y1) = load_bf16x8(p[r].add(i));
                    let d0 = vsubq_f32(q0, y0);
                    let d1 = vsubq_f32(q1, y1);
                    tot[r] += vaddvq_f32(vaddq_f32(vmulq_f32(d0, d0), vmulq_f32(d1, d1))) as f64;
                }
                i += 8;
            }
            if i + 4 <= dim {
                let q0 = load_bf16x4(xp.add(i));
                for r in 0..ROWS {
                    let y0 = load_bf16x4(p[r].add(i));
                    let d0 = vsubq_f32(q0, y0);
                    tot[r] += vaddvq_f32(vmulq_f32(d0, d0)) as f64;
                }
                i += 4;
            }
            for j in i..dim {
                let q = (*xp.add(j)).to_f32() as f64;
                for r in 0..ROWS {
                    let d = q - (*p[r].add(j)).to_f32() as f64;
                    tot[r] += d * d;
                }
            }
            for (r, &v) in tot.iter().enumerate() {
                *out.add(r) = v as f32;
            }
        }
    }

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn l2_bf16_batch_impl(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
        let num_rows = out.len();
        if num_rows == 0 {
            return;
        }
        let (x, batch) = (&x[..dim], &batch[..num_rows * dim]);
        // SAFETY: NEON is enabled; slice lengths validated above.
        unsafe {
            match dim {
                8 => return l2_batch_bf16_fixed::<1>(x, batch, out),
                16 => return l2_batch_bf16_fixed::<2>(x, batch, out),
                32 => return l2_batch_bf16_fixed::<4>(x, batch, out),
                _ => {}
            }
            let (xp, bp, op) = (x.as_ptr(), batch.as_ptr(), out.as_mut_ptr());
            let mut row = 0;
            while row + 4 <= num_rows {
                l2_bf16_tile::<4>(xp, bp.add(row * dim), dim, op.add(row));
                row += 4;
            }
            while row < num_rows {
                l2_bf16_tile::<1>(xp, bp.add(row * dim), dim, op.add(row));
                row += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(in crate::distance) L2_BF16_NEON: PairKernel<bf16>)]
        #[inline]
        pub(in crate::distance) fn l2_bf16_neon(x: &[bf16], y: &[bf16]) -> f32 {
            let (dim, mut out) = (x.len().min(y.len()), 0.0f32);
            // SAFETY: NEON is enabled; `dim` clamps both slices.
            unsafe {
                l2_bf16_batch_impl(&x[..dim], &y[..dim], dim, std::slice::from_mut(&mut out));
            }
            out
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(in crate::distance) L2_BF16_BATCH_NEON: BatchKernel<bf16>)]
        pub(in crate::distance) fn l2_batch_bf16_neon(
            x: &[bf16],
            batch: &[bf16],
            dim: usize,
            out: &mut [f32],
        ) {
            // SAFETY: NEON is enabled.
            unsafe { l2_bf16_batch_impl(x, batch, dim, out) }
        }
    }

    // -------------------------------------------------------------------------
    // Dot product
    // -------------------------------------------------------------------------

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn dot_batch_bf16_fixed<const N: usize>(x: &[bf16], batch: &[bf16], out: &mut [f32]) {
        // SAFETY: Caller validates `x.len() == N * 8` and `batch.len() == out.len() * N * 8`.
        unsafe {
            let xp = x.as_ptr();
            let q: [(float32x4_t, float32x4_t); N] =
                std::array::from_fn(|k| load_bf16x8(xp.add(k * 8)));
            macro_rules! row_dot {
                ($yp:expr) => {{
                    let yp: *const bf16 = $yp;
                    let (y0, y1) = load_bf16x8(yp);
                    let mut s0 = vmulq_f32(q[0].0, y0);
                    let mut s1 = vmulq_f32(q[0].1, y1);
                    for (k, &(q0, q1)) in q.iter().enumerate().skip(1) {
                        let (yk0, yk1) = load_bf16x8(yp.add(k * 8));
                        s0 = vfmaq_f32(s0, q0, yk0);
                        s1 = vfmaq_f32(s1, q1, yk1);
                    }
                    vaddvq_f32(vaddq_f32(s0, s1))
                }};
            }
            let stride = N * 8;
            let (bp, op, num_rows) = (batch.as_ptr(), out.as_mut_ptr(), out.len());
            let mut row = 0;
            while row + 4 <= num_rows {
                let r0 = row_dot!(bp.add(row * stride));
                let r1 = row_dot!(bp.add((row + 1) * stride));
                let r2 = row_dot!(bp.add((row + 2) * stride));
                let r3 = row_dot!(bp.add((row + 3) * stride));
                *op.add(row) = r0;
                *op.add(row + 1) = r1;
                *op.add(row + 2) = r2;
                *op.add(row + 3) = r3;
                row += 4;
            }
            while row < num_rows {
                *op.add(row) = row_dot!(bp.add(row * stride));
                row += 1;
            }
        }
    }

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn dot_bf16_tile<const ROWS: usize>(
        xp: *const bf16,
        bp: *const bf16,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !15;
        // SAFETY: NEON is enabled; caller bounds `xp`, `bp`, and `out`.
        unsafe {
            let p: [*const bf16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut tot, mut i) = ([0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 128).min(vec_end);
                let mut acc = [[vdupq_n_f32(0.0); 2]; ROWS];
                while i < block_end {
                    let (q0, q1) = load_bf16x8(xp.add(i));
                    let (q2, q3) = load_bf16x8(xp.add(i + 8));
                    for r in 0..ROWS {
                        let (y0, y1) = load_bf16x8(p[r].add(i));
                        acc[r][0] = vfmaq_f32(acc[r][0], q0, y0);
                        acc[r][1] = vfmaq_f32(acc[r][1], q1, y1);
                        let (y2, y3) = load_bf16x8(p[r].add(i + 8));
                        acc[r][0] = vfmaq_f32(acc[r][0], q2, y2);
                        acc[r][1] = vfmaq_f32(acc[r][1], q3, y3);
                    }
                    i += 16;
                }
                for r in 0..ROWS {
                    tot[r] += vaddvq_f32(vaddq_f32(acc[r][0], acc[r][1])) as f64;
                }
            }
            if i + 8 <= dim {
                let (q0, q1) = load_bf16x8(xp.add(i));
                for r in 0..ROWS {
                    let (y0, y1) = load_bf16x8(p[r].add(i));
                    tot[r] += vaddvq_f32(vaddq_f32(vmulq_f32(q0, y0), vmulq_f32(q1, y1))) as f64;
                }
                i += 8;
            }
            if i + 4 <= dim {
                let q0 = load_bf16x4(xp.add(i));
                for r in 0..ROWS {
                    let y0 = load_bf16x4(p[r].add(i));
                    tot[r] += vaddvq_f32(vmulq_f32(q0, y0)) as f64;
                }
                i += 4;
            }
            for j in i..dim {
                let q = (*xp.add(j)).to_f32() as f64;
                for r in 0..ROWS {
                    tot[r] += q * (*p[r].add(j)).to_f32() as f64;
                }
            }
            for (r, &v) in tot.iter().enumerate() {
                *out.add(r) = v as f32;
            }
        }
    }

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn dot_bf16_batch_impl(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
        let num_rows = out.len();
        if num_rows == 0 {
            return;
        }
        let (x, batch) = (&x[..dim], &batch[..num_rows * dim]);
        // SAFETY: NEON is enabled; slice lengths validated above.
        unsafe {
            match dim {
                8 => return dot_batch_bf16_fixed::<1>(x, batch, out),
                16 => return dot_batch_bf16_fixed::<2>(x, batch, out),
                32 => return dot_batch_bf16_fixed::<4>(x, batch, out),
                _ => {}
            }
            let (xp, bp, op) = (x.as_ptr(), batch.as_ptr(), out.as_mut_ptr());
            let mut row = 0;
            while row + 4 <= num_rows {
                dot_bf16_tile::<4>(xp, bp.add(row * dim), dim, op.add(row));
                row += 4;
            }
            while row < num_rows {
                dot_bf16_tile::<1>(xp, bp.add(row * dim), dim, op.add(row));
                row += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(in crate::distance) DOT_BF16_NEON: PairKernel<bf16>)]
        #[inline]
        pub(in crate::distance) fn dot_bf16_neon(x: &[bf16], y: &[bf16]) -> f32 {
            let (dim, mut out) = (x.len().min(y.len()), 0.0f32);
            // SAFETY: NEON is enabled; `dim` clamps both slices.
            unsafe {
                dot_bf16_batch_impl(&x[..dim], &y[..dim], dim, std::slice::from_mut(&mut out));
            }
            out
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(in crate::distance) DOT_BF16_BATCH_NEON: BatchKernel<bf16>)]
        pub(in crate::distance) fn dot_batch_bf16_neon(
            x: &[bf16],
            batch: &[bf16],
            dim: usize,
            out: &mut [f32],
        ) {
            // SAFETY: NEON is enabled.
            unsafe { dot_bf16_batch_impl(x, batch, dim, out) }
        }
    }

    // -------------------------------------------------------------------------
    // Cosine distance
    // -------------------------------------------------------------------------

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn cosine_batch_bf16_fixed<const N: usize>(
        x: &[bf16],
        x_norm: f32,
        batch: &[bf16],
        out: &mut [f32],
    ) {
        // SAFETY: Caller validates `x.len() == N * 8` and `batch.len() == out.len() * N * 8`.
        unsafe {
            let xp = x.as_ptr();
            let q: [(float32x4_t, float32x4_t); N] =
                std::array::from_fn(|k| load_bf16x8(xp.add(k * 8)));
            macro_rules! row_accum {
                ($yp:expr) => {{
                    let yp: *const bf16 = $yp;
                    let (y0, y1) = load_bf16x8(yp);
                    let mut xy0 = vmulq_f32(q[0].0, y0);
                    let mut xy1 = vmulq_f32(q[0].1, y1);
                    let mut yy0 = vmulq_f32(y0, y0);
                    let mut yy1 = vmulq_f32(y1, y1);
                    for (k, &(q0, q1)) in q.iter().enumerate().skip(1) {
                        let (yk0, yk1) = load_bf16x8(yp.add(k * 8));
                        xy0 = vfmaq_f32(xy0, q0, yk0);
                        xy1 = vfmaq_f32(xy1, q1, yk1);
                        yy0 = vfmaq_f32(yy0, yk0, yk0);
                        yy1 = vfmaq_f32(yy1, yk1, yk1);
                    }
                    (
                        vaddvq_f32(vaddq_f32(xy0, xy1)),
                        vaddvq_f32(vaddq_f32(yy0, yy1)),
                    )
                }};
            }
            let stride = N * 8;
            let (bp, op, num_rows) = (batch.as_ptr(), out.as_mut_ptr(), out.len());
            let (xn4, one4) = (vdupq_n_f32(x_norm), vdupq_n_f32(1.0));
            let mut row = 0;
            while row + 4 <= num_rows {
                let (xy0, yy0) = row_accum!(bp.add(row * stride));
                let (xy1, yy1) = row_accum!(bp.add((row + 1) * stride));
                let (xy2, yy2) = row_accum!(bp.add((row + 2) * stride));
                let (xy3, yy3) = row_accum!(bp.add((row + 3) * stride));
                let xy_arr = [xy0, xy1, xy2, xy3];
                let yy_arr = [yy0, yy1, yy2, yy3];
                let xy4 = vld1q_f32(xy_arr.as_ptr());
                let yy4 = vld1q_f32(yy_arr.as_ptr());
                let res = vsubq_f32(one4, vdivq_f32(xy4, vmulq_f32(xn4, vsqrtq_f32(yy4))));
                vst1q_f32(op.add(row), res);
                row += 4;
            }
            while row < num_rows {
                let (xy, yy) = row_accum!(bp.add(row * stride));
                *op.add(row) = 1.0 - xy / (x_norm * yy.sqrt());
                row += 1;
            }
        }
    }

    /// Processes `ROWS` rows of length `dim` with two-level `f64` folding every
    /// 128 elements (`<= 16` FMAs/lane per block, `< 1e-6` rel error).
    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn cosine_bf16_tile<const ROWS: usize>(
        xp: *const bf16,
        x_norm: f32,
        bp: *const bf16,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !7;
        // SAFETY: NEON is enabled; caller bounds `xp`, `bp`, and `out`.
        unsafe {
            let p: [*const bf16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut txy, mut tyy, mut i) = ([0.0f64; ROWS], [0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 128).min(vec_end);
                let mut xy = [[vdupq_n_f32(0.0); 2]; ROWS];
                let mut yy = [[vdupq_n_f32(0.0); 2]; ROWS];
                while i < block_end {
                    let (q0, q1) = load_bf16x8(xp.add(i));
                    for r in 0..ROWS {
                        let (y0, y1) = load_bf16x8(p[r].add(i));
                        xy[r][0] = vfmaq_f32(xy[r][0], q0, y0);
                        xy[r][1] = vfmaq_f32(xy[r][1], q1, y1);
                        yy[r][0] = vfmaq_f32(yy[r][0], y0, y0);
                        yy[r][1] = vfmaq_f32(yy[r][1], y1, y1);
                    }
                    i += 8;
                }
                for r in 0..ROWS {
                    txy[r] += vaddvq_f32(vaddq_f32(xy[r][0], xy[r][1])) as f64;
                    tyy[r] += vaddvq_f32(vaddq_f32(yy[r][0], yy[r][1])) as f64;
                }
            }
            if i + 4 <= dim {
                let q0 = load_bf16x4(xp.add(i));
                for r in 0..ROWS {
                    let y0 = load_bf16x4(p[r].add(i));
                    txy[r] += vaddvq_f32(vmulq_f32(q0, y0)) as f64;
                    tyy[r] += vaddvq_f32(vmulq_f32(y0, y0)) as f64;
                }
                i += 4;
            }
            for j in i..dim {
                let qf = (*xp.add(j)).to_f32() as f64;
                for r in 0..ROWS {
                    let yf = (*p[r].add(j)).to_f32() as f64;
                    txy[r] += qf * yf;
                    tyy[r] += yf * yf;
                }
            }
            let xn = x_norm as f64;
            for r in 0..ROWS {
                *out.add(r) = (1.0 - txy[r] / (xn * tyy[r].sqrt())) as f32;
            }
        }
    }

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn cosine_bf16_batch_impl(
        x: &[bf16],
        x_norm: f32,
        batch: &[bf16],
        dim: usize,
        out: &mut [f32],
    ) {
        let num_rows = out.len();
        if num_rows == 0 {
            return;
        }
        let (x, batch) = (&x[..dim], &batch[..num_rows * dim]);
        // SAFETY: NEON is enabled; slice lengths validated above.
        unsafe {
            match dim {
                8 => return cosine_batch_bf16_fixed::<1>(x, x_norm, batch, out),
                16 => return cosine_batch_bf16_fixed::<2>(x, x_norm, batch, out),
                32 => return cosine_batch_bf16_fixed::<4>(x, x_norm, batch, out),
                _ => {}
            }
            let (xp, bp, op) = (x.as_ptr(), batch.as_ptr(), out.as_mut_ptr());
            let mut row = 0;
            while row + 4 <= num_rows {
                cosine_bf16_tile::<4>(xp, x_norm, bp.add(row * dim), dim, op.add(row));
                row += 4;
            }
            while row < num_rows {
                cosine_bf16_tile::<1>(xp, x_norm, bp.add(row * dim), dim, op.add(row));
                row += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(in crate::distance) COSINE_BF16_NEON: CosineKernel<bf16>)]
        #[inline]
        pub(in crate::distance) fn cosine_bf16_neon(x: &[bf16], x_norm: f32, y: &[bf16]) -> f32 {
            let (dim, mut out) = (x.len().min(y.len()), 0.0f32);
            // SAFETY: NEON is enabled; `dim` clamps both slices.
            unsafe {
                cosine_bf16_batch_impl(
                    &x[..dim],
                    x_norm,
                    &y[..dim],
                    dim,
                    std::slice::from_mut(&mut out),
                );
            }
            out
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(in crate::distance) COSINE_BF16_BATCH_NEON: BatchKernel<bf16>)]
        pub(in crate::distance) fn cosine_batch_bf16_neon(
            x: &[bf16],
            batch: &[bf16],
            dim: usize,
            out: &mut [f32],
        ) {
            // SAFETY: NEON is enabled.
            unsafe { cosine_bf16_batch_impl(x, norm_l2(&x[..dim]), batch, dim, out) }
        }
    }

    // -------------------------------------------------------------------------
    // L2 norm
    // -------------------------------------------------------------------------

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(in crate::distance) NORM_L2_BF16_NEON: NormKernel<bf16>)]
        /// NEON bf16 L2 norm with 8-way unrolled 512-element two-level `f64`
        /// block accumulation (`<= 16` FMAs/lane per block, `< 1e-6` rel error).
        #[inline]
        pub(in crate::distance) fn norm_l2_bf16_neon(vector: &[bf16]) -> f32 {
            let (dim, ptr) = (vector.len(), vector.as_ptr());
            // SAFETY: NEON is enabled; all loads are bounded by `dim`.
            unsafe {
                if matches!(dim, 8 | 16 | 32) {
                    macro_rules! sq8 {
                        ($off:expr) => {{
                            let (v0, v1) = load_bf16x8(ptr.add($off));
                            vfmaq_f32(vmulq_f32(v0, v0), v1, v1)
                        }};
                    }
                    let sum = match dim {
                        8 => sq8!(0),
                        16 => vaddq_f32(sq8!(0), sq8!(8)),
                        _ => vaddq_f32(
                            vaddq_f32(sq8!(0), sq8!(16)),
                            vaddq_f32(sq8!(8), sq8!(24)),
                        ),
                    };
                    return vaddvq_f32(sum).sqrt();
                }
                let (mut total, vec_end, mut i) = (0.0f64, dim & !31, 0);
                while i < vec_end {
                    let block_end = (i + 512).min(vec_end);
                    let mut a0 = vdupq_n_f32(0.0);
                    let mut a1 = vdupq_n_f32(0.0);
                    let mut a2 = vdupq_n_f32(0.0);
                    let mut a3 = vdupq_n_f32(0.0);
                    let mut a4 = vdupq_n_f32(0.0);
                    let mut a5 = vdupq_n_f32(0.0);
                    let mut a6 = vdupq_n_f32(0.0);
                    let mut a7 = vdupq_n_f32(0.0);
                    while i < block_end {
                        let (v0, v1) = load_bf16x8(ptr.add(i));
                        let (v2, v3) = load_bf16x8(ptr.add(i + 8));
                        let (v4, v5) = load_bf16x8(ptr.add(i + 16));
                        let (v6, v7) = load_bf16x8(ptr.add(i + 24));
                        a0 = vfmaq_f32(a0, v0, v0);
                        a1 = vfmaq_f32(a1, v1, v1);
                        a2 = vfmaq_f32(a2, v2, v2);
                        a3 = vfmaq_f32(a3, v3, v3);
                        a4 = vfmaq_f32(a4, v4, v4);
                        a5 = vfmaq_f32(a5, v5, v5);
                        a6 = vfmaq_f32(a6, v6, v6);
                        a7 = vfmaq_f32(a7, v7, v7);
                        i += 32;
                    }
                    let s0123 = vaddq_f32(vaddq_f32(a0, a1), vaddq_f32(a2, a3));
                    let s4567 = vaddq_f32(vaddq_f32(a4, a5), vaddq_f32(a6, a7));
                    total += vaddvq_f32(vaddq_f32(s0123, s4567)) as f64;
                }
                if i + 8 <= dim {
                    let mut r0 = vdupq_n_f32(0.0);
                    let mut r1 = vdupq_n_f32(0.0);
                    while i + 8 <= dim {
                        let (v0, v1) = load_bf16x8(ptr.add(i));
                        r0 = vfmaq_f32(r0, v0, v0);
                        r1 = vfmaq_f32(r1, v1, v1);
                        i += 8;
                    }
                    total += vaddvq_f32(vaddq_f32(r0, r1)) as f64;
                }
                if i + 4 <= dim {
                    let v0 = load_bf16x4(ptr.add(i));
                    total += vaddvq_f32(vmulq_f32(v0, v0)) as f64;
                    i += 4;
                }
                for v in &vector[i..] {
                    let vf = v.to_f32() as f64;
                    total += vf * vf;
                }
                total.sqrt() as f32
            }
        }
    }
}

#[cfg(target_arch = "x86_64")]
pub(super) mod x86 {
    use std::arch::x86_64::*;

    use half::bf16;

    use crate::distance::cosine::CosineKernel;
    use crate::distance::norm_l2::{NormKernel, norm_l2};
    use crate::distance::{BatchKernel, PairKernel};
    use crate::simd::x86::{hsum_add_f64, hsum4_256_ps, hsum256_ps, load_bf16x8};

    // -------------------------------------------------------------------------
    // L2 distance
    // -------------------------------------------------------------------------

    #[inline]
    #[target_feature(enable = "avx2", enable = "fma")]
    unsafe fn l2_batch_bf16_fixed<const N: usize>(x: &[bf16], batch: &[bf16], out: &mut [f32]) {
        // SAFETY: Caller validates `x.len() == N * 8` and `batch.len() == out.len() * N * 8`.
        unsafe {
            let q: [__m256; N] = std::array::from_fn(|k| load_bf16x8(x.as_ptr().add(k * 8)));
            macro_rules! row_l2 {
                ($yp:expr) => {{
                    let yp: *const bf16 = $yp;
                    let d0 = _mm256_sub_ps(q[0], load_bf16x8(yp));
                    let mut s = _mm256_mul_ps(d0, d0);
                    for (k, &qk) in q.iter().enumerate().skip(1) {
                        let dk = _mm256_sub_ps(qk, load_bf16x8(yp.add(k * 8)));
                        s = _mm256_fmadd_ps(dk, dk, s);
                    }
                    s
                }};
            }
            let stride = N * 8;
            let (bp, op, num_rows) = (batch.as_ptr(), out.as_mut_ptr(), out.len());
            let mut row = 0;
            while row + 4 <= num_rows {
                let s0 = row_l2!(bp.add(row * stride));
                let s1 = row_l2!(bp.add((row + 1) * stride));
                let s2 = row_l2!(bp.add((row + 2) * stride));
                let s3 = row_l2!(bp.add((row + 3) * stride));
                _mm_storeu_ps(op.add(row), hsum4_256_ps(s0, s1, s2, s3));
                row += 4;
            }
            while row < num_rows {
                *op.add(row) = hsum256_ps(row_l2!(bp.add(row * stride)));
                row += 1;
            }
        }
    }

    #[inline]
    #[target_feature(enable = "avx2", enable = "fma")]
    unsafe fn l2_bf16_tile<const ROWS: usize>(
        xp: *const bf16,
        bp: *const bf16,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !15;
        // SAFETY: AVX2 and FMA are enabled; caller bounds `xp`, `bp`, and `out`.
        unsafe {
            let p: [*const bf16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut tot, mut i) = ([0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 256).min(vec_end);
                let mut acc = [[_mm256_setzero_ps(); 2]; ROWS];
                while i < block_end {
                    let (q0, q1) = (load_bf16x8(xp.add(i)), load_bf16x8(xp.add(i + 8)));
                    for r in 0..ROWS {
                        let d0 = _mm256_sub_ps(q0, load_bf16x8(p[r].add(i)));
                        let d1 = _mm256_sub_ps(q1, load_bf16x8(p[r].add(i + 8)));
                        acc[r][0] = _mm256_fmadd_ps(d0, d0, acc[r][0]);
                        acc[r][1] = _mm256_fmadd_ps(d1, d1, acc[r][1]);
                    }
                    i += 16;
                }
                hsum_add_f64(&mut tot, &acc.map(|a| _mm256_add_ps(a[0], a[1])));
            }
            if i + 8 <= dim {
                let q = load_bf16x8(xp.add(i));
                let rem = p.map(|pr| {
                    let d = _mm256_sub_ps(q, load_bf16x8(pr.add(i)));
                    _mm256_mul_ps(d, d)
                });
                hsum_add_f64(&mut tot, &rem);
                i += 8;
            }
            if ROWS == 4 && i == dim {
                _mm_storeu_ps(out, _mm256_cvtpd_ps(_mm256_loadu_pd(tot.as_ptr())));
            } else {
                for j in i..dim {
                    let q = (*xp.add(j)).to_f32() as f64;
                    for r in 0..ROWS {
                        let d = q - (*p[r].add(j)).to_f32() as f64;
                        tot[r] += d * d;
                    }
                }
                for (r, &v) in tot.iter().enumerate() {
                    *out.add(r) = v as f32;
                }
            }
        }
    }

    #[inline]
    #[target_feature(enable = "avx2", enable = "fma")]
    unsafe fn l2_bf16_batch_impl(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
        let num_rows = out.len();
        if num_rows == 0 {
            return;
        }
        let (x, batch) = (&x[..dim], &batch[..num_rows * dim]);
        // SAFETY: AVX2 and FMA are enabled; slice lengths validated above.
        unsafe {
            match dim {
                8 => return l2_batch_bf16_fixed::<1>(x, batch, out),
                16 => return l2_batch_bf16_fixed::<2>(x, batch, out),
                32 => return l2_batch_bf16_fixed::<4>(x, batch, out),
                _ => {}
            }
            let (xp, bp, op) = (x.as_ptr(), batch.as_ptr(), out.as_mut_ptr());
            let mut row = 0;
            while row + 4 <= num_rows {
                l2_bf16_tile::<4>(xp, bp.add(row * dim), dim, op.add(row));
                row += 4;
            }
            while row < num_rows {
                l2_bf16_tile::<1>(xp, bp.add(row * dim), dim, op.add(row));
                row += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx2", "fma")]
        #[candidate(pub(in crate::distance) L2_BF16_AVX2: PairKernel<bf16>)]
        #[inline]
        pub(in crate::distance) fn l2_bf16_avx2(x: &[bf16], y: &[bf16]) -> f32 {
            let (dim, mut out) = (x.len().min(y.len()), 0.0f32);
            // SAFETY: AVX2 and FMA are enabled; `dim` clamps both slices.
            unsafe {
                l2_bf16_batch_impl(&x[..dim], &y[..dim], dim, std::slice::from_mut(&mut out));
            }
            out
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx2", "fma")]
        #[candidate(pub(in crate::distance) L2_BF16_BATCH_AVX2: BatchKernel<bf16>)]
        pub(in crate::distance) fn l2_batch_bf16_avx2(
            x: &[bf16],
            batch: &[bf16],
            dim: usize,
            out: &mut [f32],
        ) {
            // SAFETY: AVX2 and FMA are enabled.
            unsafe { l2_bf16_batch_impl(x, batch, dim, out) }
        }
    }

    // -------------------------------------------------------------------------
    // Dot product
    // -------------------------------------------------------------------------

    #[inline]
    #[target_feature(enable = "avx2", enable = "fma")]
    unsafe fn dot_batch_bf16_fixed<const N: usize>(x: &[bf16], batch: &[bf16], out: &mut [f32]) {
        // SAFETY: Caller validates `x.len() == N * 8` and `batch.len() == out.len() * N * 8`.
        unsafe {
            let q: [__m256; N] = std::array::from_fn(|k| load_bf16x8(x.as_ptr().add(k * 8)));
            macro_rules! row_dot {
                ($yp:expr) => {{
                    let yp: *const bf16 = $yp;
                    let mut s = _mm256_mul_ps(q[0], load_bf16x8(yp));
                    for (k, &qk) in q.iter().enumerate().skip(1) {
                        s = _mm256_fmadd_ps(qk, load_bf16x8(yp.add(k * 8)), s);
                    }
                    s
                }};
            }
            let stride = N * 8;
            let (bp, op, num_rows) = (batch.as_ptr(), out.as_mut_ptr(), out.len());
            let mut row = 0;
            while row + 4 <= num_rows {
                let s0 = row_dot!(bp.add(row * stride));
                let s1 = row_dot!(bp.add((row + 1) * stride));
                let s2 = row_dot!(bp.add((row + 2) * stride));
                let s3 = row_dot!(bp.add((row + 3) * stride));
                _mm_storeu_ps(op.add(row), hsum4_256_ps(s0, s1, s2, s3));
                row += 4;
            }
            while row < num_rows {
                *op.add(row) = hsum256_ps(row_dot!(bp.add(row * stride)));
                row += 1;
            }
        }
    }

    #[inline]
    #[target_feature(enable = "avx2", enable = "fma")]
    unsafe fn dot_bf16_tile<const ROWS: usize>(
        xp: *const bf16,
        bp: *const bf16,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !15;
        // SAFETY: AVX2 and FMA are enabled; caller bounds `xp`, `bp`, and `out`.
        unsafe {
            let p: [*const bf16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut tot, mut i) = ([0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 256).min(vec_end);
                let mut acc = [[_mm256_setzero_ps(); 2]; ROWS];
                while i < block_end {
                    let (q0, q1) = (load_bf16x8(xp.add(i)), load_bf16x8(xp.add(i + 8)));
                    for r in 0..ROWS {
                        acc[r][0] = _mm256_fmadd_ps(q0, load_bf16x8(p[r].add(i)), acc[r][0]);
                        acc[r][1] = _mm256_fmadd_ps(q1, load_bf16x8(p[r].add(i + 8)), acc[r][1]);
                    }
                    i += 16;
                }
                hsum_add_f64(&mut tot, &acc.map(|a| _mm256_add_ps(a[0], a[1])));
            }
            if i + 8 <= dim {
                let q = load_bf16x8(xp.add(i));
                let rem = p.map(|pr| _mm256_mul_ps(q, load_bf16x8(pr.add(i))));
                hsum_add_f64(&mut tot, &rem);
                i += 8;
            }
            if ROWS == 4 && i == dim {
                _mm_storeu_ps(out, _mm256_cvtpd_ps(_mm256_loadu_pd(tot.as_ptr())));
            } else {
                for j in i..dim {
                    let q = (*xp.add(j)).to_f32() as f64;
                    for r in 0..ROWS {
                        tot[r] += q * (*p[r].add(j)).to_f32() as f64;
                    }
                }
                for (r, &v) in tot.iter().enumerate() {
                    *out.add(r) = v as f32;
                }
            }
        }
    }

    #[inline]
    #[target_feature(enable = "avx2", enable = "fma")]
    unsafe fn dot_bf16_batch_impl(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
        let num_rows = out.len();
        if num_rows == 0 {
            return;
        }
        let (x, batch) = (&x[..dim], &batch[..num_rows * dim]);
        // SAFETY: AVX2 and FMA are enabled; slice lengths validated above.
        unsafe {
            match dim {
                8 => return dot_batch_bf16_fixed::<1>(x, batch, out),
                16 => return dot_batch_bf16_fixed::<2>(x, batch, out),
                32 => return dot_batch_bf16_fixed::<4>(x, batch, out),
                _ => {}
            }
            let (xp, bp, op) = (x.as_ptr(), batch.as_ptr(), out.as_mut_ptr());
            let mut row = 0;
            while row + 4 <= num_rows {
                dot_bf16_tile::<4>(xp, bp.add(row * dim), dim, op.add(row));
                row += 4;
            }
            while row < num_rows {
                dot_bf16_tile::<1>(xp, bp.add(row * dim), dim, op.add(row));
                row += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx2", "fma")]
        #[candidate(pub(in crate::distance) DOT_BF16_AVX2: PairKernel<bf16>)]
        #[inline]
        pub(in crate::distance) fn dot_bf16_avx2(x: &[bf16], y: &[bf16]) -> f32 {
            let (dim, mut out) = (x.len().min(y.len()), 0.0f32);
            // SAFETY: AVX2 and FMA are enabled; `dim` clamps both slices.
            unsafe {
                dot_bf16_batch_impl(&x[..dim], &y[..dim], dim, std::slice::from_mut(&mut out));
            }
            out
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx2", "fma")]
        #[candidate(pub(in crate::distance) DOT_BF16_BATCH_AVX2: BatchKernel<bf16>)]
        pub(in crate::distance) fn dot_batch_bf16_avx2(
            x: &[bf16],
            batch: &[bf16],
            dim: usize,
            out: &mut [f32],
        ) {
            // SAFETY: AVX2 and FMA are enabled.
            unsafe { dot_bf16_batch_impl(x, batch, dim, out) }
        }
    }

    // -------------------------------------------------------------------------
    // Cosine distance
    // -------------------------------------------------------------------------

    #[inline]
    #[target_feature(enable = "avx2", enable = "fma")]
    unsafe fn cosine_batch_bf16_fixed<const N: usize>(
        x: &[bf16],
        x_norm: f32,
        batch: &[bf16],
        out: &mut [f32],
    ) {
        // SAFETY: Caller validates `x.len() == N * 8` and `batch.len() == out.len() * N * 8`.
        unsafe {
            let q: [__m256; N] = std::array::from_fn(|k| load_bf16x8(x.as_ptr().add(k * 8)));
            macro_rules! accum {
                ($yp:expr) => {{
                    let yp: *const bf16 = $yp;
                    let y0 = load_bf16x8(yp);
                    let (mut xy, mut yy) = (_mm256_mul_ps(q[0], y0), _mm256_mul_ps(y0, y0));
                    for (k, &qk) in q.iter().enumerate().skip(1) {
                        let yk = load_bf16x8(yp.add(k * 8));
                        xy = _mm256_fmadd_ps(qk, yk, xy);
                        yy = _mm256_fmadd_ps(yk, yk, yy);
                    }
                    (xy, yy)
                }};
            }
            let stride = N * 8;
            let (bp, num_rows, mut row) = (batch.as_ptr(), out.len(), 0);
            let (xn4, one4) = (_mm_set1_ps(x_norm), _mm_set1_ps(1.0));
            while row + 4 <= num_rows {
                let (mut xys, mut yys) = ([_mm256_setzero_ps(); 4], [_mm256_setzero_ps(); 4]);
                for r in 0..4 {
                    (xys[r], yys[r]) = accum!(bp.add((row + r) * stride));
                }
                let xy4 = hsum4_256_ps(xys[0], xys[1], xys[2], xys[3]);
                let yy4 = hsum4_256_ps(yys[0], yys[1], yys[2], yys[3]);
                let res = _mm_sub_ps(one4, _mm_div_ps(xy4, _mm_mul_ps(xn4, _mm_sqrt_ps(yy4))));
                _mm_storeu_ps(out.as_mut_ptr().add(row), res);
                row += 4;
            }
            while row < num_rows {
                let (xy, yy) = accum!(bp.add(row * stride));
                out[row] = 1.0 - hsum256_ps(xy) / (x_norm * hsum256_ps(yy).sqrt());
                row += 1;
            }
        }
    }

    #[inline]
    #[target_feature(enable = "avx2", enable = "fma")]
    unsafe fn cosine_bf16_tile<const ROWS: usize>(
        xp: *const bf16,
        x_norm: f32,
        bp: *const bf16,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !7;
        // SAFETY: AVX2 and FMA are enabled; caller bounds `xp`, `bp`, and `out`.
        unsafe {
            let p: [*const bf16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut txy, mut tyy, mut i) = ([0.0f64; ROWS], [0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 128).min(vec_end);
                let (mut xy, mut yy) = ([_mm256_setzero_ps(); ROWS], [_mm256_setzero_ps(); ROWS]);
                while i < block_end {
                    let q = load_bf16x8(xp.add(i));
                    for r in 0..ROWS {
                        let y = load_bf16x8(p[r].add(i));
                        xy[r] = _mm256_fmadd_ps(q, y, xy[r]);
                        yy[r] = _mm256_fmadd_ps(y, y, yy[r]);
                    }
                    i += 8;
                }
                hsum_add_f64(&mut txy, &xy);
                hsum_add_f64(&mut tyy, &yy);
            }
            if ROWS == 4 && i == dim {
                let (xy, yy) = (_mm256_loadu_pd(txy.as_ptr()), _mm256_loadu_pd(tyy.as_ptr()));
                let den = _mm256_mul_pd(_mm256_set1_pd(x_norm as f64), _mm256_sqrt_pd(yy));
                let res = _mm256_sub_pd(_mm256_set1_pd(1.0), _mm256_div_pd(xy, den));
                _mm_storeu_ps(out, _mm256_cvtpd_ps(res));
            } else {
                for j in i..dim {
                    let qf = (*xp.add(j)).to_f32() as f64;
                    for r in 0..ROWS {
                        let yf = (*p[r].add(j)).to_f32() as f64;
                        txy[r] += qf * yf;
                        tyy[r] += yf * yf;
                    }
                }
                for r in 0..ROWS {
                    *out.add(r) = (1.0 - txy[r] / ((x_norm as f64) * tyy[r].sqrt())) as f32;
                }
            }
        }
    }

    #[inline]
    #[target_feature(enable = "avx2", enable = "fma")]
    unsafe fn cosine_bf16_batch_impl(
        x: &[bf16],
        x_norm: f32,
        batch: &[bf16],
        dim: usize,
        out: &mut [f32],
    ) {
        let num_rows = out.len();
        if num_rows == 0 {
            return;
        }
        let (x, batch) = (&x[..dim], &batch[..num_rows * dim]);
        // SAFETY: AVX2 and FMA are enabled; slice lengths validated above.
        unsafe {
            match dim {
                8 => return cosine_batch_bf16_fixed::<1>(x, x_norm, batch, out),
                16 => return cosine_batch_bf16_fixed::<2>(x, x_norm, batch, out),
                32 => return cosine_batch_bf16_fixed::<4>(x, x_norm, batch, out),
                _ => {}
            }
            let (xp, bp, op) = (x.as_ptr(), batch.as_ptr(), out.as_mut_ptr());
            let mut row = 0;
            while row + 4 <= num_rows {
                cosine_bf16_tile::<4>(xp, x_norm, bp.add(row * dim), dim, op.add(row));
                row += 4;
            }
            while row < num_rows {
                cosine_bf16_tile::<1>(xp, x_norm, bp.add(row * dim), dim, op.add(row));
                row += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx2", "fma")]
        #[candidate(pub(in crate::distance) COSINE_BF16_AVX2: CosineKernel<bf16>)]
        #[inline]
        pub(in crate::distance) fn cosine_bf16_avx2(x: &[bf16], x_norm: f32, y: &[bf16]) -> f32 {
            let (dim, mut out) = (x.len().min(y.len()), 0.0f32);
            // SAFETY: AVX2 and FMA are enabled; `dim` clamps both slices.
            unsafe {
                cosine_bf16_batch_impl(
                    &x[..dim],
                    x_norm,
                    &y[..dim],
                    dim,
                    std::slice::from_mut(&mut out),
                );
            }
            out
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx2", "fma")]
        #[candidate(pub(in crate::distance) COSINE_BF16_BATCH_AVX2: BatchKernel<bf16>)]
        pub(in crate::distance) fn cosine_batch_bf16_avx2(
            x: &[bf16],
            batch: &[bf16],
            dim: usize,
            out: &mut [f32],
        ) {
            // SAFETY: AVX2 and FMA are enabled.
            unsafe { cosine_bf16_batch_impl(x, norm_l2(&x[..dim]), batch, dim, out) }
        }
    }

    // -------------------------------------------------------------------------
    // L2 norm
    // -------------------------------------------------------------------------

    lance_core::target_kernel! {
        #[target_features("avx2", "fma")]
        #[candidate(pub(in crate::distance) NORM_L2_BF16_AVX2: NormKernel<bf16>)]
        /// AVX2 + FMA bf16 L2 norm with 4x-unrolled 256-element two-level `f64`
        /// block accumulation (`<= 8` FMAs/lane per block, `< 1e-6` rel error).
        #[inline]
        pub(in crate::distance) fn norm_l2_bf16_avx2(vector: &[bf16]) -> f32 {
            let (dim, ptr) = (vector.len(), vector.as_ptr());
            // SAFETY: AVX2 and FMA are enabled; all loads are bounded by `dim`.
            unsafe {
                if matches!(dim, 8 | 16 | 32) {
                    macro_rules! sq {
                        ($o:expr) => {{
                            let v = load_bf16x8(ptr.add($o));
                            _mm256_mul_ps(v, v)
                        }};
                    }
                    let sum = match dim {
                        8 => sq!(0),
                        16 => _mm256_add_ps(sq!(0), sq!(8)),
                        _ => _mm256_add_ps(
                            _mm256_add_ps(sq!(0), sq!(16)),
                            _mm256_add_ps(sq!(8), sq!(24)),
                        ),
                    };
                    return hsum256_ps(sum).sqrt();
                }
                let (mut total, vec_end, mut i) = (0.0f64, dim & !31, 0);
                while i < vec_end {
                    let block_end = (i + 256).min(vec_end);
                    let mut a = [_mm256_setzero_ps(); 4];
                    while i < block_end {
                        for (u, slot) in a.iter_mut().enumerate() {
                            let v = load_bf16x8(ptr.add(i + u * 8));
                            *slot = _mm256_fmadd_ps(v, v, *slot);
                        }
                        i += 32;
                    }
                    total += hsum256_ps(_mm256_add_ps(
                        _mm256_add_ps(a[0], a[1]),
                        _mm256_add_ps(a[2], a[3]),
                    )) as f64;
                }
                if i + 8 <= dim {
                    let mut rem = _mm256_setzero_ps();
                    while i + 8 <= dim {
                        let v = load_bf16x8(ptr.add(i));
                        rem = _mm256_fmadd_ps(v, v, rem);
                        i += 8;
                    }
                    total += hsum256_ps(rem) as f64;
                }
                for v in &vector[i..] {
                    let vf = v.to_f32() as f64;
                    total += vf * vf;
                }
                total.sqrt() as f32
            }
        }
    }
}

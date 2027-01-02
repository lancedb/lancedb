// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Cosine distance
//!
//! <https://en.wikipedia.org/wiki/Cosine_similarity>
//!
//! `bf16, f16, f32, f64` types are supported.

use std::sync::Arc;

use arrow_array::{Array, FixedSizeListArray, Float32Array};
use half::{bf16, f16};

use super::{
    BatchKernel, Dot, Normalize, assert_batch_output_layout, assert_equal_lengths,
    dot::dot,
    norm_l2::{norm_l2, norm_l2_impl},
};
use crate::Result;
#[cfg(not(target_arch = "x86_64"))]
use crate::simd::{
    FloatSimd, SIMD,
    f32::{f32x8, f32x16},
};

/// Cosine Distance
pub trait Cosine: Dot + Normalize {
    /// Cosine distance between two vectors.
    #[inline]
    fn cosine(x: &[Self], other: &[Self]) -> f32 {
        let x_norm = norm_l2(x);
        Self::cosine_fast(x, x_norm, other)
    }

    /// Fast cosine function, that assumes that the norm of the first vector is already known.
    #[inline]
    fn cosine_fast(x: &[Self], x_norm: f32, y: &[Self]) -> f32 {
        cosine_scalar(x, x_norm, y)
    }

    /// Cosine between two vectors, with the L2 norms of both vectors already known.
    #[inline]
    fn cosine_with_norms(x: &[Self], x_norm: f32, y_norm: f32, y: &[Self]) -> f32 {
        cosine_scalar_fast(x, x_norm, y, y_norm)
    }

    /// Writes the cosine distance from `x` to each `dimension`-sized vector
    /// in `batch` into the matching element of `output`.
    ///
    /// The default computes the norm of `x` once and calls
    /// [`Cosine::cosine_fast`] per vector. `f32` and `f16` override it with
    /// one batch kernel call.
    ///
    /// # Panics
    ///
    /// Panics if `x.len() != dimension`, if `batch.len()` is not a multiple of
    /// `dimension`, or if `output.len() != batch.len() / dimension`.
    fn cosine_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        let x_norm = norm_l2(x);
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = Self::cosine_fast(x, x_norm, y);
        }
    }

    /// Writes the cosine distance from `x` (whose L2 norm is `x_norm`) to each
    /// `dimension`-sized vector in `batch` (whose L2 norms are `y_norms`) into
    /// the matching element of `output`.
    ///
    /// The default validates the slice layouts and calls
    /// [`Cosine::cosine_with_norms`] per vector. `bf16`, `f16`, `f32`, and
    /// `f64` override it to hoist dispatch and reuse batch kernels.
    ///
    /// # Panics
    ///
    /// Panics if `dimension == 0`, if `x.len() != dimension`, if `batch.len()`
    /// is not a multiple of `dimension`, if `y_norms.len() != output.len()`, or
    /// if `output.len() != batch.len() / dimension`.
    ///
    /// ```
    /// # use lance_linalg::distance::Cosine;
    /// let mut distances = [0.0; 2];
    /// f32::cosine_with_norms_batch_into(
    ///     &[1.0, 0.0],
    ///     1.0,
    ///     &[2.0, 0.0, 0.0, 3.0],
    ///     &[2.0, 3.0],
    ///     2,
    ///     &mut distances,
    /// );
    /// assert_eq!(distances, [0.0, 1.0]);
    /// ```
    fn cosine_with_norms_batch_into(
        x: &[Self],
        x_norm: f32,
        batch: &[Self],
        y_norms: &[f32],
        dimension: usize,
        output: &mut [f32],
    ) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        assert_equal_lengths(y_norms.len(), output.len());
        for ((distance, &y_norm), y) in output
            .iter_mut()
            .zip(y_norms)
            .zip(batch.chunks_exact(dimension))
        {
            *distance = Self::cosine_with_norms(x, x_norm, y_norm, y);
        }
    }
}

impl Cosine for u8 {
    #[inline]
    fn cosine(x: &[Self], other: &[Self]) -> f32 {
        super::cosine_u8::cosine_u8(x, other)
    }
}

/// Cosine distance from `x`, whose L2 norm is `x_norm`, to `y`.
pub(super) type CosineKernel<T> = unsafe fn(&[T], f32, &[T]) -> f32;

/// Cosine distance between `x` and `y` given both L2 norms, in the argument
/// order of [`Cosine::cosine_with_norms`].
type CosineWithNormsKernel = unsafe fn(&[f32], f32, f32, &[f32]) -> f32;

/// Batched cosine distance with precomputed norms for `x` and every row in `batch`.
type CosineWithNormsBatchKernel<T = f32> = unsafe fn(&[T], f32, &[T], &[f32], usize, &mut [f32]);

impl Cosine for bf16 {
    fn cosine_fast(x: &[Self], x_norm: f32, y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        COSINE_BF16.get().call(x, x_norm, y)
    }

    fn cosine_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        COSINE_BF16_BATCH.get().call(x, batch, dimension, output);
    }

    fn cosine_with_norms_batch_into(
        x: &[Self],
        x_norm: f32,
        batch: &[Self],
        y_norms: &[f32],
        dimension: usize,
        output: &mut [f32],
    ) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        assert_equal_lengths(y_norms.len(), output.len());
        Self::dot_batch_into(x, batch, dimension, output);
        for (distance, &y_norm) in output.iter_mut().zip(y_norms) {
            *distance = 1.0 - (*distance / (x_norm * y_norm));
        }
    }
}

impl Cosine for f16 {
    fn cosine_fast(x: &[Self], x_norm: f32, y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        COSINE_F16.get().call(x, x_norm, y)
    }

    fn cosine_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        #[cfg(any(
            target_arch = "x86_64",
            all(target_arch = "aarch64", target_endian = "little")
        ))]
        COSINE_F16_BATCH.get().call(x, batch, dimension, output);
        #[cfg(not(any(
            target_arch = "x86_64",
            all(target_arch = "aarch64", target_endian = "little")
        )))]
        {
            let (x_norm, kernel) = (norm_l2(x), COSINE_F16.get());
            for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *distance = kernel.call(x, x_norm, y);
            }
        }
    }

    fn cosine_with_norms_batch_into(
        x: &[Self],
        x_norm: f32,
        batch: &[Self],
        y_norms: &[f32],
        dimension: usize,
        output: &mut [f32],
    ) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        assert_equal_lengths(y_norms.len(), output.len());
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            COSINE_WITH_NORMS_F16_BATCH
                .get()
                .call(x, x_norm, batch, y_norms, dimension, output);
        }
        #[cfg(not(all(target_arch = "aarch64", target_endian = "little")))]
        {
            Self::dot_batch_into(x, batch, dimension, output);
            for (distance, &y_norm) in output.iter_mut().zip(y_norms) {
                *distance = 1.0 - (*distance / (x_norm * y_norm));
            }
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[inline]
pub(super) fn cosine_f16_uses_f16c() -> bool {
    COSINE_F16.selected().name() == x86::COSINE_F16_F16C.name()
}

lance_core::dispatch! {
    pub(super) static COSINE_F16: Dispatch<CosineKernel<f16>> = &[
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        half_c::COSINE_F16_AVX512,
        #[cfg(target_arch = "x86_64")]
        x86::COSINE_F16_F16C,
        #[cfg(all(kernel_support = "half", target_arch = "aarch64"))]
        half_c::COSINE_F16_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::COSINE_F16_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::COSINE_F16_LSX,
        COSINE_F16_SCALAR,
    ];
}

#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_endian = "little")
))]
lance_core::dispatch! {
    /// Batch cosine dispatch for f16 on x86_64 and aarch64 little-endian,
    /// mirroring [`COSINE_F16`].
    pub(super) static COSINE_F16_BATCH: Dispatch<BatchKernel<f16>> = &[
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        half_c::COSINE_F16_BATCH_AVX512,
        #[cfg(target_arch = "x86_64")]
        x86::COSINE_F16_BATCH_F16C,
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        neon::COSINE_F16_BATCH_NEON,
        COSINE_F16_BATCH_SCALAR,
    ];
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
lance_core::dispatch! {
    /// Batch cached-norm cosine dispatch for `f16` on aarch64 little-endian.
    static COSINE_WITH_NORMS_F16_BATCH: Dispatch<CosineWithNormsBatchKernel<f16>> = &[
        neon::COSINE_WITH_NORMS_F16_BATCH_NEON,
        COSINE_WITH_NORMS_F16_BATCH_SCALAR,
    ];
}

lance_core::dispatch! {
    pub(super) static COSINE_BF16: Dispatch<CosineKernel<bf16>> = &[
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        half_c::COSINE_BF16_AVX512,
        #[cfg(target_arch = "x86_64")]
        super::bf16::x86::COSINE_BF16_AVX2,
        #[cfg(target_arch = "aarch64")]
        super::bf16::arm::COSINE_BF16_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::COSINE_BF16_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::COSINE_BF16_LSX,
        COSINE_BF16_SCALAR,
    ];
}

lance_core::dispatch! {
    /// Batch cosine dispatch for `bf16`, mirroring [`COSINE_BF16`].
    pub(super) static COSINE_BF16_BATCH: Dispatch<BatchKernel<bf16>> = &[
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        half_c::COSINE_BF16_BATCH_AVX512,
        #[cfg(target_arch = "x86_64")]
        super::bf16::x86::COSINE_BF16_BATCH_AVX2,
        #[cfg(target_arch = "aarch64")]
        super::bf16::arm::COSINE_BF16_BATCH_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::COSINE_BF16_BATCH_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::COSINE_BF16_BATCH_LSX,
        COSINE_BF16_BATCH_SCALAR,
    ];
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_F16_SCALAR: CosineKernel<f16>)]
    pub(super) fn cosine_f16_scalar(x: &[f16], x_norm: f32, y: &[f16]) -> f32 {
        cosine_scalar(x, x_norm, y)
    }
}

#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_endian = "little")
))]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_F16_BATCH_SCALAR: BatchKernel<f16>)]
    fn cosine_batch_f16_scalar(x: &[f16], batch: &[f16], dimension: usize, output: &mut [f32]) {
        let (x, x_norm) = (&x[..dimension], norm_l2(&x[..dimension]));
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = cosine_scalar(x, x_norm, y);
        }
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_WITH_NORMS_F16_BATCH_SCALAR: CosineWithNormsBatchKernel<f16>)]
    fn cosine_with_norms_batch_f16_scalar(
        x: &[f16],
        x_norm: f32,
        batch: &[f16],
        y_norms: &[f32],
        dimension: usize,
        output: &mut [f32],
    ) {
        let x = &x[..dimension];
        for ((distance, &y_norm), y) in output
            .iter_mut()
            .zip(y_norms)
            .zip(batch.chunks_exact(dimension))
        {
            *distance = cosine_scalar_fast(x, x_norm, y, y_norm);
        }
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_BF16_SCALAR: CosineKernel<bf16>)]
    pub(super) fn cosine_bf16_scalar(x: &[bf16], x_norm: f32, y: &[bf16]) -> f32 {
        cosine_scalar(x, x_norm, y)
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_BF16_BATCH_SCALAR: BatchKernel<bf16>)]
    fn cosine_batch_bf16_scalar(x: &[bf16], batch: &[bf16], dimension: usize, output: &mut [f32]) {
        let (x, x_norm) = (&x[..dimension], norm_l2(&x[..dimension]));
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = cosine_scalar(x, x_norm, y);
        }
    }
}

/// The `cosine_f16` and `cosine_bf16` functions in f16.c and bf16.c. build.rs
/// compiles each file once per SIMD level, suffixing the symbols with the level.
#[cfg(any(
    all(
        kernel_support = "half",
        any(target_arch = "aarch64", target_arch = "loongarch64")
    ),
    all(
        target_arch = "x86_64",
        any(kernel_support = "avx512_f16", kernel_support = "avx512_bf16")
    )
))]
mod half_c {
    #[cfg(any(
        all(kernel_support = "avx512_bf16", target_arch = "x86_64"),
        target_arch = "loongarch64"
    ))]
    use half::bf16;
    #[cfg(any(
        all(kernel_support = "avx512_f16", target_arch = "x86_64"),
        target_arch = "aarch64",
        target_arch = "loongarch64"
    ))]
    use half::f16;

    use super::CosineKernel;

    mod ffi {
        #[cfg(any(
            all(kernel_support = "avx512_bf16", target_arch = "x86_64"),
            target_arch = "loongarch64"
        ))]
        use half::bf16;
        #[cfg(any(
            all(kernel_support = "avx512_f16", target_arch = "x86_64"),
            target_arch = "aarch64",
            target_arch = "loongarch64"
        ))]
        use half::f16;

        unsafe extern "C" {
            #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
            pub fn cosine_f16_avx512(
                x: *const f16,
                x_norm: f32,
                y: *const f16,
                dimension: u32,
            ) -> f32;
            #[cfg(target_arch = "aarch64")]
            pub fn cosine_f16_neon(
                x: *const f16,
                x_norm: f32,
                y: *const f16,
                dimension: u32,
            ) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn cosine_f16_lasx(
                x: *const f16,
                x_norm: f32,
                y: *const f16,
                dimension: u32,
            ) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn cosine_f16_lsx(x: *const f16, x_norm: f32, y: *const f16, dimension: u32)
            -> f32;

            #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
            pub fn cosine_bf16_avx512(
                x: *const bf16,
                x_norm: f32,
                y: *const bf16,
                dimension: u32,
            ) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn cosine_bf16_lasx(
                x: *const bf16,
                x_norm: f32,
                y: *const bf16,
                dimension: u32,
            ) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn cosine_bf16_lsx(
                x: *const bf16,
                x_norm: f32,
                y: *const bf16,
                dimension: u32,
            ) -> f32;
        }
    }

    half_c_kernels! {
        fn (x: &[f16], x_norm: f32, y: &[f16]) -> f32
            => (x.as_ptr(), x_norm, y.as_ptr(), x.len().min(y.len()) as u32);
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        COSINE_F16_AVX512: CosineKernel<f16> = cosine_f16_avx512("avx512fp16");
        #[cfg(target_arch = "aarch64")]
        COSINE_F16_NEON: CosineKernel<f16> = cosine_f16_neon("neon", "fp16");
        #[cfg(target_arch = "loongarch64")]
        COSINE_F16_LASX: CosineKernel<f16> = cosine_f16_lasx("lasx");
        #[cfg(target_arch = "loongarch64")]
        COSINE_F16_LSX: CosineKernel<f16> = cosine_f16_lsx("lsx");
    }

    #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
    lance_core::target_kernel! {
        #[target_features("avx512fp16")]
        #[candidate(pub(super) COSINE_F16_BATCH_AVX512: crate::distance::BatchKernel<f16>)]
        fn cosine_batch_f16_avx512(x: &[f16], batch: &[f16], dim: usize, out: &mut [f32]) {
            let (x, x_norm) = (&x[..dim], super::norm_l2(&x[..dim]));
            for (slot, y) in out.iter_mut().zip(batch.chunks_exact(dim)) {
                *slot = cosine_f16_avx512(x, x_norm, y);
            }
        }
    }

    half_c_kernels! {
        fn (x: &[bf16], x_norm: f32, y: &[bf16]) -> f32
            => (x.as_ptr(), x_norm, y.as_ptr(), x.len().min(y.len()) as u32);
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        COSINE_BF16_AVX512: CosineKernel<bf16> = cosine_bf16_avx512("avx512fp16", "avx512bf16");
        #[cfg(target_arch = "loongarch64")]
        COSINE_BF16_LASX: CosineKernel<bf16> = cosine_bf16_lasx("lasx");
        #[cfg(target_arch = "loongarch64")]
        COSINE_BF16_LSX: CosineKernel<bf16> = cosine_bf16_lsx("lsx");
    }

    #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
    lance_core::target_kernel! {
        #[target_features("avx512fp16", "avx512bf16")]
        #[candidate(pub(super) COSINE_BF16_BATCH_AVX512: crate::distance::BatchKernel<bf16>)]
        fn cosine_batch_bf16_avx512(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
            let (x, x_norm) = (&x[..dim], super::norm_l2(&x[..dim]));
            for (slot, y) in out.iter_mut().zip(batch.chunks_exact(dim)) {
                *slot = cosine_bf16_avx512(x, x_norm, y);
            }
        }
    }

    #[cfg(target_arch = "loongarch64")]
    lance_core::target_kernel! {
        #[target_features("lasx")]
        #[candidate(pub(super) COSINE_BF16_BATCH_LASX: crate::distance::BatchKernel<bf16>)]
        fn cosine_batch_bf16_lasx(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
            let (x, x_norm) = (&x[..dim], super::norm_l2(&x[..dim]));
            for (slot, y) in out.iter_mut().zip(batch.chunks_exact(dim)) {
                *slot = cosine_bf16_lasx(x, x_norm, y);
            }
        }
    }

    #[cfg(target_arch = "loongarch64")]
    lance_core::target_kernel! {
        #[target_features("lsx")]
        #[candidate(pub(super) COSINE_BF16_BATCH_LSX: crate::distance::BatchKernel<bf16>)]
        fn cosine_batch_bf16_lsx(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
            let (x, x_norm) = (&x[..dim], super::norm_l2(&x[..dim]));
            for (slot, y) in out.iter_mut().zip(batch.chunks_exact(dim)) {
                *slot = cosine_bf16_lsx(x, x_norm, y);
            }
        }
    }

    // Each candidate must require what build.rs compiled its object for.
    #[cfg(all(target_arch = "x86_64", kernel_support = "avx512_f16"))]
    const _: () = {
        use crate::distance::half_c_objects::{SAPPHIRE_RAPIDS_F16, same_features};
        assert!(same_features(
            COSINE_F16_AVX512.features(),
            SAPPHIRE_RAPIDS_F16
        ));
    };
    #[cfg(all(target_arch = "x86_64", kernel_support = "avx512_bf16"))]
    const _: () = {
        use crate::distance::half_c_objects::{SAPPHIRE_RAPIDS_BF16, same_features};
        assert!(same_features(
            COSINE_BF16_AVX512.features(),
            SAPPHIRE_RAPIDS_BF16
        ));
        assert!(same_features(
            COSINE_BF16_BATCH_AVX512.features(),
            SAPPHIRE_RAPIDS_BF16
        ));
    };
    #[cfg(target_arch = "aarch64")]
    const _: () = {
        use crate::distance::half_c_objects::{ARMV8_2_FP16, same_features};
        assert!(same_features(COSINE_F16_NEON.features(), ARMV8_2_FP16));
    };
    #[cfg(target_arch = "loongarch64")]
    const _: () = {
        use crate::distance::half_c_objects::{LASX, LSX, same_features};
        assert!(same_features(COSINE_F16_LASX.features(), LASX));
        assert!(same_features(COSINE_BF16_LASX.features(), LASX));
        assert!(same_features(COSINE_BF16_BATCH_LASX.features(), LASX));
        assert!(same_features(COSINE_F16_LSX.features(), LSX));
        assert!(same_features(COSINE_BF16_LSX.features(), LSX));
        assert!(same_features(COSINE_BF16_BATCH_LSX.features(), LSX));
    };
}

impl Cosine for f32 {
    #[inline]
    fn cosine_fast(x: &[Self], x_norm: Self, other: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), other.len());
        COSINE_F32.get().call(x, x_norm, other)
    }

    #[inline]
    fn cosine_with_norms(x: &[Self], x_norm: Self, y_norm: Self, y: &[Self]) -> Self {
        assert_equal_lengths(x.len(), y.len());
        COSINE_WITH_NORMS_F32.get().call(x, x_norm, y_norm, y)
    }

    fn cosine_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        COSINE_F32_BATCH.get().call(x, batch, dimension, output);
    }

    fn cosine_with_norms_batch_into(
        x: &[Self],
        x_norm: f32,
        batch: &[Self],
        y_norms: &[f32],
        dimension: usize,
        output: &mut [f32],
    ) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        assert_equal_lengths(y_norms.len(), output.len());
        COSINE_WITH_NORMS_F32_BATCH
            .get()
            .call(x, x_norm, batch, y_norms, dimension, output);
    }
}

impl Cosine for f64 {
    #[inline]
    fn cosine_fast(x: &[Self], x_norm: f32, y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        COSINE_F64.get().call(x, x_norm, y)
    }

    fn cosine_with_norms_batch_into(
        x: &[Self],
        x_norm: f32,
        batch: &[Self],
        y_norms: &[f32],
        dimension: usize,
        output: &mut [f32],
    ) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        assert_equal_lengths(y_norms.len(), output.len());
        Self::dot_batch_into(x, batch, dimension, output);
        for (distance, &y_norm) in output.iter_mut().zip(y_norms) {
            *distance = 1.0 - (*distance / (x_norm * y_norm));
        }
    }
}

lance_core::dispatch! {
    pub(super) static COSINE_F32: Dispatch<CosineKernel<f32>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::COSINE_F32_AVX512,
                x86::COSINE_F32_AVX_FMA,
                x86::COSINE_F32_AVX,
                COSINE_F32_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[COSINE_F32_PORTABLE]
        }
    };
}

lance_core::dispatch! {
    static COSINE_WITH_NORMS_F32: Dispatch<CosineWithNormsKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::COSINE_WITH_NORMS_F32_AVX512,
                x86::COSINE_WITH_NORMS_F32_AVX_FMA,
                x86::COSINE_WITH_NORMS_F32_AVX,
                COSINE_WITH_NORMS_F32_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[COSINE_WITH_NORMS_F32_PORTABLE]
        }
    };
}

lance_core::dispatch! {
    /// Batch cached-norm cosine dispatch for `f32`, mirroring
    /// [`COSINE_WITH_NORMS_F32`] so dispatch and length checks run once per
    /// batch while preserving each tier's exact reduction tree.
    static COSINE_WITH_NORMS_F32_BATCH: Dispatch<CosineWithNormsBatchKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::COSINE_WITH_NORMS_F32_BATCH_AVX512,
                x86::COSINE_WITH_NORMS_F32_BATCH_AVX_FMA,
                x86::COSINE_WITH_NORMS_F32_BATCH_AVX,
                COSINE_WITH_NORMS_F32_BATCH_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[COSINE_WITH_NORMS_F32_BATCH_PORTABLE]
        }
    };
}

lance_core::dispatch! {
    /// Unlike `L2_F32_BATCH`, this has an AVX-512 candidate: Haswell builds
    /// have always used the AVX-512 kernel on AVX-512 hosts outside the 8- and
    /// 16-dimension paths. Keeping those results means Haswell builds select
    /// at runtime, at one indirect call per batch.
    static COSINE_F32_BATCH: Dispatch<BatchKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::COSINE_F32_BATCH_AVX512,
                x86::COSINE_F32_BATCH_AVX_FMA,
                x86::COSINE_F32_BATCH_AVX,
                COSINE_F32_BATCH_PORTABLE,
            ]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[neon::COSINE_F32_BATCH_NEON, COSINE_F32_BATCH_PORTABLE]
        }
        #[cfg(not(any(
            target_arch = "x86_64",
            all(target_arch = "aarch64", target_endian = "little")
        )))]
        {
            &[COSINE_F32_BATCH_PORTABLE]
        }
    };
}

lance_core::dispatch! {
    pub(super) static COSINE_F64: Dispatch<CosineKernel<f64>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::COSINE_F64_AVX512,
                x86::COSINE_F64_AVX_FMA,
                x86::COSINE_F64_AVX,
                COSINE_F64_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[COSINE_F64_PORTABLE]
        }
    };
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_F32_PORTABLE: CosineKernel<f32>)]
    #[inline]
    pub(super) fn cosine_f32_portable(x: &[f32], x_norm: f32, y: &[f32]) -> f32 {
        let xy = dot(x, y);
        let yy = dot(y, y);
        if cosine_f32_norm_in_range(x_norm * x_norm, x.len())
            && cosine_f32_norm_in_range(yy, y.len())
            && xy.is_finite()
        {
            // Preserve the portable kernel's multiplication order.
            1.0 - xy / (x_norm * yy.sqrt())
        } else {
            cosine_f32_wide(x, y)
        }
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_WITH_NORMS_F32_PORTABLE: CosineWithNormsKernel)]
    #[inline]
    fn cosine_with_norms_f32_portable(x: &[f32], x_norm: f32, y_norm: f32, y: &[f32]) -> f32 {
        cosine_f32_with_norms(x, x_norm, y, dot(x, y), y_norm)
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_WITH_NORMS_F32_BATCH_PORTABLE: CosineWithNormsBatchKernel)]
    fn cosine_with_norms_batch_f32_portable(
        x: &[f32],
        x_norm: f32,
        batch: &[f32],
        y_norms: &[f32],
        dimension: usize,
        output: &mut [f32],
    ) {
        let x = &x[..dimension];
        for ((distance, &y_norm), y) in output
            .iter_mut()
            .zip(y_norms)
            .zip(batch.chunks_exact(dimension))
        {
            *distance = cosine_with_norms_f32_portable(x, x_norm, y_norm, y);
        }
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_F32_BATCH_PORTABLE: BatchKernel)]
    fn cosine_batch_f32_portable(x: &[f32], batch: &[f32], dimension: usize, output: &mut [f32]) {
        let x_norm = norm_l2(x);
        // Dim 8 uses the AVX candidates' SSE path so results stay bit-identical
        // across candidates. Dim 16 can't use their `f32x16` without AVX, so
        // it folds in scalar instead.
        if dimension == 8
            && let Ok(key) = <&[f32; 8]>::try_from(x)
        {
            let key = x86::Sse8::new(key);
            for (distance, y) in output.iter_mut().zip(batch.as_chunks::<8>().0) {
                *distance = key.cosine(x_norm, y);
            }
        } else if dimension == 16
            && let Ok(key) = <&[f32; 16]>::try_from(x)
        {
            for (distance, y) in output.iter_mut().zip(batch.as_chunks::<16>().0) {
                let (xy, y2) = key
                    .iter()
                    .zip(y)
                    .fold((0.0f32, 0.0f32), |(xy, y2), (&a, &b)| (xy + a * b, y2 + b * b));
                *distance = cosine_f32_from_sums(x, x_norm, y, xy, y2);
            }
        } else {
            for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *distance = cosine_f32_from_sums(x, x_norm, y, dot(x, y), dot(y, y));
            }
        }
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_F64_PORTABLE: CosineKernel<f64>)]
    #[inline]
    pub(super) fn cosine_f64_portable(x: &[f64], x_norm: f32, y: &[f64]) -> f32 {
        cosine_scalar(x, x_norm, y)
    }
}

#[cfg(target_arch = "x86_64")]
pub(super) mod x86 {
    use std::arch::x86_64::*;

    use half::f16;

    use super::{
        CosineKernel, CosineWithNormsBatchKernel, CosineWithNormsKernel, cosine_f32_from_sums,
        cosine_f32_with_norms, dot, norm_l2, norm_l2_impl,
    };
    use crate::distance::BatchKernel;
    use crate::simd::f32::{f32x8, f32x16};
    use crate::simd::f64::{f64x4, f64x8};
    use crate::simd::x86::{hsum_add_f64, hsum4_256_ps, hsum256_pd, hsum256_ps, load_f16x8};
    use crate::simd::{FloatSimd, SIMD};

    /// A preloaded 8-dimension key for every x86 batch kernel. SSE is part of
    /// the x86_64 baseline, so this needs no runtime selection. Its reduction
    /// order matches `f32x8::reduce_sum`.
    pub(super) struct Sse8<'a> {
        key: &'a [f32; 8],
        lo: __m128,
        hi: __m128,
    }

    impl<'a> Sse8<'a> {
        #[inline]
        pub(super) fn new(key: &'a [f32; 8]) -> Self {
            // SAFETY: both loads read within the eight-element array, and
            // x86_64 guarantees SSE.
            unsafe {
                Self {
                    key,
                    lo: _mm_loadu_ps(key.as_ptr()),
                    hi: _mm_loadu_ps(key.as_ptr().add(4)),
                }
            }
        }

        #[inline]
        pub(super) fn cosine(&self, key_norm: f32, y: &[f32; 8]) -> f32 {
            // SAFETY: both loads read within the eight-element array, and
            // x86_64 guarantees SSE.
            unsafe {
                let (lo, hi) = (_mm_loadu_ps(y.as_ptr()), _mm_loadu_ps(y.as_ptr().add(4)));
                let xy = _mm_add_ps(_mm_mul_ps(self.lo, lo), _mm_mul_ps(self.hi, hi));
                let y2 = _mm_add_ps(_mm_mul_ps(lo, lo), _mm_mul_ps(hi, hi));
                cosine_f32_from_sums(self.key, key_norm, y, hsum128_ps(xy), hsum128_ps(y2))
            }
        }
    }

    /// # Safety
    ///
    /// None beyond SSE, which x86_64 guarantees; `unsafe` only because the
    /// intrinsics are `#[target_feature(enable = "sse")]`.
    #[inline]
    unsafe fn hsum128_ps(values: __m128) -> f32 {
        // SAFETY: SSE is part of the x86_64 baseline, and `values` is an
        // initialized SIMD register.
        unsafe {
            let sum64 = _mm_add_ps(values, _mm_movehl_ps(values, values));
            let sum32 = _mm_add_ss(sum64, _mm_shuffle_ps(sum64, sum64, 0x55));
            _mm_cvtss_f32(sum32)
        }
    }

    /// Fills `output` for the 8- and 16-dimension PQ widths shared by every
    /// AVX batch kernel, returning `false` for any other layout.
    #[target_feature(enable = "avx")]
    #[inline]
    fn cosine_batch_f32_narrow(
        x: &[f32],
        x_norm: f32,
        batch: &[f32],
        dimension: usize,
        output: &mut [f32],
    ) -> bool {
        if dimension == 8
            && let Ok(key) = <&[f32; 8]>::try_from(x)
        {
            // The SSE path benchmarks faster than `f32x8` at this width and
            // keeps every candidate bit-identical.
            let key = Sse8::new(key);
            for (distance, y) in output.iter_mut().zip(batch.as_chunks::<8>().0) {
                *distance = key.cosine(x_norm, y);
            }
            true
        } else if dimension == 16
            && let Ok(key) = <&[f32; 16]>::try_from(x)
        {
            // SAFETY: the load reads within the sixteen-element array.
            let key = unsafe { f32x16::load_unaligned(key.as_ptr()) };
            for (distance, y) in output.iter_mut().zip(batch.as_chunks::<16>().0) {
                // SAFETY: the load reads within the sixteen-element array.
                let yv = unsafe { f32x16::load_unaligned(y.as_ptr()) };
                let xy = key * yv;
                let y2 = yv * yv;
                *distance = cosine_f32_from_sums(x, x_norm, y, xy.reduce_sum(), y2.reduce_sum());
            }
            true
        } else {
            false
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) COSINE_F32_BATCH_AVX512: BatchKernel)]
        pub(super) fn cosine_batch_f32_avx512(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            let x_norm = norm_l2(x);
            if !cosine_batch_f32_narrow(x, x_norm, batch, dimension, output) {
                for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                    *distance = cosine_f32_avx512(x, x_norm, y);
                }
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) COSINE_F32_BATCH_AVX_FMA: BatchKernel)]
        pub(super) fn cosine_batch_f32_avx_fma(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            let x_norm = norm_l2(x);
            if !cosine_batch_f32_narrow(x, x_norm, batch, dimension, output) {
                for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                    *distance = cosine_f32_avx_fma(x, x_norm, y);
                }
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) COSINE_F32_BATCH_AVX: BatchKernel)]
        pub(super) fn cosine_batch_f32_avx(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            let x_norm = norm_l2(x);
            if !cosine_batch_f32_narrow(x, x_norm, batch, dimension, output) {
                for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                    *distance = cosine_f32_avx(x, x_norm, y);
                }
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) COSINE_F32_AVX512: CosineKernel<f32>)]
        /// 16-wide `__m512` xy/yy with `vfmadd231ps` per iteration.
        #[inline]
        pub(in crate::distance) fn cosine_f32_avx512(x: &[f32], x_norm: f32, other: &[f32]) -> f32 {
            // Callers pass equal lengths; `min` keeps the unchecked loads in
            // bounds for any input, as a safe function must.
            let dim = x.len().min(other.len());
            let unrolled_len = dim / 16 * 16;

            let mut acc_xy = _mm512_setzero_ps();
            let mut acc_yy = _mm512_setzero_ps();
            for i in (0..unrolled_len).step_by(16) {
                // SAFETY: `i + 16 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        _mm512_loadu_ps(x.as_ptr().add(i)),
                        _mm512_loadu_ps(other.as_ptr().add(i)),
                    )
                };
                acc_xy = _mm512_fmadd_ps(xv, yv, acc_xy);
                acc_yy = _mm512_fmadd_ps(yv, yv, acc_yy);
            }

            let mut xy = _mm512_reduce_add_ps(acc_xy);
            let mut yy = _mm512_reduce_add_ps(acc_yy);
            for i in unrolled_len..dim {
                xy += x[i] * other[i];
                yy += other[i] * other[i];
            }

            cosine_f32_from_sums(x, x_norm, other, xy, yy)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) COSINE_F32_AVX_FMA: CosineKernel<f32>)]
        /// Covers both AVX+FMA and AVX2 hosts (body uses no AVX2-specific intrinsics).
        #[inline]
        pub(in crate::distance) fn cosine_f32_avx_fma(x: &[f32], x_norm: f32, other: &[f32]) -> f32 {
            // See `cosine_f32_avx512` for `min`.
            let dim = x.len().min(other.len());
            let unrolled_len = dim / 16 * 16;
            let mut y_norm16 = f32x16::zeros();
            let mut xy16 = f32x16::zeros();
            for i in (0..unrolled_len).step_by(16) {
                // SAFETY: `i + 16 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        f32x16::load_unaligned(x.as_ptr().add(i)),
                        f32x16::load_unaligned(other.as_ptr().add(i)),
                    )
                };
                xy16.multiply_add(xv, yv);
                y_norm16.multiply_add(yv, yv);
            }
            let aligned_len = dim / 8 * 8;
            let mut y_norm8 = f32x8::zeros();
            let mut xy8 = f32x8::zeros();
            for i in (unrolled_len..aligned_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        f32x8::load_unaligned(x.as_ptr().add(i)),
                        f32x8::load_unaligned(other.as_ptr().add(i)),
                    )
                };
                xy8.multiply_add(xv, yv);
                y_norm8.multiply_add(yv, yv);
            }
            // Inlined rather than the dispatched `norm_l2`, which is an
            // indirect call unless the baseline covers its best candidate. On
            // a tail this short every norm candidate computes the same sum.
            // The tail `dot` keeps its dispatched call, as in the
            // `cosine_with_norms` kernels: it was dispatched before `norm_l2`
            // was, so inlining it would be a separate change to all of them.
            let tail_norm = norm_l2_impl::<f32, f32, 16>(&other[aligned_len..]);
            let y_norm = y_norm16.reduce_sum() + y_norm8.reduce_sum() + tail_norm.powi(2);
            let xy =
                xy16.reduce_sum() + xy8.reduce_sum() + dot(&x[aligned_len..], &other[aligned_len..]);
            cosine_f32_from_sums(x, x_norm, other, xy, y_norm)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) COSINE_F32_AVX: CosineKernel<f32>)]
        /// AVX-only path (no FMA) for Sandy/Ivy Bridge.
        #[inline]
        pub(in crate::distance) fn cosine_f32_avx(x: &[f32], x_norm: f32, other: &[f32]) -> f32 {
            // See `cosine_f32_avx512` for `min`.
            let dim = x.len().min(other.len());
            let aligned_len = dim / 8 * 8;

            let mut acc_xy = _mm256_setzero_ps();
            let mut acc_yy = _mm256_setzero_ps();
            for i in (0..aligned_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        _mm256_loadu_ps(x.as_ptr().add(i)),
                        _mm256_loadu_ps(other.as_ptr().add(i)),
                    )
                };
                acc_xy = _mm256_add_ps(acc_xy, _mm256_mul_ps(xv, yv));
                acc_yy = _mm256_add_ps(acc_yy, _mm256_mul_ps(yv, yv));
            }

            // SAFETY: AVX is enabled for this function.
            let (xy_main, yy_main) = unsafe { (hsum256_ps(acc_xy), hsum256_ps(acc_yy)) };

            // See `cosine_f32_avx_fma` for `norm_l2_impl`.
            let tail_norm = norm_l2_impl::<f32, f32, 16>(&other[aligned_len..]);
            let y_norm = yy_main + tail_norm.powi(2);
            let xy = xy_main + dot(&x[aligned_len..], &other[aligned_len..]);
            cosine_f32_from_sums(x, x_norm, other, xy, y_norm)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) COSINE_WITH_NORMS_F32_AVX512: CosineWithNormsKernel)]
        /// 16-wide `__m512` with `vfmadd231ps` per iteration.
        #[inline]
        pub(super) fn cosine_with_norms_f32_avx512(
            x: &[f32],
            x_norm: f32,
            y_norm: f32,
            y: &[f32],
        ) -> f32 {
            // See `cosine_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 16 * 16;

            let mut acc = _mm512_setzero_ps();
            for i in (0..unrolled_len).step_by(16) {
                // SAFETY: `i + 16 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        _mm512_loadu_ps(x.as_ptr().add(i)),
                        _mm512_loadu_ps(y.as_ptr().add(i)),
                    )
                };
                acc = _mm512_fmadd_ps(xv, yv, acc);
            }

            let mut xy = _mm512_reduce_add_ps(acc);
            for i in unrolled_len..dim {
                xy += x[i] * y[i];
            }

            cosine_f32_with_norms(x, x_norm, y, xy, y_norm)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) COSINE_WITH_NORMS_F32_AVX_FMA: CosineWithNormsKernel)]
        /// Covers both AVX+FMA and AVX2 hosts (body uses no AVX2-specific intrinsics).
        #[inline]
        pub(super) fn cosine_with_norms_f32_avx_fma(
            x: &[f32],
            x_norm: f32,
            y_norm: f32,
            y: &[f32],
        ) -> f32 {
            // See `cosine_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 16 * 16;
            let mut xy16 = f32x16::zeros();
            for i in (0..unrolled_len).step_by(16) {
                // SAFETY: `i + 16 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        f32x16::load_unaligned(x.as_ptr().add(i)),
                        f32x16::load_unaligned(y.as_ptr().add(i)),
                    )
                };
                xy16.multiply_add(xv, yv);
            }
            let aligned_len = dim / 8 * 8;
            let mut xy8 = f32x8::zeros();
            for i in (unrolled_len..aligned_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        f32x8::load_unaligned(x.as_ptr().add(i)),
                        f32x8::load_unaligned(y.as_ptr().add(i)),
                    )
                };
                xy8.multiply_add(xv, yv);
            }
            let xy =
                xy16.reduce_sum() + xy8.reduce_sum() + dot(&x[aligned_len..], &y[aligned_len..]);
            cosine_f32_with_norms(x, x_norm, y, xy, y_norm)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) COSINE_WITH_NORMS_F32_AVX: CosineWithNormsKernel)]
        /// AVX-only path (no FMA) for Sandy/Ivy Bridge.
        #[inline]
        pub(super) fn cosine_with_norms_f32_avx(
            x: &[f32],
            x_norm: f32,
            y_norm: f32,
            y: &[f32],
        ) -> f32 {
            // See `cosine_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let aligned_len = dim / 8 * 8;

            let mut acc = _mm256_setzero_ps();
            for i in (0..aligned_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        _mm256_loadu_ps(x.as_ptr().add(i)),
                        _mm256_loadu_ps(y.as_ptr().add(i)),
                    )
                };
                acc = _mm256_add_ps(acc, _mm256_mul_ps(xv, yv));
            }

            // SAFETY: AVX is enabled for this function.
            let xy_main = unsafe { hsum256_ps(acc) };
            let xy = xy_main + dot(&x[aligned_len..], &y[aligned_len..]);
            cosine_f32_with_norms(x, x_norm, y, xy, y_norm)
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) COSINE_WITH_NORMS_F32_BATCH_AVX512: CosineWithNormsBatchKernel)]
        fn cosine_with_norms_batch_f32_avx512(
            x: &[f32],
            x_norm: f32,
            batch: &[f32],
            y_norms: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            let x = &x[..dimension];
            for ((distance, &y_norm), y) in output
                .iter_mut()
                .zip(y_norms)
                .zip(batch.chunks_exact(dimension))
            {
                *distance = cosine_with_norms_f32_avx512(x, x_norm, y_norm, y);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) COSINE_WITH_NORMS_F32_BATCH_AVX_FMA: CosineWithNormsBatchKernel)]
        fn cosine_with_norms_batch_f32_avx_fma(
            x: &[f32],
            x_norm: f32,
            batch: &[f32],
            y_norms: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            let x = &x[..dimension];
            for ((distance, &y_norm), y) in output
                .iter_mut()
                .zip(y_norms)
                .zip(batch.chunks_exact(dimension))
            {
                *distance = cosine_with_norms_f32_avx_fma(x, x_norm, y_norm, y);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) COSINE_WITH_NORMS_F32_BATCH_AVX: CosineWithNormsBatchKernel)]
        fn cosine_with_norms_batch_f32_avx(
            x: &[f32],
            x_norm: f32,
            batch: &[f32],
            y_norms: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            let x = &x[..dimension];
            for ((distance, &y_norm), y) in output
                .iter_mut()
                .zip(y_norms)
                .zip(batch.chunks_exact(dimension))
            {
                *distance = cosine_with_norms_f32_avx(x, x_norm, y_norm, y);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) COSINE_F64_AVX512: CosineKernel<f64>)]
        /// 8-wide `__m512d` xy/yy with `vfmadd231pd` per iteration.
        #[inline]
        pub(in crate::distance) fn cosine_f64_avx512(x: &[f64], x_norm: f32, y: &[f64]) -> f32 {
            // See `cosine_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 8 * 8;

            let mut acc_xy = _mm512_setzero_pd();
            let mut acc_yy = _mm512_setzero_pd();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        _mm512_loadu_pd(x.as_ptr().add(i)),
                        _mm512_loadu_pd(y.as_ptr().add(i)),
                    )
                };
                acc_xy = _mm512_fmadd_pd(xv, yv, acc_xy);
                acc_yy = _mm512_fmadd_pd(yv, yv, acc_yy);
            }

            let mut xy = _mm512_reduce_add_pd(acc_xy);
            let mut yy = _mm512_reduce_add_pd(acc_yy);
            for i in unrolled_len..dim {
                xy += x[i] * y[i];
                yy += y[i] * y[i];
            }

            let y_norm_sq = yy as f32;
            let xy_f32 = xy as f32;
            1.0 - xy_f32 / x_norm / y_norm_sq.sqrt()
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) COSINE_F64_AVX_FMA: CosineKernel<f64>)]
        /// Covers both AVX+FMA and AVX2 hosts (body uses no AVX2-specific intrinsics).
        #[inline]
        pub(in crate::distance) fn cosine_f64_avx_fma(x: &[f64], x_norm: f32, y: &[f64]) -> f32 {
            // See `cosine_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 8 * 8;
            let mut y_norm8 = f64x8::zeros();
            let mut xy8 = f64x8::zeros();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        f64x8::load_unaligned(x.as_ptr().add(i)),
                        f64x8::load_unaligned(y.as_ptr().add(i)),
                    )
                };
                xy8.multiply_add(xv, yv);
                y_norm8.multiply_add(yv, yv);
            }
            let aligned_len = dim / 4 * 4;
            let mut y_norm4 = f64x4::zeros();
            let mut xy4 = f64x4::zeros();
            for i in (unrolled_len..aligned_len).step_by(4) {
                // SAFETY: `i + 4 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        f64x4::load_unaligned(x.as_ptr().add(i)),
                        f64x4::load_unaligned(y.as_ptr().add(i)),
                    )
                };
                xy4.multiply_add(xv, yv);
                y_norm4.multiply_add(yv, yv);
            }
            let tail_y_norm: f64 = y[aligned_len..].iter().map(|&v| v * v).sum();
            let tail_xy: f64 = x[aligned_len..]
                .iter()
                .zip(y[aligned_len..].iter())
                .map(|(&a, &b)| a * b)
                .sum();

            let y_norm_sq = (y_norm8.reduce_sum() + y_norm4.reduce_sum() + tail_y_norm) as f32;
            let xy = (xy8.reduce_sum() + xy4.reduce_sum() + tail_xy) as f32;
            1.0 - xy / x_norm / y_norm_sq.sqrt()
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) COSINE_F64_AVX: CosineKernel<f64>)]
        /// AVX-only path (no FMA) for Sandy/Ivy Bridge.
        #[inline]
        pub(in crate::distance) fn cosine_f64_avx(x: &[f64], x_norm: f32, y: &[f64]) -> f32 {
            // See `cosine_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let aligned_len = dim / 4 * 4;

            let mut acc_xy = _mm256_setzero_pd();
            let mut acc_yy = _mm256_setzero_pd();
            for i in (0..aligned_len).step_by(4) {
                // SAFETY: `i + 4 <= dim`, which is in bounds for both slices.
                let (xv, yv) = unsafe {
                    (
                        _mm256_loadu_pd(x.as_ptr().add(i)),
                        _mm256_loadu_pd(y.as_ptr().add(i)),
                    )
                };
                acc_xy = _mm256_add_pd(acc_xy, _mm256_mul_pd(xv, yv));
                acc_yy = _mm256_add_pd(acc_yy, _mm256_mul_pd(yv, yv));
            }

            // SAFETY: AVX is enabled for this function.
            let (xy_main, yy_main) = unsafe { (hsum256_pd(acc_xy), hsum256_pd(acc_yy)) };

            let tail_y_norm: f64 = y[aligned_len..].iter().map(|&v| v * v).sum();
            let tail_xy: f64 = x[aligned_len..]
                .iter()
                .zip(y[aligned_len..].iter())
                .map(|(&a, &b)| a * b)
                .sum();

            let y_norm_sq = (yy_main + tail_y_norm) as f32;
            let xy = (xy_main + tail_xy) as f32;
            1.0 - xy / x_norm / y_norm_sq.sqrt()
        }
    }

    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn cosine_batch_f16_fixed<const N: usize>(
        x: &[f16],
        x_norm: f32,
        batch: &[f16],
        out: &mut [f32],
    ) {
        // SAFETY: Caller validates `x.len() == N * 8` and `batch.len() == out.len() * N * 8`.
        unsafe {
            let q: [__m256; N] = std::array::from_fn(|k| load_f16x8(x.as_ptr().add(k * 8)));
            macro_rules! accum {
                ($yp:expr) => {{
                    let yp: *const f16 = $yp;
                    let y0 = load_f16x8(yp);
                    let (mut xy, mut yy) = (_mm256_mul_ps(q[0], y0), _mm256_mul_ps(y0, y0));
                    for (k, &qk) in q.iter().enumerate().skip(1) {
                        let yk = load_f16x8(yp.add(k * 8));
                        xy = _mm256_fmadd_ps(qk, yk, xy);
                        yy = _mm256_fmadd_ps(yk, yk, yy);
                    }
                    (xy, yy)
                }};
            }
            let (bp, num_rows, mut row) = (batch.as_ptr(), out.len(), 0);
            let (xn4, one4) = (_mm_set1_ps(x_norm), _mm_set1_ps(1.0));
            while row + 4 <= num_rows {
                let (mut xys, mut yys) = ([_mm256_setzero_ps(); 4], [_mm256_setzero_ps(); 4]);
                for r in 0..4 {
                    (xys[r], yys[r]) = accum!(bp.add((row + r) * (N * 8)));
                }
                let xy4 = hsum4_256_ps(xys[0], xys[1], xys[2], xys[3]);
                let yy4 = hsum4_256_ps(yys[0], yys[1], yys[2], yys[3]);
                let res = _mm_sub_ps(one4, _mm_div_ps(xy4, _mm_mul_ps(xn4, _mm_sqrt_ps(yy4))));
                _mm_storeu_ps(out.as_mut_ptr().add(row), res);
                row += 4;
            }
            while row < num_rows {
                let (xy, yy) = accum!(bp.add(row * (N * 8)));
                out[row] = 1.0 - hsum256_ps(xy) / (x_norm * hsum256_ps(yy).sqrt());
                row += 1;
            }
        }
    }

    /// Processes `ROWS` rows of length `dim` with two-level `f64` folding every
    /// 128 elements (`<= 16` FMAs/lane per block, `< 1e-6` rel error). 4-row tiling
    /// holds 8 YMM accumulators (`4 xy + 4 yy`), fitting spill-free in 16 YMMs.
    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn cosine_f16_tile<const ROWS: usize>(
        xp: *const f16,
        x_norm: f32,
        bp: *const f16,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !7;
        // SAFETY: AVX, FMA, and F16C are enabled; caller bounds `xp`, `bp`, and `out`.
        unsafe {
            let p: [*const f16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut txy, mut tyy, mut i) = ([0.0f64; ROWS], [0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 128).min(vec_end);
                let (mut xy, mut yy) = ([_mm256_setzero_ps(); ROWS], [_mm256_setzero_ps(); ROWS]);
                while i < block_end {
                    let q = load_f16x8(xp.add(i));
                    for r in 0..ROWS {
                        let y = load_f16x8(p[r].add(i));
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
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn cosine_f16_batch_impl(
        x: &[f16],
        x_norm: f32,
        batch: &[f16],
        dim: usize,
        out: &mut [f32],
    ) {
        let num_rows = out.len();
        let total = num_rows.checked_mul(dim).expect("batch length overflow");
        let (x, batch) = (&x[..dim], &batch[..total]);
        // SAFETY: AVX, FMA, and F16C are enabled; lengths validated above.
        unsafe {
            match dim {
                8 => return cosine_batch_f16_fixed::<1>(x, x_norm, batch, out),
                16 => return cosine_batch_f16_fixed::<2>(x, x_norm, batch, out),
                32 => return cosine_batch_f16_fixed::<4>(x, x_norm, batch, out),
                _ => {}
            }
            let (xp, bp, op, mut row) = (x.as_ptr(), batch.as_ptr(), out.as_mut_ptr(), 0);
            while row + 4 <= num_rows {
                cosine_f16_tile::<4>(xp, x_norm, bp.add(row * dim), dim, op.add(row));
                row += 4;
            }
            while row < num_rows {
                cosine_f16_tile::<1>(xp, x_norm, bp.add(row * dim), dim, op.add(row));
                row += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma", "f16c")]
        #[candidate(pub(super) COSINE_F16_F16C: CosineKernel<f16>)]
        #[inline]
        pub(in crate::distance) fn cosine_f16_f16c(x: &[f16], x_norm: f32, y: &[f16]) -> f32 {
            let (d, mut o) = (x.len().min(y.len()), 0.0f32);
            // SAFETY: AVX, FMA, and F16C are enabled.
            unsafe { cosine_f16_batch_impl(&x[..d], x_norm, &y[..d], d, std::slice::from_mut(&mut o)) };
            o
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma", "f16c")]
        #[candidate(pub(super) COSINE_F16_BATCH_F16C: BatchKernel<f16>)]
        pub(super) fn cosine_batch_f16_f16c(x: &[f16], b: &[f16], d: usize, o: &mut [f32]) {
            // SAFETY: AVX, FMA, and F16C are enabled.
            unsafe { cosine_f16_batch_impl(x, norm_l2(&x[..d]), b, d, o) }
        }
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
pub(super) mod neon {
    use std::arch::aarch64::*;

    use half::f16;

    use super::{CosineWithNormsBatchKernel, cosine_f32_from_sums, cosine_f32_norm_in_range};
    use crate::distance::norm_l2::{
        arm::{load_f16x4, load_f16x8},
        norm_l2,
    };
    use crate::distance::{BatchKernel, assert_batch_output_layout};

    /// Fixed-width (`N * 8` elements) non-FMA NEON batch cosine kernel that
    /// hoists widened query registers across all rows in `batch`.
    ///
    /// # Safety
    /// NEON must be enabled and callers must guarantee `x.len() == N * 8` and
    /// `batch.len() == out.len() * N * 8`.
    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn cosine_batch_f16_fixed<const N: usize>(
        x: &[f16],
        x_norm: f32,
        batch: &[f16],
        out: &mut [f32],
    ) {
        // SAFETY: Caller validates `x.len() == N * 8` and `batch.len() == out.len() * N * 8`.
        unsafe {
            let xp = x.as_ptr();
            let q: [(float32x4_t, float32x4_t); N] =
                std::array::from_fn(|k| load_f16x8(xp.add(k * 8)));
            macro_rules! row_accum {
                ($yp:expr) => {{
                    let yp: *const f16 = $yp;
                    let (y0, y1) = load_f16x8(yp);
                    let mut xy0 = vmulq_f32(q[0].0, y0);
                    let mut xy1 = vmulq_f32(q[0].1, y1);
                    let mut yy0 = vmulq_f32(y0, y0);
                    let mut yy1 = vmulq_f32(y1, y1);
                    for (k, &(q0, q1)) in q.iter().enumerate().skip(1) {
                        let (yk0, yk1) = load_f16x8(yp.add(k * 8));
                        xy0 = vaddq_f32(xy0, vmulq_f32(q0, yk0));
                        xy1 = vaddq_f32(xy1, vmulq_f32(q1, yk1));
                        yy0 = vaddq_f32(yy0, vmulq_f32(yk0, yk0));
                        yy1 = vaddq_f32(yy1, vmulq_f32(yk1, yk1));
                    }
                    (
                        vaddvq_f32(vaddq_f32(xy0, xy1)),
                        vaddvq_f32(vaddq_f32(yy0, yy1)),
                    )
                }};
            }
            let stride = N * 8;
            let (bp, op, num_rows) = (batch.as_ptr(), out.as_mut_ptr(), out.len());
            let (xn4, one4, zero4) = (vdupq_n_f32(x_norm), vdupq_n_f32(1.0), vdupq_n_f32(0.0));
            let mut row = 0;
            while row + 4 <= num_rows {
                let (xy0, yy0) = row_accum!(bp.add(row * stride));
                let (xy1, yy1) = row_accum!(bp.add((row + 1) * stride));
                let (xy2, yy2) = row_accum!(bp.add((row + 2) * stride));
                let (xy3, yy3) = row_accum!(bp.add((row + 3) * stride));
                let xy4 = vld1q_f32([xy0, xy1, xy2, xy3].as_ptr());
                let yy4 = vld1q_f32([yy0, yy1, yy2, yy3].as_ptr());
                let res = vsubq_f32(one4, vdivq_f32(xy4, vmulq_f32(xn4, vsqrtq_f32(yy4))));
                // Clamp rounding-negative distances to 0.0 while preserving NaN so
                // flat KNN lower-bound filters (`_distance >= 0`) keep self-matches.
                let res = vbslq_f32(vcltzq_f32(res), zero4, res);
                vst1q_f32(op.add(row), res);
                row += 4;
            }
            while row < num_rows {
                let (xy, yy) = row_accum!(bp.add(row * stride));
                let d = 1.0 - xy / (x_norm * yy.sqrt());
                *op.add(row) = if d < 0.0 { 0.0 } else { d };
                row += 1;
            }
        }
    }

    /// Processes `ROWS` rows of length `dim` using non-FMA NEON arithmetic with
    /// two-level `f64` folding every 128 elements (`<= 16` ops/lane per block).
    ///
    /// # Safety
    /// NEON must be enabled and callers must bound `xp` (`dim`), `bp`
    /// (`ROWS * dim`), and `out` (`ROWS`).
    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn cosine_f16_tile<const ROWS: usize>(
        xp: *const f16,
        x_norm: f32,
        bp: *const f16,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !7;
        // SAFETY: NEON is enabled; caller bounds `xp`, `bp`, and `out`.
        unsafe {
            let p: [*const f16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut txy, mut tyy, mut i) = ([0.0f64; ROWS], [0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 128).min(vec_end);
                let mut xy = [[vdupq_n_f32(0.0); 2]; ROWS];
                let mut yy = [[vdupq_n_f32(0.0); 2]; ROWS];
                while i < block_end {
                    let (q0, q1) = load_f16x8(xp.add(i));
                    for r in 0..ROWS {
                        let (y0, y1) = load_f16x8(p[r].add(i));
                        xy[r][0] = vaddq_f32(xy[r][0], vmulq_f32(q0, y0));
                        xy[r][1] = vaddq_f32(xy[r][1], vmulq_f32(q1, y1));
                        yy[r][0] = vaddq_f32(yy[r][0], vmulq_f32(y0, y0));
                        yy[r][1] = vaddq_f32(yy[r][1], vmulq_f32(y1, y1));
                    }
                    i += 8;
                }
                for r in 0..ROWS {
                    txy[r] += vaddvq_f32(vaddq_f32(xy[r][0], xy[r][1])) as f64;
                    tyy[r] += vaddvq_f32(vaddq_f32(yy[r][0], yy[r][1])) as f64;
                }
            }
            if i + 4 <= dim {
                let q0 = load_f16x4(xp.add(i));
                for r in 0..ROWS {
                    let y0 = load_f16x4(p[r].add(i));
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
                let d = (1.0 - txy[r] / (xn * tyy[r].sqrt())) as f32;
                // Clamp rounding-negative distances to 0.0 while preserving NaN.
                *out.add(r) = if d < 0.0 { 0.0 } else { d };
            }
        }
    }

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn cosine_f16_batch_impl(
        x: &[f16],
        x_norm: f32,
        batch: &[f16],
        dim: usize,
        out: &mut [f32],
    ) {
        let num_rows = out.len();
        if num_rows == 0 {
            return;
        }
        let total = num_rows.checked_mul(dim).expect("batch length overflow");
        let (x, batch) = (&x[..dim], &batch[..total]);
        // SAFETY: NEON is enabled; slice lengths validated above.
        unsafe {
            match dim {
                8 => return cosine_batch_f16_fixed::<1>(x, x_norm, batch, out),
                16 => return cosine_batch_f16_fixed::<2>(x, x_norm, batch, out),
                32 => return cosine_batch_f16_fixed::<4>(x, x_norm, batch, out),
                _ => {}
            }
            let (xp, bp, op) = (x.as_ptr(), batch.as_ptr(), out.as_mut_ptr());
            let mut row = 0;
            while row + 4 <= num_rows {
                cosine_f16_tile::<4>(xp, x_norm, bp.add(row * dim), dim, op.add(row));
                row += 4;
            }
            while row < num_rows {
                cosine_f16_tile::<1>(xp, x_norm, bp.add(row * dim), dim, op.add(row));
                row += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(super) COSINE_F16_BATCH_NEON: BatchKernel<f16>)]
        pub(super) fn cosine_batch_f16_neon(
            x: &[f16],
            batch: &[f16],
            dim: usize,
            out: &mut [f32],
        ) {
            // SAFETY: NEON is enabled.
            unsafe { cosine_f16_batch_impl(x, norm_l2(&x[..dim]), batch, dim, out) }
        }
    }

    /// Processes `ROWS` rows of length `dim` for cached-norm `f16` cosine
    /// using non-FMA NEON arithmetic (`vmulq_f32` + `vaddq_f32`) with two-level
    /// `f64` folding every 128 elements (`<= 16` ops/lane per block).
    ///
    /// # Safety
    /// NEON must be enabled and callers must bound `xp` (`dim`), `bp`
    /// (`ROWS * dim`), `norms` (`ROWS`), and `out` (`ROWS`).
    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn cosine_with_norms_f16_tile<const ROWS: usize>(
        xp: *const f16,
        x_norm: f32,
        bp: *const f16,
        norms: *const f32,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !7;
        // SAFETY: NEON is enabled; caller bounds `xp`, `bp`, `norms`, and `out`.
        unsafe {
            let p: [*const f16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut txy, mut i) = ([0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 128).min(vec_end);
                let mut xy = [[vdupq_n_f32(0.0); 2]; ROWS];
                while i < block_end {
                    let (q0, q1) = load_f16x8(xp.add(i));
                    for r in 0..ROWS {
                        let (y0, y1) = load_f16x8(p[r].add(i));
                        xy[r][0] = vaddq_f32(xy[r][0], vmulq_f32(q0, y0));
                        xy[r][1] = vaddq_f32(xy[r][1], vmulq_f32(q1, y1));
                    }
                    i += 8;
                }
                for r in 0..ROWS {
                    txy[r] += vaddvq_f32(vaddq_f32(xy[r][0], xy[r][1])) as f64;
                }
            }
            if i + 4 <= dim {
                let q0 = load_f16x4(xp.add(i));
                for r in 0..ROWS {
                    let y0 = load_f16x4(p[r].add(i));
                    txy[r] += vaddvq_f32(vmulq_f32(q0, y0)) as f64;
                }
                i += 4;
            }
            for j in i..dim {
                let qf = (*xp.add(j)).to_f32() as f64;
                for r in 0..ROWS {
                    let yf = (*p[r].add(j)).to_f32() as f64;
                    txy[r] += qf * yf;
                }
            }
            // Finalize in f32 to match `cosine_scalar_fast` bit-for-bit on small
            // differences and avoid ranking reversals between f64 and f32 division.
            for (r, &xy_r) in txy.iter().enumerate() {
                let xy = xy_r as f32;
                let yn = *norms.add(r);
                *out.add(r) = 1.0 - (xy / (x_norm * yn));
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(super) COSINE_WITH_NORMS_F16_BATCH_NEON: CosineWithNormsBatchKernel<f16>)]
        pub(super) fn cosine_with_norms_batch_f16_neon(
            x: &[f16],
            x_norm: f32,
            batch: &[f16],
            y_norms: &[f32],
            dim: usize,
            out: &mut [f32],
        ) {
            let num_rows = out.len();
            if num_rows == 0 {
                return;
            }
            let total = num_rows.checked_mul(dim).expect("batch length overflow");
            let (x, batch, y_norms) = (&x[..dim], &batch[..total], &y_norms[..num_rows]);
            let (xp, bp, np, op) = (x.as_ptr(), batch.as_ptr(), y_norms.as_ptr(), out.as_mut_ptr());
            let mut row = 0;
            // SAFETY: NEON is enabled; `num_rows * dim == batch.len()` and `y_norms.len() >= num_rows`.
            unsafe {
                while row + 4 <= num_rows {
                    cosine_with_norms_f16_tile::<4>(
                        xp,
                        x_norm,
                        bp.add(row * dim),
                        np.add(row),
                        dim,
                        op.add(row),
                    );
                    row += 4;
                }
                while row < num_rows {
                    cosine_with_norms_f16_tile::<1>(
                        xp,
                        x_norm,
                        bp.add(row * dim),
                        np.add(row),
                        dim,
                        op.add(row),
                    );
                    row += 1;
                }
            }
        }
    }

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn reduce4(
        acc0: float32x4_t,
        acc1: float32x4_t,
        acc2: float32x4_t,
        acc3: float32x4_t,
    ) -> float32x4_t {
        let p01 = vpaddq_f32(acc0, acc1);
        let p23 = vpaddq_f32(acc2, acc3);
        vpaddq_f32(p01, p23)
    }

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn reduce1(acc: float32x4_t) -> f32 {
        let p = vpaddq_f32(acc, acc);
        vgetq_lane_f32(vpaddq_f32(p, p), 0)
    }

    #[inline]
    #[target_feature(enable = "neon")]
    unsafe fn finish4(
        x: &[f32],
        x_norm: f32,
        batch: &[f32],
        xy: float32x4_t,
        yy: float32x4_t,
        output: &mut [f32; 4],
    ) {
        // Preserve SIMD division for ordinary tiles. These reductions propagate
        // NaN, so any unsafe lane switches to the shared per-row range guard.
        if cosine_f32_norm_in_range(x_norm * x_norm, x.len())
            && cosine_f32_norm_in_range(vminvq_f32(yy), x.len())
            && vmaxvq_f32(yy).is_finite()
            && vmaxvq_f32(vabsq_f32(xy)).is_finite()
        {
            let distance = vsubq_f32(
                vdupq_n_f32(1.0),
                vdivq_f32(vdivq_f32(xy, vdupq_n_f32(x_norm)), vsqrtq_f32(yy)),
            );
            vst1q_f32(output.as_mut_ptr(), distance);
        } else {
            let (mut xy_sums, mut yy_sums) = ([0.0; 4], [0.0; 4]);
            vst1q_f32(xy_sums.as_mut_ptr(), xy);
            vst1q_f32(yy_sums.as_mut_ptr(), yy);
            for (row, distance) in output.iter_mut().enumerate() {
                let y = &batch[row * x.len()..(row + 1) * x.len()];
                *distance = cosine_f32_from_sums(x, x_norm, y, xy_sums[row], yy_sums[row]);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(super) COSINE_F32_BATCH_NEON: BatchKernel)]
        /// Non-FMA aarch64 NEON 4-row-tiled batch cosine distance for `f32` at
        /// PQ widths (`dimension == 8` and `dimension == 16`).
        ///
        /// The `dimension == 8` and `dimension == 16` fast paths use strictly
        /// `vmulq_f32` + `vaddq_f32` + `vsubq_f32` (never `vfmaq_f32`) and
        /// match `COSINE_F32_BATCH_PORTABLE` bit-for-bit across tile
        /// boundaries for finite results. All other dimensions delegate
        /// directly to `cosine_batch_f32_portable` to preserve its 16-lane
        /// accumulation accuracy and overflow behavior.
        pub(super) fn cosine_batch_f32_neon(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
            if output.is_empty() {
                return;
            }

            if dimension != 8 && dimension != 16 {
                super::cosine_batch_f32_portable(x, batch, dimension, output);
                return;
            }

            let x_norm = norm_l2(x);
            let x_ptr = x.as_ptr();
            let batch_ptr = batch.as_ptr();

            // SAFETY: `neon` target feature is enabled by `target_kernel!`,
            // `assert_batch_output_layout` guarantees `x.len() == dimension`
            // and `batch.len() == output.len() * dimension`, and `dimension`
            // is checked to be 8 or 16 above.
            unsafe {
                if dimension == 8 {
                    let x0 = vld1q_f32(x_ptr);
                    let x1 = vld1q_f32(x_ptr.add(4));

                    let (out_chunks, out_rem) = output.as_chunks_mut::<4>();
                    let mut row_idx = 0;
                    for out4 in out_chunks {
                        let y_ptr = batch_ptr.add(row_idx * 8);
                        let y0a = vld1q_f32(y_ptr);
                        let y0b = vld1q_f32(y_ptr.add(4));
                        let y1a = vld1q_f32(y_ptr.add(8));
                        let y1b = vld1q_f32(y_ptr.add(12));
                        let y2a = vld1q_f32(y_ptr.add(16));
                        let y2b = vld1q_f32(y_ptr.add(20));
                        let y3a = vld1q_f32(y_ptr.add(24));
                        let y3b = vld1q_f32(y_ptr.add(28));

                        let xy = reduce4(
                            vaddq_f32(vmulq_f32(x0, y0a), vmulq_f32(x1, y0b)),
                            vaddq_f32(vmulq_f32(x0, y1a), vmulq_f32(x1, y1b)),
                            vaddq_f32(vmulq_f32(x0, y2a), vmulq_f32(x1, y2b)),
                            vaddq_f32(vmulq_f32(x0, y3a), vmulq_f32(x1, y3b)),
                        );
                        let yy = reduce4(
                            vaddq_f32(vmulq_f32(y0a, y0a), vmulq_f32(y0b, y0b)),
                            vaddq_f32(vmulq_f32(y1a, y1a), vmulq_f32(y1b, y1b)),
                            vaddq_f32(vmulq_f32(y2a, y2a), vmulq_f32(y2b, y2b)),
                            vaddq_f32(vmulq_f32(y3a, y3a), vmulq_f32(y3b, y3b)),
                        );
                        finish4(x, x_norm, &batch[row_idx * 8..(row_idx + 4) * 8], xy, yy, out4);
                        row_idx += 4;
                    }

                    for slot in out_rem {
                        let y_ptr = batch_ptr.add(row_idx * 8);
                        let ya = vld1q_f32(y_ptr);
                        let yb = vld1q_f32(y_ptr.add(4));
                        let xy = vaddq_f32(vmulq_f32(x0, ya), vmulq_f32(x1, yb));
                        let yy = vaddq_f32(vmulq_f32(ya, ya), vmulq_f32(yb, yb));
                        let y = &batch[row_idx * 8..(row_idx + 1) * 8];
                        *slot = cosine_f32_from_sums(x, x_norm, y, reduce1(xy), reduce1(yy));
                        row_idx += 1;
                    }
                    return;
                }

                let x0 = vld1q_f32(x_ptr);
                let x1 = vld1q_f32(x_ptr.add(4));
                let x2 = vld1q_f32(x_ptr.add(8));
                let x3 = vld1q_f32(x_ptr.add(12));

                let (out_chunks, out_rem) = output.as_chunks_mut::<4>();
                let mut row_idx = 0;
                for out4 in out_chunks {
                    let mut xya = [vdupq_n_f32(0.0); 4];
                    let mut yya = [vdupq_n_f32(0.0); 4];
                    for j in 0..4 {
                        let y_ptr = batch_ptr.add((row_idx + j) * 16);
                        let y0 = vld1q_f32(y_ptr);
                        let y1 = vld1q_f32(y_ptr.add(4));
                        let y2 = vld1q_f32(y_ptr.add(8));
                        let y3 = vld1q_f32(y_ptr.add(12));
                        xya[j] = vaddq_f32(
                            vaddq_f32(vmulq_f32(x0, y0), vmulq_f32(x1, y1)),
                            vaddq_f32(vmulq_f32(x2, y2), vmulq_f32(x3, y3)),
                        );
                        yya[j] = vaddq_f32(
                            vaddq_f32(vmulq_f32(y0, y0), vmulq_f32(y1, y1)),
                            vaddq_f32(vmulq_f32(y2, y2), vmulq_f32(y3, y3)),
                        );
                    }
                    let xy = reduce4(xya[0], xya[1], xya[2], xya[3]);
                    let yy = reduce4(yya[0], yya[1], yya[2], yya[3]);
                    finish4(
                        x,
                        x_norm,
                        &batch[row_idx * 16..(row_idx + 4) * 16],
                        xy,
                        yy,
                        out4,
                    );
                    row_idx += 4;
                }

                for slot in out_rem {
                    let y_ptr = batch_ptr.add(row_idx * 16);
                    let y0 = vld1q_f32(y_ptr);
                    let y1 = vld1q_f32(y_ptr.add(4));
                    let y2 = vld1q_f32(y_ptr.add(8));
                    let y3 = vld1q_f32(y_ptr.add(12));
                    let xy = vaddq_f32(
                        vaddq_f32(vmulq_f32(x0, y0), vmulq_f32(x1, y1)),
                        vaddq_f32(vmulq_f32(x2, y2), vmulq_f32(x3, y3)),
                    );
                    let yy = vaddq_f32(
                        vaddq_f32(vmulq_f32(y0, y0), vmulq_f32(y1, y1)),
                        vaddq_f32(vmulq_f32(y2, y2), vmulq_f32(y3, y3)),
                    );
                    let y = &batch[row_idx * 16..(row_idx + 1) * 16];
                    *slot = cosine_f32_from_sums(x, x_norm, y, reduce1(xy), reduce1(yy));
                    row_idx += 1;
                }
            }
        }
    }
}

#[cfg(not(target_arch = "x86_64"))]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_F32_PORTABLE: CosineKernel<f32>)]
    /// `simd::f32` is backed by the baseline NEON or LSX on these architectures.
    #[inline]
    pub(super) fn cosine_f32_portable(x: &[f32], x_norm: f32, other: &[f32]) -> f32 {
        // Callers pass equal lengths; `min` keeps the unchecked loads in
        // bounds for any input, as a safe function must.
        let dim = x.len().min(other.len());
        let unrolled_len = dim / 16 * 16;
        let mut y_norm16 = f32x16::zeros();
        let mut xy16 = f32x16::zeros();
        for i in (0..unrolled_len).step_by(16) {
            // SAFETY: `i + 16 <= dim`, which is in bounds for both slices.
            let (xv, yv) = unsafe {
                (
                    f32x16::load_unaligned(x.as_ptr().add(i)),
                    f32x16::load_unaligned(other.as_ptr().add(i)),
                )
            };
            xy16.multiply_add(xv, yv);
            y_norm16.multiply_add(yv, yv);
        }
        let aligned_len = dim / 8 * 8;
        let mut y_norm8 = f32x8::zeros();
        let mut xy8 = f32x8::zeros();
        for i in (unrolled_len..aligned_len).step_by(8) {
            // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
            let (xv, yv) = unsafe {
                (
                    f32x8::load_unaligned(x.as_ptr().add(i)),
                    f32x8::load_unaligned(other.as_ptr().add(i)),
                )
            };
            xy8.multiply_add(xv, yv);
            y_norm8.multiply_add(yv, yv);
        }
        // See the x86 `cosine_f32_avx_fma` for `norm_l2_impl`.
        let tail_norm = norm_l2_impl::<f32, f32, 16>(&other[aligned_len..]);
        let y_norm = y_norm16.reduce_sum() + y_norm8.reduce_sum() + tail_norm.powi(2);
        let xy = xy16.reduce_sum() + xy8.reduce_sum() + dot(&x[aligned_len..], &other[aligned_len..]);
        cosine_f32_from_sums(x, x_norm, other, xy, y_norm)
    }
}

#[cfg(not(target_arch = "x86_64"))]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_WITH_NORMS_F32_PORTABLE: CosineWithNormsKernel)]
    /// See `cosine_f32_portable` for the SIMD backends.
    #[inline]
    fn cosine_with_norms_f32_portable(x: &[f32], x_norm: f32, y_norm: f32, y: &[f32]) -> f32 {
        // See `cosine_f32_portable` for `min`.
        let dim = x.len().min(y.len());
        let unrolled_len = dim / 16 * 16;
        let mut xy16 = f32x16::zeros();
        for i in (0..unrolled_len).step_by(16) {
            // SAFETY: `i + 16 <= dim`, which is in bounds for both slices.
            let (xv, yv) = unsafe {
                (
                    f32x16::load_unaligned(x.as_ptr().add(i)),
                    f32x16::load_unaligned(y.as_ptr().add(i)),
                )
            };
            xy16.multiply_add(xv, yv);
        }
        let aligned_len = dim / 8 * 8;
        let mut xy8 = f32x8::zeros();
        for i in (unrolled_len..aligned_len).step_by(8) {
            // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
            let (xv, yv) = unsafe {
                (
                    f32x8::load_unaligned(x.as_ptr().add(i)),
                    f32x8::load_unaligned(y.as_ptr().add(i)),
                )
            };
            xy8.multiply_add(xv, yv);
        }
        let xy = xy16.reduce_sum() + xy8.reduce_sum() + dot(&x[aligned_len..], &y[aligned_len..]);
        cosine_f32_with_norms(x, x_norm, y, xy, y_norm)
    }
}

#[cfg(not(target_arch = "x86_64"))]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_WITH_NORMS_F32_BATCH_PORTABLE: CosineWithNormsBatchKernel)]
    fn cosine_with_norms_batch_f32_portable(
        x: &[f32],
        x_norm: f32,
        batch: &[f32],
        y_norms: &[f32],
        dimension: usize,
        output: &mut [f32],
    ) {
        let x = &x[..dimension];
        for ((distance, &y_norm), y) in output
            .iter_mut()
            .zip(y_norms)
            .zip(batch.chunks_exact(dimension))
        {
            *distance = cosine_with_norms_f32_portable(x, x_norm, y_norm, y);
        }
    }
}

#[cfg(not(target_arch = "x86_64"))]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_F32_BATCH_PORTABLE: BatchKernel)]
    /// See `cosine_f32_portable` for the SIMD backends.
    fn cosine_batch_f32_portable(x: &[f32], batch: &[f32], dimension: usize, output: &mut [f32]) {
        let x_norm = norm_l2(x);
        if dimension == 8
            && let Ok(key) = <&[f32; 8]>::try_from(x)
        {
            // SAFETY: the load reads within the eight-element array.
            let key = unsafe { f32x8::load_unaligned(key.as_ptr()) };
            for (distance, y) in output.iter_mut().zip(batch.as_chunks::<8>().0) {
                // SAFETY: the load reads within the eight-element array.
                let yv = unsafe { f32x8::load_unaligned(y.as_ptr()) };
                let xy = key * yv;
                let y2 = yv * yv;
                *distance = cosine_f32_from_sums(x, x_norm, y, xy.reduce_sum(), y2.reduce_sum());
            }
        } else if dimension == 16
            && let Ok(key) = <&[f32; 16]>::try_from(x)
        {
            // SAFETY: the load reads within the sixteen-element array.
            let key = unsafe { f32x16::load_unaligned(key.as_ptr()) };
            for (distance, y) in output.iter_mut().zip(batch.as_chunks::<16>().0) {
                // SAFETY: the load reads within the sixteen-element array.
                let yv = unsafe { f32x16::load_unaligned(y.as_ptr()) };
                let xy = key * yv;
                let y2 = yv * yv;
                *distance = cosine_f32_from_sums(x, x_norm, y, xy.reduce_sum(), y2.reduce_sum());
            }
        } else {
            for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *distance = cosine_f32_portable(x, x_norm, y);
            }
        }
    }
}

#[cfg(not(target_arch = "x86_64"))]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(COSINE_F64_PORTABLE: CosineKernel<f64>)]
    /// `simd::f64` is backed by the baseline NEON or LSX on these architectures.
    #[inline]
    pub(super) fn cosine_f64_portable(x: &[f64], x_norm: f32, y: &[f64]) -> f32 {
        use crate::simd::f64::{f64x4, f64x8};

        // See `cosine_f32_portable` for `min`.
        let dim = x.len().min(y.len());
        let unrolled_len = dim / 8 * 8;
        let mut y_norm8 = f64x8::zeros();
        let mut xy8 = f64x8::zeros();
        for i in (0..unrolled_len).step_by(8) {
            // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
            let (xv, yv) = unsafe {
                (
                    f64x8::load_unaligned(x.as_ptr().add(i)),
                    f64x8::load_unaligned(y.as_ptr().add(i)),
                )
            };
            xy8.multiply_add(xv, yv);
            y_norm8.multiply_add(yv, yv);
        }
        let aligned_len = dim / 4 * 4;
        let mut y_norm4 = f64x4::zeros();
        let mut xy4 = f64x4::zeros();
        for i in (unrolled_len..aligned_len).step_by(4) {
            // SAFETY: `i + 4 <= dim`, which is in bounds for both slices.
            let (xv, yv) = unsafe {
                (
                    f64x4::load_unaligned(x.as_ptr().add(i)),
                    f64x4::load_unaligned(y.as_ptr().add(i)),
                )
            };
            xy4.multiply_add(xv, yv);
            y_norm4.multiply_add(yv, yv);
        }
        let tail_y_norm: f64 = y[aligned_len..].iter().map(|&v| v * v).sum();
        let tail_xy: f64 = x[aligned_len..]
            .iter()
            .zip(y[aligned_len..].iter())
            .map(|(&a, &b)| a * b)
            .sum();

        let y_norm_sq = (y_norm8.reduce_sum() + y_norm4.reduce_sum() + tail_y_norm) as f32;
        let xy = (xy8.reduce_sum() + xy4.reduce_sum() + tail_xy) as f32;
        1.0 - xy / x_norm / y_norm_sq.sqrt()
    }
}

/// Keep ordinary vectors on the SIMD path. If squared norms approach the
/// underflow boundary or overflow, recompute from the original coordinates.
#[inline]
fn cosine_f32_from_sums(x: &[f32], x_norm: f32, y: &[f32], xy: f32, yy: f32) -> f32 {
    if cosine_f32_norm_in_range(x_norm * x_norm, x.len())
        && cosine_f32_norm_in_range(yy, y.len())
        && xy.is_finite()
    {
        1.0 - xy / x_norm / yy.sqrt()
    } else {
        cosine_f32_wide(x, y)
    }
}

#[inline]
fn cosine_f32_with_norms(x: &[f32], x_norm: f32, y: &[f32], xy: f32, y_norm: f32) -> f32 {
    if cosine_f32_norm_in_range(x_norm * x_norm, x.len())
        && cosine_f32_norm_in_range(y_norm * y_norm, y.len())
        && xy.is_finite()
    {
        1.0 - xy / x_norm / y_norm
    } else {
        cosine_f32_wide(x, y)
    }
}

#[inline]
pub(super) fn cosine_f32_norm_in_range(squared_norm: f32, dimension: usize) -> bool {
    // A sum of many subnormal squares can itself be normal. Allow room for
    // their accumulated rounding error instead of checking only is_normal().
    squared_norm.is_normal() && squared_norm >= f32::MIN_POSITIVE * dimension as f32
}

/// Every finite f32 coordinate product and sum fits in f64, even for subnormal
/// coordinates. Widen before multiplication, and narrow only the final distance.
#[cold]
fn cosine_f32_wide(x: &[f32], y: &[f32]) -> f32 {
    let (mut xx, mut xy, mut yy) = (0.0_f64, 0.0_f64, 0.0_f64);
    for (&a, &b) in x.iter().zip(y) {
        let (a, b) = (f64::from(a), f64::from(b));
        xx += a * a;
        xy += a * b;
        yy += b * b;
    }
    // Limit roundoff for self matches; zero vectors still produce NaN.
    (1.0 - (xy / xx.sqrt() / yy.sqrt()).clamp(-1.0, 1.0)) as f32
}

/// Fallback non-SIMD implementation
#[inline]
fn cosine_scalar<T: Dot>(x: &[T], x_norm: f32, y: &[T]) -> f32 {
    let y_sq = dot(y, y);
    let xy = dot(x, y);
    // 1 - xy / (sqrt(x_sq) * sqrt(y_sq))
    1.0 - xy / (x_norm * y_sq.sqrt())
}

#[inline]
pub(crate) fn cosine_scalar_fast<T: Dot>(x: &[T], x_norm: f32, y: &[T], y_norm: f32) -> f32 {
    let xy = dot(x, y);
    // 1 - xy / (sqrt(x_sq) * sqrt(y_sq))
    // use f64 for overflow protection.
    1.0 - (xy / (x_norm * y_norm))
}

/// Cosine distance function between two vectors.
pub fn cosine_distance<T: Cosine>(from: &[T], to: &[T]) -> f32 {
    T::cosine(from, to)
}

/// Writes the [cosine distance](https://en.wikipedia.org/wiki/Cosine_similarity)
/// from `from` to each `dimension`-sized vector in `batch` into the matching
/// element of `output`.
///
/// # Panics
///
/// Panics if `from.len() != dimension`, if `batch.len()` is not a multiple of
/// `dimension`, or if `output.len() != batch.len() / dimension`.
///
/// ```
/// # use lance_linalg::distance::cosine_distance_batch_into;
/// let mut distances = [0.0; 2];
/// cosine_distance_batch_into(&[1.0_f32, 0.0], &[2.0, 0.0, 0.0, 3.0], 2, &mut distances);
/// assert_eq!(distances, [0.0, 1.0]);
/// ```
#[inline]
pub fn cosine_distance_batch_into<T: Cosine>(
    from: &[T],
    batch: &[T],
    dimension: usize,
    output: &mut [f32],
) {
    T::cosine_batch_into(from, batch, dimension, output);
}

/// Compute cosine distances, propagating the null buffer of `to`.
///
/// See [`super::DistanceType::batch`] for supported types and input validation.
#[deprecated(note = "Use DistanceType::Cosine.batch")]
pub fn cosine_distance_arrow_batch(
    from: &dyn Array,
    to: &FixedSizeListArray,
) -> Result<Arc<Float32Array>> {
    super::DistanceType::Cosine.batch(from, to).map(Arc::new)
}

/// Portable scalar reference cosine over f64 inputs. Used by tests to compare
/// against every cosine kernel candidate. Computes
/// `1 - xy / (x_norm * y_norm_sq.sqrt())` in f64 then casts to f32, matching
/// the reduction order of the dispatched kernels.
#[cfg(test)]
fn cosine_fast_scalar(x: &[f64], x_norm: f32, y: &[f64]) -> f32 {
    let xy: f64 = x.iter().zip(y.iter()).map(|(&a, &b)| a * b).sum();
    let y_norm_sq: f64 = y.iter().map(|&v| v * v).sum();
    1.0 - (xy as f32) / x_norm / (y_norm_sq as f32).sqrt()
}

/// Portable scalar reference cosine when both norms are known. Mirrors
/// `Cosine::cosine_with_norms` for testing.
#[cfg(test)]
fn cosine_with_norms_scalar(x: &[f64], x_norm: f32, y_norm: f32, y: &[f64]) -> f32 {
    let xy: f64 = x.iter().zip(y.iter()).map(|(&a, &b)| a * b).sum();
    1.0 - (xy as f32) / x_norm / y_norm
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::test_utils::{
        arbitrary_bf16, arbitrary_f16, arbitrary_f32, arbitrary_f64, arbitrary_vector_pair,
        dimension_shard, run_vector_pair_proptest,
    };
    use approx::assert_relative_eq;
    use lance_core::utils::cpu::Dispatch;
    use num_traits::AsPrimitive;
    use proptest::prelude::*;

    fn cosine_dist_brute_force(x: &[f32], y: &[f32]) -> f32 {
        let xy = x
            .iter()
            .zip(y.iter())
            .map(|(&xi, &yi)| xi * yi)
            .sum::<f32>();
        let x_sq = x.iter().map(|&xi| xi * xi).sum::<f32>().sqrt();
        let y_sq = y.iter().map(|&yi| yi * yi).sum::<f32>().sqrt();
        1.0 - xy / x_sq / y_sq
    }

    #[test]
    fn half_cosine_rejects_mismatched_lengths_before_ffi() {
        let f16_x = [f16::from_f32(1.0)];
        let f16_y = [f16::from_f32(1.0), f16::from_f32(2.0)];
        assert!(
            std::panic::catch_unwind(|| <f16 as Cosine>::cosine_fast(&f16_x, 1.0, &f16_y)).is_err()
        );

        let bf16_x = [bf16::from_f32(1.0)];
        let bf16_y = [bf16::from_f32(1.0), bf16::from_f32(2.0)];
        assert!(
            std::panic::catch_unwind(|| <bf16 as Cosine>::cosine_fast(&bf16_x, 1.0, &bf16_y))
                .is_err()
        );
    }

    #[test]
    fn float_cosine_rejects_mismatched_lengths() {
        let f32_x = [1.0_f32];
        let f32_y = [1.0_f32, 2.0];
        assert!(
            std::panic::catch_unwind(|| <f32 as Cosine>::cosine_fast(&f32_x, 1.0, &f32_y)).is_err()
        );
        assert!(
            std::panic::catch_unwind(|| <f32 as Cosine>::cosine_with_norms(
                &f32_x, 1.0, 1.0, &f32_y
            ))
            .is_err()
        );

        let f64_x = [1.0_f64];
        let f64_y = [1.0_f64, 2.0];
        assert!(
            std::panic::catch_unwind(|| <f64 as Cosine>::cosine_fast(&f64_x, 1.0, &f64_y)).is_err()
        );
    }

    #[test]
    fn test_cosine() {
        let x: Float32Array = (1..9).map(|v| v as f32).collect();
        let y: Float32Array = (100..108).map(|v| v as f32).collect();
        let d = cosine_distance_batch_vec(x.values(), y.values(), 8);
        // from scipy.spatial.distance.cosine
        assert_relative_eq!(d[0], 1.0 - 0.900_957);

        let x = Float32Array::from_iter_values([3.0, 45.0, 7.0, 2.0, 5.0, 20.0, 13.0, 12.0]);
        let y = Float32Array::from_iter_values([2.0, 54.0, 13.0, 15.0, 22.0, 34.0, 50.0, 1.0]);
        let d = cosine_distance_batch_vec(x.values(), y.values(), 8);
        // from sklearn.metrics.pairwise import cosine_similarity
        assert_relative_eq!(d[0], 1.0 - 0.873_580_63);
    }

    #[test]
    fn test_cosine_large() {
        let total = 1024;
        let x = (0..total).map(|v| v as f32).collect::<Vec<_>>();
        let y = (1024..1024 + total).map(|v| v as f32).collect::<Vec<_>>();
        let d = cosine_distance_batch_vec(&x, &y, total);
        assert_relative_eq!(d[0], cosine_dist_brute_force(&x, &y));
    }

    #[test]
    fn test_cosine_not_aligned() {
        let x: Float32Array = vec![16_f32, 32_f32].into();
        let y: Float32Array = vec![1_f32, 2_f32, 4_f32, 8_f32].into();
        let d = cosine_distance_batch_vec(x.values(), y.values(), 2);
        assert_relative_eq!(d[0], 0.0);
        assert_relative_eq!(d[0], 0.0);
    }

    /// Reference implementation of cosine distance, plus error propagation.
    ///
    /// Pass `rel_err` to provide the allowed relative error in the dot product
    /// results. This function will then compute the expected absolute error.
    fn cosine_ref(x: &[f64], y: &[f64], rel_err: f64) -> (f32, f32) {
        let xy = x
            .iter()
            .zip(y.iter())
            .map(|(&xi, &yi)| xi * yi)
            .sum::<f64>();
        let x_sq = x.iter().map(|&xi| xi * xi).sum::<f64>().sqrt();
        let y_sq = y.iter().map(|&yi| yi * yi).sum::<f64>().sqrt();
        let expected = (1.0 - xy / x_sq / y_sq) as f32;

        let factor = 1.0 + rel_err;
        let low = (1.0 - (xy * factor) / (x_sq / factor) / (y_sq / factor)) as f32;
        let high = (1.0 - (xy / factor) / (x_sq * factor) / (y_sq * factor)) as f32;
        let low = (expected - low).abs();
        let high = (expected - high).abs();
        let error = low.max(high);

        (expected, error)
    }

    fn do_cosine_test<T: Cosine + AsPrimitive<f64>>(
        x: &[T],
        y: &[T],
    ) -> std::result::Result<(), TestCaseError> {
        let x_f64 = x.iter().map(|&v| v.as_()).collect::<Vec<_>>();
        let y_f64 = y.iter().map(|&v| v.as_()).collect::<Vec<_>>();

        let (expected, max_error) = cosine_ref(&x_f64, &y_f64, 1e-6);
        let result = T::cosine(x, y);

        prop_assert!(approx::relative_eq!(result, expected, epsilon = max_error));
        Ok(())
    }

    #[rstest::rstest]
    fn test_cosine_f32(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f32, dimension_shard(shard), |x, y| {
            prop_assume!(norm_l2(&x) > 1e-10);
            prop_assume!(norm_l2(&y) > 1e-10);
            do_cosine_test(&x, &y)
        });
    }

    #[rstest::rstest]
    fn test_cosine_f64(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f64, dimension_shard(shard), |x, y| {
            prop_assume!(norm_l2(&x) > 1e-20);
            prop_assume!(norm_l2(&y) > 1e-20);
            do_cosine_test(&x, &y)
        });
    }

    fn assert_extreme_cosine_kernels(x: &[f32], vectors: &[Vec<f32>]) {
        let expected: Vec<f32> = vectors
            .iter()
            .map(|y| {
                let xy: f64 = x
                    .iter()
                    .zip(y)
                    .map(|(&a, &b)| f64::from(a) * f64::from(b))
                    .sum();
                let xx: f64 = x.iter().map(|&a| f64::from(a).powi(2)).sum();
                let yy: f64 = y.iter().map(|&b| f64::from(b).powi(2)).sum();
                (1.0 - xy / (xx * yy).sqrt()) as f32
            })
            .collect();
        let x_norm = norm_l2(x);
        for (y, &want) in vectors.iter().zip(&expected) {
            assert_relative_eq!(f32::cosine(x, y), want, epsilon = 1e-6);
            assert_relative_eq!(
                f32::cosine_with_norms(x, x_norm, norm_l2(y), y),
                want,
                epsilon = 1e-6
            );
            for candidate in COSINE_F32.candidates() {
                if let Some(kernel) = candidate.kernel() {
                    let got = kernel.call(x, x_norm, y);
                    assert_relative_eq!(got, want, epsilon = 1e-6);
                }
            }
            for candidate in COSINE_WITH_NORMS_F32.candidates() {
                if let Some(kernel) = candidate.kernel() {
                    let got = kernel.call(x, x_norm, norm_l2(y), y);
                    assert_relative_eq!(got, want, epsilon = 1e-6);
                }
            }
        }
        let batch: Vec<_> = vectors.iter().flat_map(|y| y.iter().copied()).collect();
        for candidate in COSINE_F32_BATCH.candidates() {
            if let Some(kernel) = candidate.kernel() {
                let mut got = vec![f32::NAN; vectors.len()];
                kernel.call(x, &batch, x.len(), &mut got);
                for (&got, &want) in got.iter().zip(&expected) {
                    assert_relative_eq!(got, want, epsilon = 1e-6);
                }
            }
        }
        let y_norms: Vec<_> = vectors.iter().map(|y| norm_l2(y)).collect();
        let mut got = vec![f32::NAN; vectors.len()];
        f32::cosine_with_norms_batch_into(x, x_norm, &batch, &y_norms, x.len(), &mut got);
        for (&got, &want) in got.iter().zip(&expected) {
            assert_relative_eq!(got, want, epsilon = 1e-6);
        }
        for candidate in COSINE_WITH_NORMS_F32_BATCH.candidates() {
            if let Some(kernel) = candidate.kernel() {
                let mut got = vec![f32::NAN; vectors.len()];
                kernel.call(x, x_norm, &batch, &y_norms, x.len(), &mut got);
                for (&got, &want) in got.iter().zip(&expected) {
                    assert_relative_eq!(got, want, epsilon = 1e-6);
                }
            }
        }
    }

    #[rstest::rstest]
    fn test_cosine_f32_extreme_magnitudes(
        #[values(2, 8, 16, 33, 1024)] dimension: usize,
        #[values(1, 3, 4, 5, 7, 8, 9)] rows: usize,
    ) {
        let scales = [
            f32::from_bits(1),
            f32::MIN_POSITIVE,
            1e-30,
            1e-20,
            1.0,
            1e20,
            f32::MAX,
        ];
        for x_scale in scales {
            for y_scale in scales {
                let mut x = vec![0.0; dimension];
                x[0] = x_scale;
                let mut y = vec![0.0; dimension];
                y[0] = y_scale;
                let mut angled = vec![0.0; dimension];
                angled[0] = 0.5 * y_scale;
                angled[1] = 0.8660254 * y_scale;
                let opposite = y.iter().map(|v| -v).collect();
                let mut orthogonal = vec![0.0; dimension];
                orthogonal[1] = y_scale;
                // Exercise four-row tiles, scalar remainders, and their boundary.
                let vectors = [y, angled, opposite, orthogonal]
                    .into_iter()
                    .cycle()
                    .take(rows)
                    .collect::<Vec<_>>();
                assert_extreme_cosine_kernels(&x, &vectors);
            }
        }
    }

    #[rstest::rstest]
    fn test_cosine_f32_dense_extreme_magnitudes(#[values(8, 16, 33, 1024)] dimension: usize) {
        for scale in [1e-22, 1e-21, 1e-20, 1e18, 1e19, 1e20] {
            let x = vec![scale; dimension];
            let y = (0..dimension)
                .map(|i| {
                    if i % 2 == 0 {
                        scale * 0.5
                    } else {
                        -scale * 0.75
                    }
                })
                .collect();
            assert_extreme_cosine_kernels(&x, &[x.clone(), y]);
        }
    }

    /// Checks one cosine distance against an f64 reference. The absolute
    /// `epsilon` covers inputs with extreme dynamic range, where a near-zero
    /// result differs between f32 and f64 accumulation by more than
    /// `max_relative` of itself.
    fn check_cosine(
        got: f32,
        want: f32,
        kernel: &str,
        dimension: usize,
    ) -> std::result::Result<(), TestCaseError> {
        prop_assert!(
            approx::relative_eq!(got, want, max_relative = 1e-3, epsilon = 1e-6),
            "{kernel} at dim {dimension}: {got} != {want}"
        );
        Ok(())
    }

    /// Every host-supported f32 kernel, single-pair and batch, must agree with
    /// an f64 reference. Prefixes of length 8 and 16 pin the batch kernels'
    /// PQ-width fast paths regardless of the generated dimension.
    #[rstest::rstest]
    fn test_cosine_f32_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f32, dimension_shard(shard), |x, y| {
            for dimension in [8, 16, x.len()].into_iter().filter(|&d| d <= x.len()) {
                let (x, y) = (&x[..dimension], &y[..dimension]);
                let (x_norm, y_norm) = (norm_l2(x), norm_l2(y));
                if x_norm <= 1e-10 || y_norm <= 1e-10 {
                    continue;
                }
                let x_f64: Vec<f64> = x.iter().map(|&v| v as f64).collect();
                let y_f64: Vec<f64> = y.iter().map(|&v| v as f64).collect();
                let want = cosine_fast_scalar(&x_f64, x_norm, &y_f64);
                let want_with_norms = cosine_with_norms_scalar(&x_f64, x_norm, y_norm, &y_f64);
                let want_self = cosine_fast_scalar(&x_f64, x_norm, &x_f64);

                for candidate in COSINE_F32.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    check_cosine(kernel.call(x, x_norm, y), want, candidate.name(), dimension)?;
                }

                for candidate in COSINE_WITH_NORMS_F32.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    let got = kernel.call(x, x_norm, y_norm, y);
                    check_cosine(got, want_with_norms, candidate.name(), dimension)?;
                }

                let batch = [y, x].concat();
                let mut pq_width_result = None;
                for candidate in COSINE_F32_BATCH.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    let mut got = [f32::NAN; 2];
                    kernel.call(x, &batch, dimension, &mut got);
                    check_cosine(got[0], want, candidate.name(), dimension)?;
                    check_cosine(got[1], want_self, candidate.name(), dimension)?;

                    // At the PQ widths every candidate shares one reduction
                    // order, except the x86 portable kernel at 16 dimensions,
                    // which cannot use the AVX `f32x16`.
                    let shares_pq_path = dimension == 8
                        || (dimension == 16
                            && (cfg!(not(target_arch = "x86_64"))
                                || !candidate.features().is_empty()));
                    if shares_pq_path {
                        let bits = got.map(f32::to_bits);
                        let (first, first_bits) =
                            *pq_width_result.get_or_insert((candidate.name(), bits));
                        prop_assert_eq!(
                            bits,
                            first_bits,
                            "{} and {} differ at dim {}",
                            candidate.name(),
                            first,
                            dimension
                        );
                    }
                }
            }
            Ok(())
        });
    }

    /// Every host-supported f64 kernel must agree with an f64 reference.
    #[rstest::rstest]
    fn test_cosine_f64_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f64, dimension_shard(shard), |x, y| {
            prop_assume!(norm_l2(&x) > 1e-20);
            prop_assume!(norm_l2(&y) > 1e-20);
            let x_norm = norm_l2(&x);
            let want = cosine_fast_scalar(&x, x_norm, &y);
            for candidate in COSINE_F64.candidates() {
                let Some(kernel) = candidate.kernel() else {
                    continue;
                };
                check_cosine(kernel.call(&x, x_norm, &y), want, candidate.name(), x.len())?;
            }
            Ok(())
        });
    }

    /// Every host-supported half-precision kernel must agree with an f64
    /// reference.
    fn check_half_cosine_kernels<T: Cosine + AsPrimitive<f64>>(
        dispatch: &Dispatch<CosineKernel<T>>,
        x: &[T],
        y: &[T],
    ) -> std::result::Result<(), TestCaseError> {
        let x_norm = norm_l2(x);
        prop_assume!(x_norm > 1e-6);
        prop_assume!(norm_l2(y) > 1e-6);
        let x_f64 = x.iter().map(|&v| v.as_()).collect::<Vec<_>>();
        let y_f64 = y.iter().map(|&v| v.as_()).collect::<Vec<_>>();
        let (want, max_error) = cosine_ref(&x_f64, &y_f64, 1e-6);
        for candidate in dispatch.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let got = kernel.call(x, x_norm, y);
            prop_assert!(
                approx::relative_eq!(got, want, epsilon = max_error),
                "{} at dim {}: {got} != {want}",
                candidate.name(),
                x.len()
            );
            // The C candidates' safe wrappers clamp the length to the shorter
            // slice, so extra elements on either side must not change the
            // result. The scalar candidate is the one without features.
            if candidate.features().is_empty() {
                continue;
            }
            for (x, y) in [(x, &[y, x].concat()[..]), (&[x, y].concat()[..], y)] {
                let clamped = kernel.call(x, x_norm, y);
                prop_assert!(
                    clamped.to_bits() == got.to_bits(),
                    "{} at lengths {} and {}: {clamped} != {got}",
                    candidate.name(),
                    x.len(),
                    y.len()
                );
            }
        }
        Ok(())
    }

    #[test]
    fn test_cosine_half_kernels_short_lengths() {
        run_vector_pair_proptest(arbitrary_f16, 0..4, |x, y| {
            check_half_cosine_kernels(&COSINE_F16, &x, &y)
        });
        run_vector_pair_proptest(arbitrary_bf16, 0..4, |x, y| {
            check_half_cosine_kernels(&COSINE_BF16, &x, &y)
        });
    }

    #[rstest::rstest]
    fn test_cosine_f16_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f16, dimension_shard(shard), |x, y| {
            check_half_cosine_kernels(&COSINE_F16, &x, &y)
        });
    }

    #[rstest::rstest]
    fn test_cosine_bf16_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_bf16, dimension_shard(shard), |x, y| {
            check_half_cosine_kernels(&COSINE_BF16, &x, &y)
        });
    }

    proptest::proptest! {
        #[test]
        fn test_cosine_f16((x, y) in arbitrary_vector_pair(arbitrary_f16, 4..4048)) {
            // Cosine requires non-zero vectors
            prop_assume!(norm_l2(&x) > 1e-6);
            prop_assume!(norm_l2(&y) > 1e-6);
            do_cosine_test(&x, &y)?;
        }

        #[test]
        fn test_cosine_bf16((x, y) in arbitrary_vector_pair(arbitrary_bf16, 4..4048)){
            prop_assume!(norm_l2(&x) > 1e-6);
            prop_assume!(norm_l2(&y) > 1e-6);
            do_cosine_test(&x, &y)?;
        }
    }

    /// The f32 arrow path fills every distance with one batch kernel call; it
    /// must match the per-vector `cosine` and keep the targets' nulls.
    #[rstest::rstest]
    #[case::dim_8(8)]
    #[case::dim_40(40)]
    fn test_cosine_arrow_batch_f32_matches_per_vector(#[case] dimension: usize) {
        let num_vectors = 70;
        let x: Vec<f32> = (0..dimension)
            .map(|index| (index % 13) as f32 * 0.25 + 1.0)
            .collect();
        let batch: Vec<f32> = (0..dimension * num_vectors)
            .map(|index| (index % 11) as f32 * 0.5 - 2.0)
            .collect();
        let nulls = arrow_buffer::NullBuffer::from_iter((0..num_vectors).map(|i| i % 3 != 0));
        let to = FixedSizeListArray::try_new(
            Arc::new(arrow_schema::Field::new(
                "item",
                arrow_schema::DataType::Float32,
                true,
            )),
            dimension as i32,
            Arc::new(Float32Array::from(batch.clone())),
            Some(nulls.clone()),
        )
        .unwrap();

        let got = crate::distance::DistanceType::Cosine
            .batch(&Float32Array::from(x.clone()), &to)
            .unwrap();

        assert_eq!(got.nulls(), Some(&nulls));
        for (got, vector) in got.values().iter().zip(batch.chunks_exact(dimension)) {
            assert_relative_eq!(*got, f32::cosine(&x, vector), max_relative = 1e-5);
        }
    }

    fn cosine_distance_batch_vec<T: Cosine>(from: &[T], to: &[T], dimension: usize) -> Vec<f32> {
        let mut distances = vec![0.0; to.len() / dimension];
        cosine_distance_batch_into(from, to, dimension, &mut distances);
        distances
    }

    /// `cosine_batch_into` must agree with the per-vector `cosine`, both for
    /// the f32 batch kernel and for the per-vector default that f64 uses.
    #[rstest::rstest]
    #[case::dim_8(8)]
    #[case::dim_12(12)]
    #[case::dim_16(16)]
    #[case::dim_40(40)]
    #[case::dim_1024(1024)]
    fn test_cosine_batch_into_matches_per_vector(#[case] dimension: usize) {
        fn check<T: Cosine + num_traits::FromPrimitive + Copy>(dimension: usize) {
            let num_vectors = 130;
            let x: Vec<T> = (0..dimension)
                .map(|index| T::from_f32((index % 13) as f32 * 0.25 + 1.0).unwrap())
                .collect();
            let batch: Vec<T> = (0..dimension * num_vectors)
                .map(|index| T::from_f32((index % 11) as f32 * 0.5 - 2.0).unwrap())
                .collect();

            let mut got = vec![f32::NAN; num_vectors];
            T::cosine_batch_into(&x, &batch, dimension, &mut got);

            for (distance, vector) in got.iter().zip(batch.chunks_exact(dimension)) {
                let expected = T::cosine(&x, vector);
                assert_relative_eq!(*distance, expected, max_relative = 1e-5, epsilon = 1e-6);
            }
        }
        check::<f16>(dimension);
        check::<f32>(dimension);
        check::<f64>(dimension);
    }

    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    #[test]
    fn test_cosine_f16_batch_neon_adversarial() {
        let dims = [0, 1, 3, 7, 8, 15, 16, 24, 31, 32, 48, 64, 128, 384, 768];
        let batch_sizes = [0, 1, 2, 3, 4, 5, 7, 8, 15, 16, 17];
        assert_eq!(
            COSINE_F16_BATCH.selected().name(),
            neon::COSINE_F16_BATCH_NEON.name()
        );
        let pair_kernel = COSINE_F16.get();

        // 0. dim == 0 is rejected by assert_batch_output_layout, and the kernel
        // itself handles num_rows == 0 cleanly.
        assert!(
            std::panic::catch_unwind(|| {
                let mut out = [];
                f16::cosine_batch_into(&[], &[], 0, &mut out);
            })
            .is_err()
        );
        COSINE_F16_BATCH.get().call(&[], &[], 0, &mut []);

        // 1. Dimensions x batch sizes vs single-pair COSINE_F16 and cosine_scalar.
        for &dim in &dims[1..] {
            let x: Vec<f16> = (0..dim)
                .map(|i| f16::from_f32((i as f32 * 0.37).sin() + 1.25))
                .collect();
            let x_norm = norm_l2(&x);
            for &rows in &batch_sizes {
                let batch: Vec<f16> = (0..rows * dim)
                    .map(|i| f16::from_f32((i as f32 * 0.73).cos() * 2.0 + 0.5))
                    .collect();
                let mut got = vec![f32::NAN; rows];
                f16::cosine_batch_into(&x, &batch, dim, &mut got);

                for (r, &d) in got.iter().enumerate() {
                    let y = &batch[r * dim..(r + 1) * dim];
                    let expected_pair = pair_kernel.call(&x, x_norm, y);
                    let expected_scalar = cosine_scalar(&x, x_norm, y);
                    assert_relative_eq!(d, expected_pair, max_relative = 1e-5, epsilon = 1e-6);
                    assert_relative_eq!(d, expected_scalar, max_relative = 1e-5, epsilon = 1e-6);
                }
            }
        }

        // 2. Batch-split bit identity (4 rows vs 3 + 1 rows).
        for &dim in &[7, 8, 16, 31, 32, 64, 131] {
            let x: Vec<f16> = (0..dim)
                .map(|i| f16::from_f32((i as f32 * 0.19).cos() + 0.5))
                .collect();
            let batch: Vec<f16> = (0..4 * dim)
                .map(|i| f16::from_f32((i as f32 * 0.41).sin() * 3.0))
                .collect();
            let mut full = vec![0.0; 4];
            let mut part_a = vec![0.0; 3];
            let mut part_b = vec![0.0; 1];
            f16::cosine_batch_into(&x, &batch, dim, &mut full);
            f16::cosine_batch_into(&x, &batch[..3 * dim], dim, &mut part_a);
            f16::cosine_batch_into(&x, &batch[3 * dim..], dim, &mut part_b);
            for r in 0..3 {
                assert_eq!(full[r].to_bits(), part_a[r].to_bits());
            }
            assert_eq!(full[3].to_bits(), part_b[0].to_bits());
        }

        // 3. Zero vectors, identical/opposite, subnormals, large+small orthogonal
        // cancellation, NaN, and +/-Inf across fixed and tiled paths.
        for &dim in &[8, 16, 32, 33, 131] {
            let ones = vec![f16::from_f32(1.0); dim];
            let zeros = vec![f16::ZERO; dim];
            let neg_ones = vec![f16::from_f32(-1.0); dim];
            let mut subnorm = vec![f16::from_bits(1); dim];
            subnorm[0] = f16::from_bits(0x03ff); // max subnormal
            let mut nan_vec = ones.clone();
            nan_vec[dim - 1] = f16::NAN;
            let mut pos_inf = ones.clone();
            pos_inf[0] = f16::INFINITY;
            let mut neg_inf = ones.clone();
            neg_inf[0] = f16::NEG_INFINITY;
            let mut large_ortho = vec![f16::ZERO; dim];
            large_ortho[0] = f16::from_f32(65504.0);
            let mut small_ortho = vec![f16::ZERO; dim];
            small_ortho[1] = f16::from_f32(1.0);

            let rows = [
                ones.clone(),
                neg_ones,
                zeros.clone(),
                subnorm,
                nan_vec,
                pos_inf,
                neg_inf,
                large_ortho.clone(),
                small_ortho,
            ];
            let flat: Vec<f16> = rows.iter().flatten().copied().collect();

            // Non-zero query
            let mut out = vec![0.0; rows.len()];
            f16::cosine_batch_into(&ones, &flat, dim, &mut out);
            let ones_norm = norm_l2(&ones);
            assert_relative_eq!(out[0], 0.0, epsilon = 1e-6); // identical
            assert_relative_eq!(out[1], 2.0, epsilon = 1e-6); // opposite
            assert!(out[2].is_nan()); // zero target
            assert_relative_eq!(
                out[3],
                cosine_scalar(&ones, ones_norm, &rows[3]),
                max_relative = 1e-5,
                epsilon = 1e-6
            );
            assert!(out[4].is_nan()); // NaN
            assert!(out[5].is_nan()); // +Inf / +Inf
            assert!(out[6].is_nan()); // -Inf / +Inf

            // Zero query
            let mut out_zero_q = vec![0.0; rows.len()];
            f16::cosine_batch_into(&zeros, &flat, dim, &mut out_zero_q);
            assert!(out_zero_q.iter().all(|v| v.is_nan()));

            // Disjoint orthogonal large + small components
            let mut out_ortho = vec![0.0; 1];
            f16::cosine_batch_into(&large_ortho, &rows[8], dim, &mut out_ortho);
            assert_relative_eq!(out_ortho[0], 1.0, epsilon = 1e-6);
        }

        // 4. Self-match rounding regression: t = 2^-12 previously produced
        // negative distances (-1.19e-7 at dim=8, -5.96e-8 at dim=3), which
        // flat KNN `_distance >= 0` filters would drop.
        let t = f16::from_f32(2.0f32.powi(-12));
        for v in [
            vec![
                f16::from_f32(1.0),
                f16::ZERO,
                t,
                t,
                f16::ZERO,
                f16::ZERO,
                f16::ZERO,
                f16::ZERO,
            ],
            vec![f16::from_f32(1.0), t, t],
        ] {
            let dim = v.len();
            let batch_5: Vec<f16> = std::iter::repeat_n(&v, 5).flatten().copied().collect();
            let mut out_5 = vec![f32::NAN; 5];
            f16::cosine_batch_into(&v, &batch_5, dim, &mut out_5);
            for d in out_5 {
                assert_eq!(d, 0.0, "dim={dim}: expected exact 0.0 self-match, got {d}");
                assert!(d >= 0.0);
            }
        }
    }

    #[rstest::rstest]
    #[case::short(1)]
    #[case::long(3)]
    fn test_cosine_batch_into_rejects_wrong_output_len(#[case] output_len: usize) {
        let batch = [1.0_f32; 4];
        let mut output = vec![0.0; output_len];
        let result = std::panic::catch_unwind(move || {
            cosine_distance_batch_into(&[1.0_f32, 2.0], &batch, 2, &mut output)
        });
        assert!(result.is_err());
    }

    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    #[test]
    fn test_cosine_f32_batch_neon_adversarial() {
        let neon_kernel = neon::COSINE_F32_BATCH_NEON
            .kernel()
            .expect("COSINE_F32_BATCH_NEON must be available on aarch64 LE");
        let portable_kernel = COSINE_F32_BATCH_PORTABLE
            .kernel()
            .expect("COSINE_F32_BATCH_PORTABLE must be available");

        // Dimensions 1..=131 (including 8, 12, 16, 24) and row counts 0..=9.
        for dim in 1..=131usize {
            let x: Vec<f32> = (0..dim)
                .map(|i| (((i * 37 + dim * 13) % 97) as f32 - 48.0) / 17.0)
                .collect();
            for rows in 0..=9usize {
                let batch: Vec<f32> = (0..rows * dim)
                    .map(|i| (((i * 29 + dim * 7 + 5) % 89) as f32 - 44.0) / 13.0)
                    .collect();
                let mut got = vec![f32::NAN; rows];
                let mut want = vec![f32::NAN; rows];
                neon_kernel.call(&x, &batch, dim, &mut got);
                portable_kernel.call(&x, &batch, dim, &mut want);
                for r in 0..rows {
                    if dim == 8 || dim == 16 {
                        assert_eq!(
                            got[r].to_bits(),
                            want[r].to_bits(),
                            "PQ-width bit mismatch dim={dim} rows={rows} r={r}: got={:#x} want={:#x}",
                            got[r].to_bits(),
                            want[r].to_bits()
                        );
                    } else if want[r].is_nan() {
                        assert!(got[r].is_nan(), "dim={dim} rows={rows} r={r}: expected NaN");
                    } else {
                        assert_relative_eq!(got[r], want[r], max_relative = 1e-3, epsilon = 1e-6);
                    }
                }
            }
        }

        // Cross-tile and 4 vs 3+1 batch-split bit identity.
        for &dim in &[4usize, 8, 12, 16, 17, 24, 65, 1536] {
            let x: Vec<f32> = (0..dim).map(|i| (i as f32 * 0.13).sin() + 0.5).collect();
            let batch: Vec<f32> = (0..4 * dim)
                .map(|i| (i as f32 * 0.19 + 0.7).cos() + 0.25)
                .collect();
            let mut out_4 = [f32::NAN; 4];
            let mut out_3_1 = [f32::NAN; 4];
            neon_kernel.call(&x, &batch, dim, &mut out_4);
            neon_kernel.call(&x, &batch[..3 * dim], dim, &mut out_3_1[..3]);
            neon_kernel.call(&x, &batch[3 * dim..], dim, &mut out_3_1[3..]);
            for r in 0..4 {
                assert_eq!(
                    out_4[r].to_bits(),
                    out_3_1[r].to_bits(),
                    "batch-split dim={dim} row={r}: 4-row={:#x} != 3+1={:#x}",
                    out_4[r].to_bits(),
                    out_3_1[r].to_bits()
                );
            }
        }

        // Strong non-FMA cancellation check on the 8-D NEON fast path:
        // x[0, 1, 4] = (4097, 1, 4097) with target rows alternating
        // (4097, 1, -4097) and (-4097, 1, 4097). Without FMA contraction,
        // round(4097^2) + 1.0 = 16,785,408.0 and distance is exactly 1.0.
        // Fusing either multiply-add yields 0.99999994 on one of the row types.
        let x_fma8 = [4097.0f32, 1.0, 0.0, 0.0, 4097.0, 0.0, 0.0, 0.0];
        let y_fma_a = [4097.0f32, 1.0, 0.0, 0.0, -4097.0, 0.0, 0.0, 0.0];
        let y_fma_b = [-4097.0f32, 1.0, 0.0, 0.0, 4097.0, 0.0, 0.0, 0.0];
        let mut batch_fma8 = Vec::with_capacity(5 * 8);
        for row in [&y_fma_a, &y_fma_b, &y_fma_a, &y_fma_b, &y_fma_a] {
            batch_fma8.extend_from_slice(row);
        }
        let mut got_fma8 = [f32::NAN; 5];
        let mut want_fma8 = [f32::NAN; 5];
        neon_kernel.call(&x_fma8, &batch_fma8, 8, &mut got_fma8);
        portable_kernel.call(&x_fma8, &batch_fma8, 8, &mut want_fma8);
        for r in 0..5 {
            assert_eq!(
                got_fma8[r].to_bits(),
                1.0f32.to_bits(),
                "non-FMA dim=8 row={r}: got={} ({:#x}), want=1.0",
                got_fma8[r],
                got_fma8[r].to_bits()
            );
            assert_eq!(got_fma8[r].to_bits(), want_fma8[r].to_bits());
        }

        // Regression tests for R1 16-lane accumulation accuracy & overflow:
        // 32-D near-overflow vector: old 16-lane sum stays at f32::MAX (dist ~ -1.19e-7).
        let mut y32 = [0.0f32; 32];
        y32[0] = 2.0f32.powi(64) - 2.0f32.powi(40);
        y32[4] = 13.0 * 2.0f32.powi(48);
        y32[20] = 13.0 * 2.0f32.powi(48);
        let x32: Vec<f32> = y32.iter().map(|&v| v * 2.0f32.powi(-64)).collect();
        let batch32 = y32.repeat(5);
        let mut got32 = [f32::NAN; 5];
        let mut want32 = [f32::NAN; 5];
        neon_kernel.call(&x32, &batch32, 32, &mut got32);
        portable_kernel.call(&x32, &batch32, 32, &mut want32);
        for r in 0..5 {
            assert_eq!(
                got32[r].to_bits(),
                want32[r].to_bits(),
                "32-D overflow regression row={r}: got={} want={}",
                got32[r],
                want32[r]
            );
        }

        // 512-D self-match with small terms at i % 4 == 0 && i % 16 != 0.
        let mut x512 = vec![0.0f32; 512];
        x512[0] = 1.0;
        for (i, v) in x512.iter_mut().enumerate().skip(1) {
            if i % 4 == 0 && i % 16 != 0 {
                *v = 2.0f32.powi(-12);
            }
        }
        let batch512 = x512.repeat(5);
        let mut got512 = [f32::NAN; 5];
        let mut want512 = [f32::NAN; 5];
        neon_kernel.call(&x512, &batch512, 512, &mut got512);
        portable_kernel.call(&x512, &batch512, 512, &mut want512);
        for r in 0..5 {
            assert_eq!(got512[r].to_bits(), want512[r].to_bits());
            assert_relative_eq!(got512[r], 0.0, epsilon = 1e-6);
        }

        // Edge cases: zero query, zero target, NaN, +Inf, -Inf, -0.0, self-match.
        for &dim in &[4usize, 8, 12, 16, 17] {
            let x_ones = vec![1.0f32; dim];
            let row_self = vec![1.0f32; dim];
            let row_zero = vec![0.0f32; dim];
            let row_neg0 = vec![-0.0f32; dim];
            let mut row_inf = vec![1.0f32; dim];
            row_inf[0] = f32::INFINITY;
            let mut row_ninf = vec![1.0f32; dim];
            row_ninf[0] = f32::NEG_INFINITY;
            let mut row_nan = vec![1.0f32; dim];
            row_nan[0] = f32::NAN;
            let mut batch_sp = Vec::with_capacity(6 * dim);
            for row in [
                &row_self, &row_zero, &row_neg0, &row_inf, &row_ninf, &row_nan,
            ] {
                batch_sp.extend_from_slice(row);
            }
            let mut got = vec![0.0f32; 6];
            let mut want = vec![0.0f32; 6];
            neon_kernel.call(&x_ones, &batch_sp, dim, &mut got);
            portable_kernel.call(&x_ones, &batch_sp, dim, &mut want);
            assert_eq!(
                got[0].to_bits(),
                want[0].to_bits(),
                "dim={dim} self-match must match portable"
            );
            assert_relative_eq!(got[0], 0.0, epsilon = 1e-6);
            for r in 1..6 {
                assert!(
                    got[r].is_nan(),
                    "dim={dim} row={r}: expected NaN, got {} (want {})",
                    got[r],
                    want[r]
                );
            }

            // Zero query produces NaN for all rows.
            let x_zero = vec![0.0f32; dim];
            neon_kernel.call(&x_zero, &batch_sp, dim, &mut got);
            for (r, &v) in got.iter().enumerate() {
                assert!(v.is_nan(), "dim={dim} zero-query row={r}: got {v}");
            }

            // NaN in query propagates to all rows.
            let mut x_nan = vec![1.0f32; dim];
            x_nan[dim - 1] = f32::NAN;
            neon_kernel.call(&x_nan, &batch_sp, dim, &mut got);
            for (r, &v) in got.iter().enumerate() {
                assert!(v.is_nan(), "dim={dim} nan-query row={r}: got {v}");
            }
        }
    }

    fn assert_cosine_with_norms_batch_parity<T>(
        dims: &[usize],
        rows_list: &[usize],
        conv: fn(f32) -> T,
        eps: f32,
        require_exact_bits: bool,
    ) where
        T: Cosine + Dot + Normalize + Copy + std::fmt::Debug,
    {
        for &dim in dims {
            let x: Vec<T> = (0..dim)
                .map(|i| conv(((i as f32 * 0.37).sin()) * 1.5))
                .collect();
            let x_norm = T::norm_l2(&x);
            for &rows in rows_list {
                let batch: Vec<T> = (0..rows * dim)
                    .map(|i| conv(((i as f32 * 0.19).cos()) * 1.7))
                    .collect();
                let y_norms: Vec<f32> = batch.chunks_exact(dim).map(T::norm_l2).collect();
                let mut got = vec![f32::NAN; rows];
                T::cosine_with_norms_batch_into(&x, x_norm, &batch, &y_norms, dim, &mut got);
                for (r, (y, &y_norm)) in batch.chunks_exact(dim).zip(&y_norms).enumerate() {
                    let want = T::cosine_with_norms(&x, x_norm, y_norm, y);
                    if want.is_nan() {
                        assert!(
                            got[r].is_nan(),
                            "dim={dim} rows={rows} row={r}: expected NaN, got {}",
                            got[r]
                        );
                    } else if require_exact_bits {
                        assert_eq!(
                            got[r].to_bits(),
                            want.to_bits(),
                            "dim={dim} rows={rows} row={r}: got {} want {}",
                            got[r],
                            want
                        );
                    } else {
                        assert_relative_eq!(got[r], want, epsilon = eps, max_relative = eps);
                    }
                }
            }
        }
    }

    #[test]
    fn test_cosine_with_norms_batch_parity_and_edges() {
        let dims = [1, 4, 7, 8, 12, 16, 17, 24, 128, 131];
        let rows = [0, 1, 3, 4, 5, 7, 9];
        assert_cosine_with_norms_batch_parity::<f32>(&dims, &rows, |v| v, 0.0, true);
        assert_cosine_with_norms_batch_parity::<f16>(&dims, &rows, f16::from_f32, 1e-4, false);
        assert_cosine_with_norms_batch_parity::<bf16>(&dims, &rows, bf16::from_f32, 1e-4, false);
        assert_cosine_with_norms_batch_parity::<f64>(&dims, &rows, |v| v as f64, 1e-6, false);

        // Orthogonal cancellation: [8192, 1, 8192, 1] vs [±4097, ...]
        let q_cancel = [8192.0f32, 1.0, 8192.0, 1.0];
        let q_cancel_norm = f32::norm_l2(&q_cancel);
        let b_cancel = [
            1.0f32, -8192.0, -1.0, 8192.0, 4097.0, -4097.0, -4097.0, 4097.0,
        ];
        let norms_cancel: Vec<f32> = b_cancel
            .as_chunks::<4>()
            .0
            .iter()
            .map(|v| f32::norm_l2(v))
            .collect();
        let mut out_cancel = [0.0f32; 2];
        f32::cosine_with_norms_batch_into(
            &q_cancel,
            q_cancel_norm,
            &b_cancel,
            &norms_cancel,
            4,
            &mut out_cancel,
        );
        for (r, (y, &yn)) in b_cancel
            .as_chunks::<4>()
            .0
            .iter()
            .zip(&norms_cancel)
            .enumerate()
        {
            assert_eq!(
                out_cancel[r].to_bits(),
                f32::cosine_with_norms(&q_cancel, q_cancel_norm, yn, y).to_bits()
            );
        }

        // Near-parallel f16 ranking-order regression test (matches scalar f32 finalization).
        let q_rank = [f16::from_f32(1.0), f16::from_f32(1.0)];
        let q_rank_norm = f16::norm_l2(&q_rank);
        let b_rank = [
            f16::from_f32(978.0 / 1024.0),  // 0.955078125
            f16::from_f32(980.0 / 1024.0),  // 0.95703125
            f16::from_f32(1076.0 / 1024.0), // 1.05078125
            f16::from_f32(1078.0 / 1024.0), // 1.052734375
        ];
        let n_rank: Vec<f32> = b_rank
            .as_chunks::<2>()
            .0
            .iter()
            .map(|v| f16::norm_l2(v))
            .collect();
        let mut o_rank = [0.0f32; 2];
        f16::cosine_with_norms_batch_into(&q_rank, q_rank_norm, &b_rank, &n_rank, 2, &mut o_rank);
        for (r, (y, &yn)) in b_rank.as_chunks::<2>().0.iter().zip(&n_rank).enumerate() {
            let want = f16::cosine_with_norms(&q_rank, q_rank_norm, yn, y);
            assert_eq!(
                o_rank[r].to_bits(),
                want.to_bits(),
                "f16 rank row={r}: got {} want {}",
                o_rank[r],
                want
            );
        }
        assert!(o_rank[0] < o_rank[1], "row A must still rank before row B");

        // Special IEEE-754 values (zero, -0.0, +Inf, -Inf, NaN) across f32 & f16.
        for &dim in &[4usize, 8, 17, 24] {
            let specials_f32: [Vec<f32>; 5] = [
                vec![0.0; dim],
                vec![-0.0; dim],
                {
                    let mut v = vec![1.0; dim];
                    v[0] = f32::INFINITY;
                    v
                },
                {
                    let mut v = vec![1.0; dim];
                    v[0] = f32::NEG_INFINITY;
                    v
                },
                {
                    let mut v = vec![1.0; dim];
                    v[0] = f32::NAN;
                    v
                },
            ];
            let x32 = vec![1.0f32; dim];
            let x32_norm = f32::norm_l2(&x32);
            let b32: Vec<f32> = specials_f32
                .iter()
                .flat_map(|v| v.iter().copied())
                .collect();
            let n32: Vec<f32> = specials_f32.iter().map(|v| f32::norm_l2(v)).collect();
            let mut o32 = vec![0.0f32; specials_f32.len()];
            f32::cosine_with_norms_batch_into(&x32, x32_norm, &b32, &n32, dim, &mut o32);
            for (r, (y, &yn)) in specials_f32.iter().zip(&n32).enumerate() {
                let want = f32::cosine_with_norms(&x32, x32_norm, yn, y);
                assert_eq!(o32[r].is_nan(), want.is_nan(), "f32 dim={dim} row={r}");
            }

            let x16 = vec![f16::from_f32(1.0); dim];
            let x16_norm = f16::norm_l2(&x16);
            let b16: Vec<f16> = b32.iter().copied().map(f16::from_f32).collect();
            let n16: Vec<f32> = b16.chunks_exact(dim).map(f16::norm_l2).collect();
            let mut o16 = vec![0.0f32; specials_f32.len()];
            f16::cosine_with_norms_batch_into(&x16, x16_norm, &b16, &n16, dim, &mut o16);
            for (r, (y, &yn)) in b16.chunks_exact(dim).zip(&n16).enumerate() {
                let want = f16::cosine_with_norms(&x16, x16_norm, yn, y);
                assert_eq!(o16[r].is_nan(), want.is_nan(), "f16 dim={dim} row={r}");
            }
        }
    }

    #[test]
    fn test_cosine_with_norms_batch_mismatched_lengths_panic() {
        let mut out = [0.0f32; 2];
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                f32::cosine_with_norms_batch_into(
                    &[1.0, 0.0],
                    1.0,
                    &[1.0, 0.0, 0.0, 1.0],
                    &[1.0], // short y_norms
                    2,
                    &mut out,
                );
            }))
            .is_err()
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                f32::cosine_with_norms_batch_into(&[], 0.0, &[], &[], 0, &mut []);
            }))
            .is_err()
        );
        assert!(
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                f16::cosine_with_norms_batch_into(
                    &[f16::from_f32(1.0), f16::from_f32(0.0)],
                    1.0,
                    &[f16::from_f32(1.0), f16::from_f32(0.0)],
                    &[1.0, 1.0], // long y_norms
                    2,
                    &mut [0.0],
                );
            }))
            .is_err()
        );
    }
}

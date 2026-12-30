// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Dot product.

use std::iter::Sum;
use std::ops::AddAssign;
use std::sync::Arc;
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
use std::sync::LazyLock;

use arrow_array::{Array, FixedSizeListArray, Float32Array};
use half::{bf16, f16};
use lance_core::deepsize::DeepSizeOf;
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
use lance_core::utils::cpu::Kernel;
use num_traits::{AsPrimitive, Num, real::Real};

use crate::Result;
use crate::distance::{BatchKernel, PairKernel, assert_batch_output_layout, assert_equal_lengths};

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
mod f16_neon;

const DOT_F16_LANES: usize = 32;

/// Default implementation of dot product.
///
// The following code has been tuned for auto-vectorization.
// Please make sure run `cargo bench --bench dot` with and without AVX-512 before any change.
// Tested `target-features`: avx512f,avx512vl,f16c
#[inline(always)]
fn dot_scalar<
    T: AsPrimitive<Output>,
    Output: Real + Sum + AddAssign + 'static,
    const LANES: usize,
>(
    from: &[T],
    to: &[T],
) -> Output {
    let (x_chunks, x_remainder) = to.as_chunks::<LANES>();
    let (y_chunks, y_remainder) = from.as_chunks::<LANES>();
    let sum = if x_remainder.is_empty() {
        Output::zero()
    } else {
        x_remainder
            .iter()
            .zip(y_remainder.iter())
            .map(|(&x, &y)| x.as_() * y.as_())
            .sum::<Output>()
    };
    // Use known size to allow LLVM to kick in auto-vectorization.
    let mut sums = [Output::zero(); LANES];
    for (x, y) in x_chunks.iter().zip(y_chunks) {
        for i in 0..LANES {
            sums[i] += x[i].as_() * y[i].as_();
        }
    }
    sum + sums.iter().copied().sum::<Output>()
}

/// Dot product.
///
/// # Panics
///
/// The implementations in this crate panic if `from` and `to` have different
/// lengths. A downstream [`Dot`] implementation may define different behavior.
#[inline]
pub fn dot<T: Dot>(from: &[T], to: &[T]) -> f32 {
    T::dot(from, to)
}

/// Dot product between two f32 slices, dispatched to the widest SIMD backend
/// available at runtime. See [`crate::distance::l2::l2_f32`] for why this is
/// needed on top of the generic [`dot`].
///
/// # Panics
///
/// Panics if `x` and `y` have different lengths.
#[inline]
pub fn dot_f32(x: &[f32], y: &[f32]) -> f32 {
    f32::dot(x, y)
}

/// Negative [Dot] distance.
///
/// # Panics
///
/// The implementations in this crate panic if `from` and `to` have different
/// lengths. A downstream [`Dot`] implementation may define different behavior.
#[inline]
pub fn dot_distance<T: Dot>(from: &[T], to: &[T]) -> f32 {
    1.0 - T::dot(from, to)
}

/// Accumulate one query dimension into the Dot distances for all targets.
///
/// Keeping this in a separate function tells LLVM that `row` and `distances`
/// do not alias, allowing it to vectorize across targets on every architecture.
#[inline(never)]
fn accumulate_dot_dimension(q: f32, row: &[f32], distances: &mut [f32]) {
    for (distance, &target) in distances.iter_mut().zip(row) {
        *distance -= q * target;
    }
}

/// Pre-transposed target vectors for batched Dot distance computation.
///
/// Stores targets in SoA layout `[dimension][num_targets]`, allowing one query
/// dimension to be multiplied with many contiguous target values. Construction
/// performs the AoS-to-SoA transpose once, so callers should reuse this across
/// queries. This is intended for small target sets whose transposed values fit
/// in cache, such as PQ sub-vector codebooks.
///
/// # Example
///
/// ```
/// use lance_linalg::distance::dot::DotPrepared;
///
/// let targets = [1.0, 0.0, 0.0, 1.0];
/// let prepared = DotPrepared::new(&targets, 2);
/// assert_eq!(prepared.distances(&[1.0, 0.0]), [0.0, 1.0]);
/// ```
#[derive(Debug, Clone, DeepSizeOf)]
pub struct DotPrepared {
    transposed: Vec<f32>,
    dimension: usize,
    num_targets: usize,
}

impl DotPrepared {
    /// Transpose `targets` from AoS `[num_targets][dimension]` to SoA layout.
    pub fn new(targets: &[f32], dimension: usize) -> Self {
        let num_targets = targets.len() / dimension;
        debug_assert_eq!(targets.len(), num_targets * dimension);

        let mut transposed = vec![0.0; targets.len()];
        for target in 0..num_targets {
            for dim in 0..dimension {
                transposed[dim * num_targets + target] = targets[target * dimension + dim];
            }
        }

        Self {
            transposed,
            dimension,
            num_targets,
        }
    }

    /// Compute Dot distances from `query` to every target, writing into `out`.
    pub fn distances_into(&self, query: &[f32], out: &mut [f32]) {
        debug_assert_eq!(query.len(), self.dimension);
        debug_assert_eq!(out.len(), self.num_targets);

        out.fill(1.0);
        for (dim, &q) in query.iter().enumerate() {
            let row = &self.transposed[dim * self.num_targets..][..self.num_targets];
            accumulate_dot_dimension(q, row, out);
        }
    }

    /// Compute Dot distances from `query` to every target.
    pub fn distances(&self, query: &[f32]) -> Vec<f32> {
        let mut result = vec![0.0; self.num_targets];
        self.distances_into(query, &mut result);
        result
    }

    /// Number of targets in this set.
    pub fn num_targets(&self) -> usize {
        self.num_targets
    }

    /// Dimension of each target vector.
    pub fn dimension(&self) -> usize {
        self.dimension
    }

    /// Size of the transposed values in bytes.
    pub fn size_bytes(&self) -> usize {
        self.transposed.len() * std::mem::size_of::<f32>()
    }
}

/// Dot product
pub trait Dot: Num {
    /// Dot product.
    ///
    /// # Panics
    ///
    /// The implementations in this crate panic if `x` and `y` have different
    /// lengths. A downstream implementation may define different behavior.
    fn dot(x: &[Self], y: &[Self]) -> f32;

    /// Writes the dot product of `x` with each `dimension`-sized vector in
    /// `batch` into the matching element of `output`.
    ///
    /// The default calls [`Dot::dot`] per vector. `f32` and `f16` override it
    /// with one batch kernel call, so the SIMD tier is chosen once for the
    /// whole batch instead of once per vector. `f64` overrides it off x86_64
    /// to specialize the loop for the common PQ sub-vector lengths. `bf16`
    /// calls the portable scalar kernel directly when the build has no C half
    /// kernels, so that it inlines; otherwise it keeps selecting per vector.
    ///
    /// # Panics
    ///
    /// The default implementation panics if `dimension == 0`, if
    /// `x.len() != dimension`, if `batch.len()` is not a multiple of
    /// `dimension`, or if `output.len() != batch.len() / dimension`.
    fn dot_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        for (product, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *product = Self::dot(x, y);
        }
    }

    /// Score a batch with the rounding of the pair kernel, including on hosts
    /// where the throughput-oriented batch kernel selects another SIMD tier.
    fn dot_pair_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = Self::dot(x, y);
        }
    }
}

impl Dot for bf16 {
    #[inline]
    fn dot(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        DOT_BF16.get().call(x, y)
    }

    #[inline]
    fn dot_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        DOT_BF16_BATCH.get().call(x, batch, dimension, output);
    }
}

impl Dot for f16 {
    #[inline]
    fn dot(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        DOT_F16.get().call(x, y)
    }

    #[inline]
    fn dot_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        #[cfg(target_arch = "x86_64")]
        DOT_F16_BATCH.get().call(x, batch, dimension, output);
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        if output.len() >= f16_neon::TILE_ROWS
            && let Some(kernel) = *DOT_F16_RUST_BATCH
        {
            kernel.call(x, batch, dimension, output);
            return;
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            let kernel = DOT_F16.get();
            for (product, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *product = kernel.call(x, y);
            }
        }
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
static DOT_F16_RUST_BATCH: LazyLock<Option<Kernel<BatchKernel<f16>>>> = LazyLock::new(|| {
    // The Rust batch fold matches the portable pair kernel. The FP16 C
    // kernel can use a different reduction order and keeps its row-wise path.
    if DOT_F16.selected().features().is_empty() {
        f16_neon::DOT_F16_BATCH_NEON.kernel()
    } else {
        None
    }
});

lance_core::dispatch! {
    pub(super) static DOT_F16: Dispatch<PairKernel<f16>> = &[
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        half_c::DOT_F16_AVX512,
        #[cfg(target_arch = "x86_64")]
        x86::DOT_F16_F16C,
        #[cfg(all(kernel_support = "half", target_arch = "aarch64"))]
        half_c::DOT_F16_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::DOT_F16_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::DOT_F16_LSX,
        DOT_F16_SCALAR,
    ];
}

#[cfg(target_arch = "x86_64")]
lance_core::dispatch! {
    /// Batch dot-product dispatch for f16 on x86_64, mirroring [`DOT_F16`].
    pub(super) static DOT_F16_BATCH: Dispatch<BatchKernel<f16>> = &[
        #[cfg(kernel_support = "avx512_f16")]
        half_c::DOT_F16_BATCH_AVX512,
        x86::DOT_F16_BATCH_F16C,
        DOT_F16_BATCH_SCALAR,
    ];
}

lance_core::dispatch! {
    pub(super) static DOT_BF16: Dispatch<PairKernel<bf16>> = &[
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        half_c::DOT_BF16_AVX512,
        #[cfg(target_arch = "x86_64")]
        super::bf16::x86::DOT_BF16_AVX2,
        #[cfg(target_arch = "aarch64")]
        super::bf16::arm::DOT_BF16_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::DOT_BF16_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::DOT_BF16_LSX,
        DOT_BF16_SCALAR,
    ];
}

lance_core::dispatch! {
    /// Batch dot-product dispatch for `bf16`, mirroring [`DOT_BF16`].
    pub(super) static DOT_BF16_BATCH: Dispatch<BatchKernel<bf16>> = &[
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        half_c::DOT_BF16_BATCH_AVX512,
        #[cfg(target_arch = "x86_64")]
        super::bf16::x86::DOT_BF16_BATCH_AVX2,
        #[cfg(target_arch = "aarch64")]
        super::bf16::arm::DOT_BF16_BATCH_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::DOT_BF16_BATCH_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::DOT_BF16_BATCH_LSX,
        DOT_BF16_BATCH_SCALAR,
    ];
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(DOT_F16_SCALAR: PairKernel<f16>)]
    fn dot_f16_scalar(x: &[f16], y: &[f16]) -> f32 {
        dot_scalar::<f16, f32, DOT_F16_LANES>(x, y)
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features()]
    #[candidate(DOT_F16_BATCH_SCALAR: BatchKernel<f16>)]
    fn dot_batch_f16_scalar(x: &[f16], batch: &[f16], dimension: usize, output: &mut [f32]) {
        for (product, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *product = dot_scalar::<f16, f32, 32>(&x[..dimension], y);
        }
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(DOT_BF16_SCALAR: PairKernel<bf16>)]
    fn dot_bf16_scalar(x: &[bf16], y: &[bf16]) -> f32 {
        dot_scalar::<bf16, f32, 32>(x, y)
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(DOT_BF16_BATCH_SCALAR: BatchKernel<bf16>)]
    fn dot_batch_bf16_scalar(x: &[bf16], batch: &[bf16], dimension: usize, output: &mut [f32]) {
        let x = &x[..dimension];
        for (product, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *product = dot_scalar::<bf16, f32, 32>(x, y);
        }
    }
}

/// The `dot_f16` and `dot_bf16` functions in f16.c and bf16.c. build.rs compiles
/// each file once per SIMD level, suffixing the symbols with the level.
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

    use crate::distance::PairKernel;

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
            pub fn dot_f16_avx512(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "aarch64")]
            pub fn dot_f16_neon(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn dot_f16_lasx(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn dot_f16_lsx(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;

            #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
            pub fn dot_bf16_avx512(ptr1: *const bf16, ptr2: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn dot_bf16_lasx(ptr1: *const bf16, ptr2: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn dot_bf16_lsx(ptr1: *const bf16, ptr2: *const bf16, len: u32) -> f32;
        }
    }

    half_c_kernels! {
        fn (x: &[f16], y: &[f16]) -> f32 => (x.as_ptr(), y.as_ptr(), x.len().min(y.len()) as u32);
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        DOT_F16_AVX512: PairKernel<f16> = dot_f16_avx512("avx512fp16");
        #[cfg(target_arch = "aarch64")]
        DOT_F16_NEON: PairKernel<f16> = dot_f16_neon("neon", "fp16");
        #[cfg(target_arch = "loongarch64")]
        DOT_F16_LASX: PairKernel<f16> = dot_f16_lasx("lasx");
        #[cfg(target_arch = "loongarch64")]
        DOT_F16_LSX: PairKernel<f16> = dot_f16_lsx("lsx");
    }

    #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
    lance_core::target_kernel! {
        #[target_features("avx512fp16")]
        #[candidate(pub(super) DOT_F16_BATCH_AVX512: crate::distance::BatchKernel<f16>)]
        fn dot_batch_f16_avx512(x: &[f16], batch: &[f16], dim: usize, out: &mut [f32]) {
            for (slot, y) in out.iter_mut().zip(batch.chunks_exact(dim)) {
                *slot = dot_f16_avx512(&x[..dim], y);
            }
        }
    }

    half_c_kernels! {
        fn (x: &[bf16], y: &[bf16]) -> f32 => (x.as_ptr(), y.as_ptr(), x.len().min(y.len()) as u32);
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        DOT_BF16_AVX512: PairKernel<bf16> = dot_bf16_avx512("avx512fp16", "avx512bf16");
        #[cfg(target_arch = "loongarch64")]
        DOT_BF16_LASX: PairKernel<bf16> = dot_bf16_lasx("lasx");
        #[cfg(target_arch = "loongarch64")]
        DOT_BF16_LSX: PairKernel<bf16> = dot_bf16_lsx("lsx");
    }

    #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
    lance_core::target_kernel! {
        #[target_features("avx512fp16", "avx512bf16")]
        #[candidate(pub(super) DOT_BF16_BATCH_AVX512: crate::distance::BatchKernel<bf16>)]
        fn dot_batch_bf16_avx512(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
            let x = &x[..dim];
            for (slot, y) in out.iter_mut().zip(batch.chunks_exact(dim)) {
                *slot = dot_bf16_avx512(x, y);
            }
        }
    }

    #[cfg(target_arch = "loongarch64")]
    lance_core::target_kernel! {
        #[target_features("lasx")]
        #[candidate(pub(super) DOT_BF16_BATCH_LASX: crate::distance::BatchKernel<bf16>)]
        fn dot_batch_bf16_lasx(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
            let x = &x[..dim];
            for (slot, y) in out.iter_mut().zip(batch.chunks_exact(dim)) {
                *slot = dot_bf16_lasx(x, y);
            }
        }
    }

    #[cfg(target_arch = "loongarch64")]
    lance_core::target_kernel! {
        #[target_features("lsx")]
        #[candidate(pub(super) DOT_BF16_BATCH_LSX: crate::distance::BatchKernel<bf16>)]
        fn dot_batch_bf16_lsx(x: &[bf16], batch: &[bf16], dim: usize, out: &mut [f32]) {
            let x = &x[..dim];
            for (slot, y) in out.iter_mut().zip(batch.chunks_exact(dim)) {
                *slot = dot_bf16_lsx(x, y);
            }
        }
    }

    // Each candidate must require what build.rs compiled its object for.
    #[cfg(all(target_arch = "x86_64", kernel_support = "avx512_f16"))]
    const _: () = {
        use crate::distance::half_c_objects::{SAPPHIRE_RAPIDS_F16, same_features};
        assert!(same_features(
            DOT_F16_AVX512.features(),
            SAPPHIRE_RAPIDS_F16
        ));
    };
    #[cfg(all(target_arch = "x86_64", kernel_support = "avx512_bf16"))]
    const _: () = {
        use crate::distance::half_c_objects::{SAPPHIRE_RAPIDS_BF16, same_features};
        assert!(same_features(
            DOT_BF16_AVX512.features(),
            SAPPHIRE_RAPIDS_BF16
        ));
        assert!(same_features(
            DOT_BF16_BATCH_AVX512.features(),
            SAPPHIRE_RAPIDS_BF16
        ));
    };
    #[cfg(target_arch = "aarch64")]
    const _: () = {
        use crate::distance::half_c_objects::{ARMV8_2_FP16, same_features};
        assert!(same_features(DOT_F16_NEON.features(), ARMV8_2_FP16));
    };
    #[cfg(target_arch = "loongarch64")]
    const _: () = {
        use crate::distance::half_c_objects::{LASX, LSX, same_features};
        assert!(same_features(DOT_F16_LASX.features(), LASX));
        assert!(same_features(DOT_BF16_LASX.features(), LASX));
        assert!(same_features(DOT_BF16_BATCH_LASX.features(), LASX));
        assert!(same_features(DOT_F16_LSX.features(), LSX));
        assert!(same_features(DOT_BF16_LSX.features(), LSX));
        assert!(same_features(DOT_BF16_BATCH_LSX.features(), LSX));
    };
}

impl Dot for f32 {
    #[inline]
    fn dot(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        DOT_F32.get().call(x, y)
    }

    fn dot_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        if dimension > 16 {
            DOT_F32_BATCH_WIDE.get().call(x, batch, dimension, output);
        } else {
            DOT_F32_BATCH.get().call(x, batch, dimension, output);
        }
    }

    fn dot_pair_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        let kernel = DOT_F32.get();
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = kernel.call(x, y);
        }
    }
}

lance_core::dispatch! {
    static DOT_F32: Dispatch<PairKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::DOT_F32_AVX512,
                x86::DOT_F32_AVX_FMA,
                x86::DOT_F32_AVX,
                DOT_F32_SCALAR,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[DOT_F32_SCALAR]
        }
    };
}

lance_core::dispatch! {
    /// See `L2_F32_BATCH` for why there is no AVX-512 candidate.
    static DOT_F32_BATCH: Dispatch<BatchKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::DOT_F32_BATCH_AVX_FMA,
                x86::DOT_F32_BATCH_AVX,
                DOT_F32_BATCH_SCALAR,
            ]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[neon::DOT_F32_BATCH_NEON, DOT_F32_BATCH_SCALAR]
        }
        #[cfg(not(any(
            target_arch = "x86_64",
            all(target_arch = "aarch64", target_endian = "little")
        )))]
        {
            &[DOT_F32_BATCH_SCALAR]
        }
    };
}

lance_core::dispatch! {
    /// Wide batch dot-product dispatch for `dimension > 16`.
    static DOT_F32_BATCH_WIDE: Dispatch<BatchKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::DOT_F32_BATCH_WIDE_AVX512,
                x86::DOT_F32_BATCH_WIDE_AVX_FMA,
                x86::DOT_F32_BATCH_AVX,
                DOT_F32_BATCH_SCALAR,
            ]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[neon::DOT_F32_BATCH_NEON, DOT_F32_BATCH_SCALAR]
        }
        #[cfg(not(any(
            target_arch = "x86_64",
            all(target_arch = "aarch64", target_endian = "little")
        )))]
        {
            &[DOT_F32_BATCH_SCALAR]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(DOT_F32_SCALAR: PairKernel)]
    /// Portable dot product for f32, relying on LLVM to auto-vectorize it.
    #[inline]
    fn dot_f32_scalar(x: &[f32], y: &[f32]) -> f32 {
        dot_scalar::<f32, f32, 16>(x, y)
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(DOT_F32_BATCH_SCALAR: BatchKernel)]
    #[inline]
    fn dot_batch_f32_scalar(x: &[f32], batch: &[f32], dimension: usize, output: &mut [f32]) {
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = dot_f32_scalar(x, y);
        }
    }
}

impl Dot for f64 {
    #[inline]
    fn dot(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        DOT_F64.get().call(x, y)
    }

    fn dot_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        DOT_F64_BATCH.get().call(x, batch, dimension, output);
    }
}

lance_core::dispatch! {
    static DOT_F64: Dispatch<PairKernel<f64>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::DOT_F64_AVX512,
                x86::DOT_F64_AVX_FMA,
                x86::DOT_F64_AVX,
                DOT_F64_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[DOT_F64_PORTABLE]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(DOT_F64_PORTABLE: PairKernel<f64>)]
    /// The x86_64 fallback below AVX, and the only kernel elsewhere. On
    /// x86_64 `simd::f64` requires AVX, so this body is plain Rust there;
    /// elsewhere `simd::f64` is backed by the baseline NEON or LSX.
    #[inline]
    fn dot_f64_portable(x: &[f64], y: &[f64]) -> f32 {
        #[cfg(target_arch = "x86_64")]
        {
            x.iter().zip(y.iter()).map(|(&a, &b)| a * b).sum::<f64>() as f32
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            use crate::simd::f64::{f64x4, f64x8};
            use crate::simd::{FloatSimd, SIMD};

            // Callers pass equal lengths; `min` keeps the unchecked loads in
            // bounds for any input, as a safe function must.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 8 * 8;

            let mut acc8 = f64x8::zeros();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
                let (a, b) = unsafe {
                    (
                        f64x8::load_unaligned(x.as_ptr().add(i)),
                        f64x8::load_unaligned(y.as_ptr().add(i)),
                    )
                };
                acc8.multiply_add(a, b);
            }

            let aligned_len = dim / 4 * 4;
            let mut acc4 = f64x4::zeros();
            for i in (unrolled_len..aligned_len).step_by(4) {
                // SAFETY: `i + 4 <= dim`, which is in bounds for both slices.
                let (a, b) = unsafe {
                    (
                        f64x4::load_unaligned(x.as_ptr().add(i)),
                        f64x4::load_unaligned(y.as_ptr().add(i)),
                    )
                };
                acc4.multiply_add(a, b);
            }

            let tail: f64 = x[aligned_len..]
                .iter()
                .zip(y[aligned_len..].iter())
                .map(|(&a, &b)| a * b)
                .sum();

            (acc8.reduce_sum() + acc4.reduce_sum() + tail) as f32
        }
    }
}

lance_core::dispatch! {
    /// Each batch candidate loops over its tier's `DOT_F64` kernel, so the
    /// selection runs once per batch and the pair kernel inlines. See
    /// `L2_F64_BATCH` for why this keeps an AVX-512 candidate.
    static DOT_F64_BATCH: Dispatch<BatchKernel<f64>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::DOT_F64_BATCH_AVX512,
                x86::DOT_F64_BATCH_AVX_FMA,
                x86::DOT_F64_BATCH_AVX,
                DOT_F64_BATCH_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[DOT_F64_BATCH_PORTABLE]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(DOT_F64_BATCH_PORTABLE: BatchKernel<f64>)]
    fn dot_batch_f64_portable(x: &[f64], batch: &[f64], dimension: usize, output: &mut [f32]) {
        // Fixed query lengths and the pointer walk below are for the same
        // reasons as in `l2_batch_f64_portable`.
        #[cfg(not(target_arch = "x86_64"))]
        {
            if let Ok(x) = <&[f64; 8]>::try_from(x) {
                return dot_batch_f64_fixed(x, batch, output);
            }
            if let Ok(x) = <&[f64; 16]>::try_from(x) {
                return dot_batch_f64_fixed(x, batch, output);
            }
        }
        let batch = &batch[..output.len() * dimension];
        let mut y = batch.as_ptr();
        for product in output.iter_mut() {
            // SAFETY: `batch` holds `output.len()` vectors of `dimension` elements.
            unsafe {
                *product = dot_f64_portable(x, std::slice::from_raw_parts(y, dimension));
                y = y.add(dimension);
            }
        }
    }
}

#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn dot_batch_f64_fixed<const N: usize>(x: &[f64; N], batch: &[f64], output: &mut [f32]) {
    for (product, y) in output.iter_mut().zip(batch.as_chunks::<N>().0) {
        *product = dot_f64_portable(x, y);
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    use half::f16;

    use crate::distance::{BatchKernel, PairKernel};
    use crate::simd::f64::{f64x4, f64x8};
    use crate::simd::x86::{hsum_add_f64, hsum256_ps, load_f16x8};
    use crate::simd::{FloatSimd, SIMD};

    /// 4-way horizontal sum of four `__m512` accumulators into one `__m128`.
    #[inline]
    #[target_feature(enable = "avx512f")]
    unsafe fn hsum4_512_ps(a0: __m512, a1: __m512, a2: __m512, a3: __m512) -> __m128 {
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
        _mm_add_ps(_mm_add_ps(r0, r1), _mm_add_ps(r2, r3))
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) DOT_F32_BATCH_WIDE_AVX512: BatchKernel)]
        /// 4-row tiled AVX-512 FMA dot-product batch kernel for `dimension > 16`.
        pub(super) fn dot_batch_f32_wide_avx512(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            let num_rows = output.len();
            let mut row = 0;

            if dimension == 128 {
                // SAFETY: `Dot::dot_batch_into` enforces `x.len() == dimension`;
                // with `dimension == 128`, all eight 16-float loads fit in `x`.
                let (q0, q1, q2, q3, q4, q5, q6, q7) = unsafe {
                    let xp = x.as_ptr();
                    (
                        _mm512_loadu_ps(xp),
                        _mm512_loadu_ps(xp.add(16)),
                        _mm512_loadu_ps(xp.add(32)),
                        _mm512_loadu_ps(xp.add(48)),
                        _mm512_loadu_ps(xp.add(64)),
                        _mm512_loadu_ps(xp.add(80)),
                        _mm512_loadu_ps(xp.add(96)),
                        _mm512_loadu_ps(xp.add(112)),
                    )
                };
                let bp = batch.as_ptr();
                while row + 4 <= num_rows {
                    // SAFETY: The caller guarantees `batch.len() == num_rows * dimension`; `row + 4
                    // <= num_rows` bounds all four row loads and the four-lane output store.
                    unsafe {
                        let p0 = bp.add(row * 128);
                        let p1 = p0.add(128);
                        let p2 = p0.add(256);
                        let p3 = p0.add(384);
                        let mut acc0 = _mm512_setzero_ps();
                        let mut acc1 = _mm512_setzero_ps();
                        let mut acc2 = _mm512_setzero_ps();
                        let mut acc3 = _mm512_setzero_ps();
                        for (off, q) in [
                            (0, q0),
                            (16, q1),
                            (32, q2),
                            (48, q3),
                            (64, q4),
                            (80, q5),
                            (96, q6),
                            (112, q7),
                        ] {
                            acc0 = _mm512_fmadd_ps(q, _mm512_loadu_ps(p0.add(off)), acc0);
                            acc1 = _mm512_fmadd_ps(q, _mm512_loadu_ps(p1.add(off)), acc1);
                            acc2 = _mm512_fmadd_ps(q, _mm512_loadu_ps(p2.add(off)), acc2);
                            acc3 = _mm512_fmadd_ps(q, _mm512_loadu_ps(p3.add(off)), acc3);
                        }
                        _mm_storeu_ps(
                            output.as_mut_ptr().add(row),
                            hsum4_512_ps(acc0, acc1, acc2, acc3),
                        );
                    }
                    row += 4;
                }
            } else {
                let unrolled_len = (dimension / 16) * 16;
                let has_tail = unrolled_len < dimension;
                while row + 4 <= num_rows {
                    let mut acc0 = _mm512_setzero_ps();
                    let mut acc1 = _mm512_setzero_ps();
                    let mut acc2 = _mm512_setzero_ps();
                    let mut acc3 = _mm512_setzero_ps();
                    let y0 = &batch[row * dimension..(row + 1) * dimension];
                    let y1 = &batch[(row + 1) * dimension..(row + 2) * dimension];
                    let y2 = &batch[(row + 2) * dimension..(row + 3) * dimension];
                    let y3 = &batch[(row + 3) * dimension..(row + 4) * dimension];
                    for i in (0..unrolled_len).step_by(16) {
                        // SAFETY: The caller guarantees `x.len() == dimension`; each batch row
                        // also has `dimension` elements, and the unrolled loop bound keeps every load in bounds.
                        unsafe {
                            let q = _mm512_loadu_ps(x.as_ptr().add(i));
                            acc0 = _mm512_fmadd_ps(q, _mm512_loadu_ps(y0.as_ptr().add(i)), acc0);
                            acc1 = _mm512_fmadd_ps(q, _mm512_loadu_ps(y1.as_ptr().add(i)), acc1);
                            acc2 = _mm512_fmadd_ps(q, _mm512_loadu_ps(y2.as_ptr().add(i)), acc2);
                            acc3 = _mm512_fmadd_ps(q, _mm512_loadu_ps(y3.as_ptr().add(i)), acc3);
                        }
                    }
                    if !has_tail {
                        // SAFETY: `row + 4 <= num_rows`, so the four-lane unaligned store fits in
                        // `output`; AVX-512 is enabled for this kernel.
                        unsafe {
                            _mm_storeu_ps(
                                output.as_mut_ptr().add(row),
                                hsum4_512_ps(acc0, acc1, acc2, acc3),
                            );
                        }
                    } else {
                        let mut sums = [0.0f32; 4];
                        // SAFETY: `sums` has four elements, exactly matching the four-lane
                        // unaligned store.
                        unsafe {
                            _mm_storeu_ps(
                                sums.as_mut_ptr(),
                                hsum4_512_ps(acc0, acc1, acc2, acc3),
                            );
                        }
                        let (mut t0, mut t1, mut t2, mut t3) = (0.0f32, 0.0f32, 0.0f32, 0.0f32);
                        for i in unrolled_len..dimension {
                            let q = x[i];
                            t0 += q * y0[i];
                            t1 += q * y1[i];
                            t2 += q * y2[i];
                            t3 += q * y3[i];
                        }
                        output[row] = sums[0] + t0;
                        output[row + 1] = sums[1] + t1;
                        output[row + 2] = sums[2] + t2;
                        output[row + 3] = sums[3] + t3;
                    }
                    row += 4;
                }
            }
            if row < num_rows {
                let unrolled_len = (dimension / 16) * 16;
                let zero = _mm512_setzero_ps();
                for (distance, y) in output[row..]
                    .iter_mut()
                    .zip(batch[row * dimension..].chunks_exact(dimension))
                {
                    let mut acc = _mm512_setzero_ps();
                    for i in (0..unrolled_len).step_by(16) {
                        // SAFETY: The caller guarantees `x.len() == dimension`; each batch row
                        // also has `dimension` elements, and the unrolled loop bound keeps every load in bounds.
                        unsafe {
                            acc = _mm512_fmadd_ps(
                                _mm512_loadu_ps(x.as_ptr().add(i)),
                                _mm512_loadu_ps(y.as_ptr().add(i)),
                                acc,
                            );
                        }
                    }
                    // SAFETY: The enclosing `target_kernel!` enables the target features required
                    // by this horizontal reduction.
                    let sum = unsafe { _mm_cvtss_f32(hsum4_512_ps(acc, zero, zero, zero)) };
                    if unrolled_len < dimension {
                        let mut tail = 0.0f32;
                        for i in unrolled_len..dimension {
                            tail += x[i] * y[i];
                        }
                        *distance = sum + tail;
                    } else {
                        *distance = sum;
                    }
                }
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) DOT_F32_BATCH_WIDE_AVX_FMA: BatchKernel)]
        /// 4-row tiled AVX+FMA dot-product batch kernel for `dimension > 16`.
        pub(super) fn dot_batch_f32_wide_avx_fma(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            let unrolled_len = (dimension / 8) * 8;
            let num_rows = output.len();
            let mut row = 0;
            while row + 4 <= num_rows {
                let mut acc0 = _mm256_setzero_ps();
                let mut acc1 = _mm256_setzero_ps();
                let mut acc2 = _mm256_setzero_ps();
                let mut acc3 = _mm256_setzero_ps();
                let y0 = &batch[row * dimension..(row + 1) * dimension];
                let y1 = &batch[(row + 1) * dimension..(row + 2) * dimension];
                let y2 = &batch[(row + 2) * dimension..(row + 3) * dimension];
                let y3 = &batch[(row + 3) * dimension..(row + 4) * dimension];
                for i in (0..unrolled_len).step_by(8) {
                    // SAFETY: The caller guarantees `x.len() == dimension`; each batch row also
                    // has `dimension` elements, and the unrolled loop bound keeps every load in bounds.
                    unsafe {
                        let q = _mm256_loadu_ps(x.as_ptr().add(i));
                        acc0 = _mm256_fmadd_ps(q, _mm256_loadu_ps(y0.as_ptr().add(i)), acc0);
                        acc1 = _mm256_fmadd_ps(q, _mm256_loadu_ps(y1.as_ptr().add(i)), acc1);
                        acc2 = _mm256_fmadd_ps(q, _mm256_loadu_ps(y2.as_ptr().add(i)), acc2);
                        acc3 = _mm256_fmadd_ps(q, _mm256_loadu_ps(y3.as_ptr().add(i)), acc3);
                    }
                }
                // SAFETY: AVX is enabled for this kernel, which is the only requirement of
                // `hsum256_ps`.
                let (s0, s1, s2, s3) = unsafe {
                    (
                        hsum256_ps(acc0),
                        hsum256_ps(acc1),
                        hsum256_ps(acc2),
                        hsum256_ps(acc3),
                    )
                };
                let (mut t0, mut t1, mut t2, mut t3) = (0.0f32, 0.0f32, 0.0f32, 0.0f32);
                for i in unrolled_len..dimension {
                    let q = x[i];
                    t0 += q * y0[i];
                    t1 += q * y1[i];
                    t2 += q * y2[i];
                    t3 += q * y3[i];
                }
                output[row] = s0 + t0;
                output[row + 1] = s1 + t1;
                output[row + 2] = s2 + t2;
                output[row + 3] = s3 + t3;
                row += 4;
            }
            for (distance, y) in output[row..]
                .iter_mut()
                .zip(batch[row * dimension..].chunks_exact(dimension))
            {
                let mut acc = _mm256_setzero_ps();
                for i in (0..unrolled_len).step_by(8) {
                    // SAFETY: The caller guarantees `x.len() == dimension`; each batch row also
                    // has `dimension` elements, and the unrolled loop bound keeps every load in bounds.
                    unsafe {
                        acc = _mm256_fmadd_ps(
                            _mm256_loadu_ps(x.as_ptr().add(i)),
                            _mm256_loadu_ps(y.as_ptr().add(i)),
                            acc,
                        );
                    }
                }
                let mut tail = 0.0f32;
                for i in unrolled_len..dimension {
                    tail += x[i] * y[i];
                }
                // SAFETY: The enclosing `target_kernel!` enables the target features required by
                // this horizontal reduction.
                *distance = unsafe { hsum256_ps(acc) } + tail;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) DOT_F32_BATCH_AVX_FMA: BatchKernel)]
        /// Up to 16 dimensions the scalar kernel's 16-lane chunking degenerates
        /// to its remainder loop, so the explicit AVX kernel wins; above that
        /// the auto-vectorized scalar kernel is as good or better.
        ///
        /// Unlike `l2_batch_f32_avx_fma` there is no dimension-16 fast path:
        /// that one closed a Haswell regression in PQ L2 tables, while dot at
        /// dimension 16 was already faster than before `Dispatch`.
        pub(super) fn dot_batch_f32_avx_fma(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            if dimension == 8
                && let Ok(key) = <&[f32; 8]>::try_from(x)
            {
                // SAFETY: `key` is an eight-element array, so this unaligned load reads exactly
                // eight floats.
                let key = unsafe { _mm256_loadu_ps(key.as_ptr()) };
                for (distance, y) in output.iter_mut().zip(batch.as_chunks::<8>().0) {
                    // SAFETY: `y` is a fixed-size array with exactly as many elements as this
                    // unaligned load reads.
                    let product = _mm256_mul_ps(key, unsafe { _mm256_loadu_ps(y.as_ptr()) });
                    // SAFETY: The enclosing `target_kernel!` enables the target features required
                    // by this horizontal reduction.
                    *distance = unsafe { hsum256_ps(product) };
                }
            } else if dimension <= 16 {
                for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                    *distance = dot_f32_avx_fma(x, y);
                }
            } else {
                for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                    *distance = super::dot_f32_scalar(x, y);
                }
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) DOT_F32_BATCH_AVX: BatchKernel)]
        pub(super) fn dot_batch_f32_avx(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            if dimension == 8
                && let Ok(key) = <&[f32; 8]>::try_from(x)
            {
                // SAFETY: `key` is an eight-element array, so this unaligned load reads exactly
                // eight floats.
                let key = unsafe { _mm256_loadu_ps(key.as_ptr()) };
                for (distance, y) in output.iter_mut().zip(batch.as_chunks::<8>().0) {
                    // SAFETY: `y` is a fixed-size array with exactly as many elements as this
                    // unaligned load reads.
                    let product = _mm256_mul_ps(key, unsafe { _mm256_loadu_ps(y.as_ptr()) });
                    // SAFETY: The enclosing `target_kernel!` enables the target features required
                    // by this horizontal reduction.
                    *distance = unsafe { hsum256_ps(product) };
                }
            } else {
                for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                    *distance = dot_f32_avx(x, y);
                }
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) DOT_F64_AVX512: PairKernel<f64>)]
        /// 8-wide `__m512d` with `vfmadd231pd` per iteration.
        #[inline]
        pub(super) fn dot_f64_avx512(x: &[f64], y: &[f64]) -> f32 {
            // See `dot_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 8 * 8;

            let mut acc = _mm512_setzero_pd();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
                let (a, b) = unsafe {
                    (
                        _mm512_loadu_pd(x.as_ptr().add(i)),
                        _mm512_loadu_pd(y.as_ptr().add(i)),
                    )
                };
                acc = _mm512_fmadd_pd(a, b, acc);
            }

            let tail: f64 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| a * b)
                .sum();

            (_mm512_reduce_add_pd(acc) + tail) as f32
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) DOT_F64_AVX_FMA: PairKernel<f64>)]
        /// Covers both AVX+FMA and AVX2 hosts (body uses no AVX2-specific intrinsics).
        #[inline]
        pub(super) fn dot_f64_avx_fma(x: &[f64], y: &[f64]) -> f32 {
            // See `dot_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 8 * 8;

            let mut acc8 = f64x8::zeros();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds for both slices.
                let (a, b) = unsafe {
                    (
                        f64x8::load_unaligned(x.as_ptr().add(i)),
                        f64x8::load_unaligned(y.as_ptr().add(i)),
                    )
                };
                acc8.multiply_add(a, b);
            }

            let aligned_len = dim / 4 * 4;
            let mut acc4 = f64x4::zeros();
            for i in (unrolled_len..aligned_len).step_by(4) {
                // SAFETY: `i + 4 <= dim`, which is in bounds for both slices.
                let (a, b) = unsafe {
                    (
                        f64x4::load_unaligned(x.as_ptr().add(i)),
                        f64x4::load_unaligned(y.as_ptr().add(i)),
                    )
                };
                acc4.multiply_add(a, b);
            }

            let tail: f64 = x[aligned_len..]
                .iter()
                .zip(y[aligned_len..].iter())
                .map(|(&a, &b)| a * b)
                .sum();

            (acc8.reduce_sum() + acc4.reduce_sum() + tail) as f32
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) DOT_F64_AVX: PairKernel<f64>)]
        /// AVX-only path (no FMA): `_mm256_mul_pd` + `_mm256_add_pd` per iteration for Sandy/Ivy Bridge.
        #[inline]
        pub(super) fn dot_f64_avx(x: &[f64], y: &[f64]) -> f32 {
            // See `dot_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 4 * 4;

            let mut acc = _mm256_setzero_pd();
            for i in (0..unrolled_len).step_by(4) {
                // SAFETY: `i + 4 <= dim`, which is in bounds for both slices.
                let (a, b) = unsafe {
                    (
                        _mm256_loadu_pd(x.as_ptr().add(i)),
                        _mm256_loadu_pd(y.as_ptr().add(i)),
                    )
                };
                acc = _mm256_add_pd(acc, _mm256_mul_pd(a, b));
            }

            // Horizontal sum of __m256d -> f64. Two pairwise adds across lanes.
            let lo = _mm256_castpd256_pd128(acc);
            let hi = _mm256_extractf128_pd(acc, 1);
            let sum128 = _mm_add_pd(lo, hi);
            let sum64 = _mm_add_pd(sum128, _mm_unpackhi_pd(sum128, sum128));
            let acc_sum = _mm_cvtsd_f64(sum64);

            let tail: f64 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| a * b)
                .sum();

            (acc_sum + tail) as f32
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) DOT_F64_BATCH_AVX512: BatchKernel<f64>)]
        pub(super) fn dot_batch_f64_avx512(
            x: &[f64],
            batch: &[f64],
            dimension: usize,
            output: &mut [f32],
        ) {
            // See `l2_batch_f64_avx512` in `l2.rs` for slicing the key.
            let x = &x[..dimension];
            for (product, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *product = dot_f64_avx512(x, y);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) DOT_F64_BATCH_AVX_FMA: BatchKernel<f64>)]
        pub(super) fn dot_batch_f64_avx_fma(
            x: &[f64],
            batch: &[f64],
            dimension: usize,
            output: &mut [f32],
        ) {
            // See `l2_batch_f64_avx512` in `l2.rs` for slicing the key.
            let x = &x[..dimension];
            for (product, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *product = dot_f64_avx_fma(x, y);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) DOT_F64_BATCH_AVX: BatchKernel<f64>)]
        pub(super) fn dot_batch_f64_avx(
            x: &[f64],
            batch: &[f64],
            dimension: usize,
            output: &mut [f32],
        ) {
            // See `l2_batch_f64_avx512` in `l2.rs` for slicing the key.
            let x = &x[..dimension];
            for (product, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *product = dot_f64_avx(x, y);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) DOT_F32_AVX512: PairKernel)]
        /// AVX-512 path for f32: 16-wide `__m512` with `vfmadd231ps` per iteration.
        #[inline]
        pub(super) fn dot_f32_avx512(x: &[f32], y: &[f32]) -> f32 {
            // Callers pass equal lengths; `min` keeps the unchecked loads in
            // bounds for any input, as a safe function must.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 16 * 16;

            let mut acc = _mm512_setzero_ps();
            for i in (0..unrolled_len).step_by(16) {
                // SAFETY: The unrolled loop bound is derived from `min(x.len(), y.len())`, so both
                // unaligned loads remain in bounds.
                let (a, b) = unsafe {
                    (
                        _mm512_loadu_ps(x.as_ptr().add(i)),
                        _mm512_loadu_ps(y.as_ptr().add(i)),
                    )
                };
                acc = _mm512_fmadd_ps(a, b, acc);
            }

            let tail: f32 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| a * b)
                .sum();

            _mm512_reduce_add_ps(acc) + tail
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) DOT_F32_AVX_FMA: PairKernel)]
        /// AVX + FMA path for f32. Covers both AvxFma and AVX2 hosts (body uses no AVX2-specific intrinsics).
        #[inline]
        pub(super) fn dot_f32_avx_fma(x: &[f32], y: &[f32]) -> f32 {
            // See `dot_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 8 * 8;

            let mut acc = _mm256_setzero_ps();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: The unrolled loop bound is derived from `min(x.len(), y.len())`, so both
                // unaligned loads remain in bounds.
                let (a, b) = unsafe {
                    (
                        _mm256_loadu_ps(x.as_ptr().add(i)),
                        _mm256_loadu_ps(y.as_ptr().add(i)),
                    )
                };
                acc = _mm256_fmadd_ps(a, b, acc);
            }

            let tail: f32 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| a * b)
                .sum();

            // SAFETY: The enclosing `target_kernel!` enables the target features required by this
            // horizontal reduction.
            let sum = unsafe { hsum256_ps(acc) };
            sum + tail
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) DOT_F32_AVX: PairKernel)]
        /// AVX-only path for f32 (no FMA): `_mm256_mul_ps` + `_mm256_add_ps` per iteration for Sandy/Ivy Bridge.
        #[inline]
        pub(super) fn dot_f32_avx(x: &[f32], y: &[f32]) -> f32 {
            // See `dot_f32_avx512` for `min`.
            let dim = x.len().min(y.len());
            let unrolled_len = dim / 8 * 8;

            let mut acc = _mm256_setzero_ps();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: The unrolled loop bound is derived from `min(x.len(), y.len())`, so both
                // unaligned loads remain in bounds.
                let (a, b) = unsafe {
                    (
                        _mm256_loadu_ps(x.as_ptr().add(i)),
                        _mm256_loadu_ps(y.as_ptr().add(i)),
                    )
                };
                acc = _mm256_add_ps(acc, _mm256_mul_ps(a, b));
            }

            let tail: f32 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| a * b)
                .sum();

            // SAFETY: The enclosing `target_kernel!` enables the target features required by this
            // horizontal reduction.
            let sum = unsafe { hsum256_ps(acc) };
            sum + tail
        }
    }

    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn dot_batch_f16_fixed<const N: usize>(x: &[f16], batch: &[f16], out: &mut [f32]) {
        // SAFETY: Caller validates `x.len() == N * 8` and `batch.len() == out.len() * N * 8`.
        unsafe {
            let q: [__m256; N] = std::array::from_fn(|k| load_f16x8(x.as_ptr().add(k * 8)));
            let mut yp = batch.as_ptr();
            for slot in out.iter_mut() {
                let mut s = _mm256_mul_ps(q[0], load_f16x8(yp));
                for (k, &qk) in q.iter().enumerate().skip(1) {
                    s = _mm256_fmadd_ps(qk, load_f16x8(yp.add(k * 8)), s);
                }
                *slot = hsum256_ps(s);
                yp = yp.add(N * 8);
            }
        }
    }

    /// Processes `ROWS` rows of length `dim` with 2-way FMA unrolling and
    /// two-level `f64` folding every 256 elements (`<= 16` FMAs/lane, `< 1e-6` rel error).
    #[inline]
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn dot_f16_tile<const ROWS: usize>(
        xp: *const f16,
        bp: *const f16,
        dim: usize,
        out: *mut f32,
    ) {
        let vec_end = dim & !15;
        // SAFETY: AVX, FMA, and F16C are enabled; caller bounds `xp`, `bp`, and `out`.
        unsafe {
            let p: [*const f16; ROWS] = std::array::from_fn(|r| bp.add(r * dim));
            let (mut tot, mut i) = ([0.0f64; ROWS], 0);
            while i < vec_end {
                let block_end = (i + 256).min(vec_end);
                let mut acc = [[_mm256_setzero_ps(); 2]; ROWS];
                while i < block_end {
                    let (q0, q1) = (load_f16x8(xp.add(i)), load_f16x8(xp.add(i + 8)));
                    for r in 0..ROWS {
                        acc[r][0] = _mm256_fmadd_ps(q0, load_f16x8(p[r].add(i)), acc[r][0]);
                        acc[r][1] = _mm256_fmadd_ps(q1, load_f16x8(p[r].add(i + 8)), acc[r][1]);
                    }
                    i += 16;
                }
                hsum_add_f64(&mut tot, &acc.map(|a| _mm256_add_ps(a[0], a[1])));
            }
            if i + 8 <= dim {
                let q = load_f16x8(xp.add(i));
                let rem = p.map(|pr| _mm256_mul_ps(q, load_f16x8(pr.add(i))));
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
    #[target_feature(enable = "avx", enable = "fma", enable = "f16c")]
    unsafe fn dot_f16_batch_impl(x: &[f16], batch: &[f16], dim: usize, out: &mut [f32]) {
        let num_rows = out.len();
        let (x, batch) = (&x[..dim], &batch[..num_rows * dim]);
        // SAFETY: AVX, FMA, and F16C are enabled; lengths validated above.
        unsafe {
            match dim {
                8 => return dot_batch_f16_fixed::<1>(x, batch, out),
                16 => return dot_batch_f16_fixed::<2>(x, batch, out),
                32 => return dot_batch_f16_fixed::<4>(x, batch, out),
                _ => {}
            }
            let (xp, bp, op) = (x.as_ptr(), batch.as_ptr(), out.as_mut_ptr());
            let mut row = 0;
            while row + 4 <= num_rows {
                dot_f16_tile::<4>(xp, bp.add(row * dim), dim, op.add(row));
                row += 4;
            }
            while row < num_rows {
                dot_f16_tile::<1>(xp, bp.add(row * dim), dim, op.add(row));
                row += 1;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma", "f16c")]
        #[candidate(pub(super) DOT_F16_F16C: PairKernel<f16>)]
        #[inline]
        pub(super) fn dot_f16_f16c(x: &[f16], y: &[f16]) -> f32 {
            let (dim, mut out) = (x.len().min(y.len()), 0.0f32);
            // SAFETY: AVX, FMA, and F16C are enabled.
            unsafe {
                dot_f16_batch_impl(&x[..dim], &y[..dim], dim, std::slice::from_mut(&mut out))
            };
            out
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma", "f16c")]
        #[candidate(pub(super) DOT_F16_BATCH_F16C: BatchKernel<f16>)]
        pub(super) fn dot_batch_f16_f16c(x: &[f16], b: &[f16], d: usize, o: &mut [f32]) {
            // SAFETY: AVX, FMA, and F16C are enabled.
            unsafe { dot_f16_batch_impl(x, b, d, o) }
        }
    }
}

impl Dot for u8 {
    #[inline]
    fn dot(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        super::dot_u8::dot_u8_u64(x, y) as f32
    }
}

/// Writes the dot distance, `1 - dot`, from `from` to each `dimension`-sized
/// vector in `to` into the matching element of `output`.
///
/// # Panics
///
/// The implementations in this crate panic if `dimension == 0`, if
/// `from.len() != dimension`, if `to.len()` is not a multiple of `dimension`,
/// or if `output.len() != to.len() / dimension`.
///
/// ```
/// # use lance_linalg::distance::dot_distance_batch_into;
/// let mut distances = [0.0; 2];
/// dot_distance_batch_into(&[1.0_f32, 2.0], &[1.0, 0.0, 0.0, 1.0], 2, &mut distances);
/// assert_eq!(distances, [0.0, -1.0]);
/// ```
#[inline]
pub fn dot_distance_batch_into<T: Dot>(from: &[T], to: &[T], dimension: usize, output: &mut [f32]) {
    T::dot_batch_into(from, to, dimension, output);
    for distance in output.iter_mut() {
        *distance = 1.0 - *distance;
    }
}

/// Compute dot distances, propagating the null buffer of `to`.
///
/// See [`super::DistanceType::batch`] for supported types and input validation.
#[deprecated(note = "Use DistanceType::Dot.batch")]
pub fn dot_distance_arrow_batch(
    from: &dyn Array,
    to: &FixedSizeListArray,
) -> Result<Arc<Float32Array>> {
    super::DistanceType::Dot.batch(from, to).map(Arc::new)
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
mod neon {
    use std::arch::aarch64::*;

    use crate::distance::{BatchKernel, assert_batch_output_layout};

    #[inline]
    fn recompute_non_finite_rows(
        out: &mut [f32],
        x: &[f32],
        batch: &[f32],
        row_idx: usize,
        dimension: usize,
    ) {
        for (j, slot) in out.iter_mut().enumerate() {
            if !slot.is_finite() {
                let start = (row_idx + j) * dimension;
                *slot = super::dot_f32_scalar(x, &batch[start..start + dimension]);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("neon")]
        #[candidate(pub(super) DOT_F32_BATCH_NEON: BatchKernel)]
        /// Non-FMA aarch64 NEON 4-row-tiled batch dot product for `f32`.
        ///
        /// Uses strictly `vmulq_f32` + `vaddq_f32` (never `vfmaq_f32`) to keep
        /// IEEE-754 rounding consistent without FMA contraction. Both the 4-row
        /// main loop and remainder rows reduce with the same two-stage
        /// `vpaddq_f32` tree followed by the scalar tail so row outputs remain
        /// bit-identical across tile boundaries. Non-finite row outputs fall
        /// back to `dot_f32_scalar` so intermediate overflow during pairwise
        /// lane reduction cannot turn a finite dot product into `NaN`.
        pub(super) fn dot_batch_f32_neon(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
            if output.is_empty() {
                return;
            }
            if dimension > 16 && output.len() < 4 {
                super::dot_batch_f32_scalar(x, batch, dimension, output);
                return;
            }

            let x_ptr = x.as_ptr();
            let batch_ptr = batch.as_ptr();

            // SAFETY: `neon` target feature is enabled by `target_kernel!`, and
            // `assert_batch_output_layout` guarantees `x.len() == dimension`,
            // `batch.len() == output.len() * dimension`, and `dimension > 0`.
            unsafe {
                if dimension == 8 {
                    let x0 = vld1q_f32(x_ptr);
                    let x1 = vld1q_f32(x_ptr.add(4));

                    let (out_chunks, out_rem) = output.as_chunks_mut::<4>();
                    let mut row_idx = 0;
                    for out4 in out_chunks {
                        // SAFETY: `row_idx + 4 <= output.len()`, so 32 floats are in bounds.
                        let y_ptr = batch_ptr.add(row_idx * 8);
                        let acc0 = vaddq_f32(
                            vmulq_f32(x0, vld1q_f32(y_ptr)),
                            vmulq_f32(x1, vld1q_f32(y_ptr.add(4))),
                        );
                        let acc1 = vaddq_f32(
                            vmulq_f32(x0, vld1q_f32(y_ptr.add(8))),
                            vmulq_f32(x1, vld1q_f32(y_ptr.add(12))),
                        );
                        let acc2 = vaddq_f32(
                            vmulq_f32(x0, vld1q_f32(y_ptr.add(16))),
                            vmulq_f32(x1, vld1q_f32(y_ptr.add(20))),
                        );
                        let acc3 = vaddq_f32(
                            vmulq_f32(x0, vld1q_f32(y_ptr.add(24))),
                            vmulq_f32(x1, vld1q_f32(y_ptr.add(28))),
                        );
                        let s01 = vpaddq_f32(acc0, acc1);
                        let s23 = vpaddq_f32(acc2, acc3);
                        let sums = vpaddq_f32(s01, s23);
                        vst1q_f32(out4.as_mut_ptr(), sums);
                        if !(out4[0].is_finite()
                            && out4[1].is_finite()
                            && out4[2].is_finite()
                            && out4[3].is_finite())
                        {
                            recompute_non_finite_rows(out4, x, batch, row_idx, 8);
                        }
                        row_idx += 4;
                    }

                    for out in out_rem {
                        // SAFETY: `row_idx < output.len()`, so 8 floats are in bounds.
                        let y_ptr = batch_ptr.add(row_idx * 8);
                        let acc = vaddq_f32(
                            vmulq_f32(x0, vld1q_f32(y_ptr)),
                            vmulq_f32(x1, vld1q_f32(y_ptr.add(4))),
                        );
                        let s = vpaddq_f32(acc, acc);
                        let s = vpaddq_f32(s, s);
                        let sum = vgetq_lane_f32(s, 0);
                        *out = if sum.is_finite() {
                            sum
                        } else {
                            let start = row_idx * 8;
                            super::dot_f32_scalar(x, &batch[start..start + 8])
                        };
                        row_idx += 1;
                    }
                    return;
                }

                let simd_len = dimension & !3;
                let (out_chunks, out_rem) = output.as_chunks_mut::<4>();
                let mut row_idx = 0;

                for out4 in out_chunks {
                    // SAFETY: `row_idx + 4 <= output.len()`, so all 4 rows of length
                    // `dimension` are within `batch`.
                    let y0_ptr = batch_ptr.add(row_idx * dimension);
                    let y1_ptr = y0_ptr.add(dimension);
                    let y2_ptr = y1_ptr.add(dimension);
                    let y3_ptr = y2_ptr.add(dimension);

                    let mut acc0 = vdupq_n_f32(0.0);
                    let mut acc1 = vdupq_n_f32(0.0);
                    let mut acc2 = vdupq_n_f32(0.0);
                    let mut acc3 = vdupq_n_f32(0.0);

                    let mut i = 0;
                    while i < simd_len {
                        let vx = vld1q_f32(x_ptr.add(i));
                        acc0 = vaddq_f32(acc0, vmulq_f32(vx, vld1q_f32(y0_ptr.add(i))));
                        acc1 = vaddq_f32(acc1, vmulq_f32(vx, vld1q_f32(y1_ptr.add(i))));
                        acc2 = vaddq_f32(acc2, vmulq_f32(vx, vld1q_f32(y2_ptr.add(i))));
                        acc3 = vaddq_f32(acc3, vmulq_f32(vx, vld1q_f32(y3_ptr.add(i))));
                        i += 4;
                    }

                    let s01 = vpaddq_f32(acc0, acc1);
                    let s23 = vpaddq_f32(acc2, acc3);
                    let sums = vpaddq_f32(s01, s23);

                    if simd_len < dimension {
                        let mut s_arr = [0.0f32; 4];
                        vst1q_f32(s_arr.as_mut_ptr(), sums);
                        for k in simd_len..dimension {
                            let xk = *x_ptr.add(k);
                            s_arr[0] += xk * *y0_ptr.add(k);
                            s_arr[1] += xk * *y1_ptr.add(k);
                            s_arr[2] += xk * *y2_ptr.add(k);
                            s_arr[3] += xk * *y3_ptr.add(k);
                        }
                        *out4 = s_arr;
                    } else {
                        vst1q_f32(out4.as_mut_ptr(), sums);
                    }
                    if !(out4[0].is_finite()
                        && out4[1].is_finite()
                        && out4[2].is_finite()
                        && out4[3].is_finite())
                    {
                        recompute_non_finite_rows(out4, x, batch, row_idx, dimension);
                    }
                    row_idx += 4;
                }

                for out in out_rem {
                    // SAFETY: `row_idx < output.len()`, so `dimension` floats are in bounds.
                    let y_ptr = batch_ptr.add(row_idx * dimension);
                    let mut acc = vdupq_n_f32(0.0);
                    let mut i = 0;
                    while i < simd_len {
                        let vx = vld1q_f32(x_ptr.add(i));
                        acc = vaddq_f32(acc, vmulq_f32(vx, vld1q_f32(y_ptr.add(i))));
                        i += 4;
                    }
                    let s = vpaddq_f32(acc, acc);
                    let s = vpaddq_f32(s, s);
                    let mut sum = vgetq_lane_f32(s, 0);
                    for k in simd_len..dimension {
                        sum += *x_ptr.add(k) * *y_ptr.add(k);
                    }
                    *out = if sum.is_finite() {
                        sum
                    } else {
                        let start = row_idx * dimension;
                        super::dot_f32_scalar(x, &batch[start..start + dimension])
                    };
                    row_idx += 1;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{
        arbitrary_bf16, arbitrary_f16, arbitrary_f32, arbitrary_f64, arbitrary_vector_pair,
        dimension_shard, run_vector_pair_proptest,
    };
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    use lance_core::utils::cpu::CpuFeatures;
    use lance_core::utils::cpu::Dispatch;
    use num_traits::{Float, FromPrimitive};
    use proptest::prelude::*;

    /// PQ distance tables call this per sub-vector, so Haswell-baseline
    /// builds must reach the kernel without a runtime dispatch.
    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_dot_f32_batch_is_static_on_haswell() {
        use lance_core::utils::cpu::CpuFeatures;
        let haswell =
            CpuFeatures::from_target_features(&["avx2", "fma", "f16c", "bmi1", "bmi2", "popcnt"]);
        assert!(haswell.contains(DOT_F32_BATCH.candidates()[0].features()));
    }

    #[test]
    fn test_dot_rejects_mismatched_lengths() {
        let short = [1.0_f32];
        let long = [1.0_f32, 2.0];

        assert!(std::panic::catch_unwind(|| dot(&short, &long)).is_err());
        assert!(std::panic::catch_unwind(|| dot_f32(&short, &long)).is_err());
        assert!(std::panic::catch_unwind(|| f32::dot(&short, &long)).is_err());
        assert!(std::panic::catch_unwind(|| dot(&[1.0_f64], &[1.0_f64, 2.0])).is_err());
        assert!(std::panic::catch_unwind(|| f64::dot(&[1.0_f64], &[1.0_f64, 2.0])).is_err());
        assert!(std::panic::catch_unwind(|| dot_distance(&short, &long)).is_err());
        assert!(
            std::panic::catch_unwind(|| dot_distance_batch_into(&short, &long, 2, &mut [0.0]))
                .is_err()
        );
        assert!(
            std::panic::catch_unwind(|| dot_distance_batch_into(
                &long,
                &[1.0_f32; 3],
                2,
                &mut [0.0]
            ))
            .is_err()
        );
        // The f64 batch loops off x86 walk `batch` by pointer, sized by
        // `output`, so a wrong `output` length must be rejected for f64 too.
        for output_len in [1, 3] {
            assert!(
                std::panic::catch_unwind(|| dot_distance_batch_into(
                    &[1.0_f64, 2.0],
                    &[1.0_f64; 4],
                    2,
                    &mut vec![0.0; output_len]
                ))
                .is_err(),
                "f64 accepted output length {output_len}"
            );
        }
        assert!(
            std::panic::catch_unwind(|| dot_distance_batch_into::<f32>(&[], &[], 0, &mut []))
                .is_err()
        );
        assert!(
            std::panic::catch_unwind(|| dot_distance_batch_into(&long, &long, 2, &mut [0.0; 2]))
                .is_err()
        );
    }

    #[test]
    fn test_dot_f32_dispatch_matches_scalar() {
        use approx::assert_relative_eq;
        // Covers tail handling for lengths around the 16-lane AVX-512 stride.
        for dim in [1usize, 7, 15, 16, 17, 31, 33, 64, 100, 1024] {
            let x: Vec<f32> = (0..dim).map(|i| (i as f32) * 0.5 - 3.0).collect();
            let y: Vec<f32> = (0..dim).map(|i| (i as f32) * -0.25 + 1.5).collect();
            assert_relative_eq!(dot_f32(&x, &y), dot(&x, &y), max_relative = 1e-5);
        }
    }

    #[test]
    fn test_dot_prepared_matches_per_target_distance() {
        for (dimension, num_targets) in
            [(1_usize, 32_usize), (3, 20), (8, 256), (16, 17), (128, 64)]
        {
            let query = (0..dimension)
                .map(|idx| idx as f32 * 0.125 - 1.5)
                .collect::<Vec<_>>();
            let targets = (0..dimension * num_targets)
                .map(|idx| ((idx * 7) % 101) as f32 * 0.02 - 1.0)
                .collect::<Vec<_>>();
            let expected = targets
                .chunks_exact(dimension)
                .map(|target| dot_distance(&query, target))
                .collect::<Vec<_>>();

            let prepared = DotPrepared::new(&targets, dimension);
            let actual = prepared.distances(&query);

            assert_eq!(prepared.dimension(), dimension);
            assert_eq!(prepared.num_targets(), num_targets);
            assert_eq!(
                prepared.size_bytes(),
                targets.len() * std::mem::size_of::<f32>()
            );
            for (target, (actual, expected)) in actual.iter().zip(expected.iter()).enumerate() {
                assert!(
                    approx::relative_eq!(actual, expected, epsilon = 1e-4, max_relative = 1e-5),
                    "target {target}, dimension {dimension}: prepared={actual}, expected={expected}"
                );
            }
        }
    }

    #[test]
    fn test_dot_prepared_reuses_output() {
        let prepared = DotPrepared::new(&[1.0, 0.0, 0.0, 1.0], 2);
        let mut distances = vec![f32::NAN; 2];

        prepared.distances_into(&[1.0, 0.0], &mut distances);
        assert_eq!(distances, [0.0, 1.0]);
        prepared.distances_into(&[0.0, 1.0], &mut distances);
        assert_eq!(distances, [1.0, 0.0]);
    }

    #[test]
    fn test_dot() {
        let x: Vec<f32> = (0..20).map(|v| v as f32).collect();
        let y: Vec<f32> = (100..120).map(|v| v as f32).collect();

        assert_eq!(f32::dot(&x, &y), dot(&x, &y));

        let x: Vec<f32> = (0..512).map(|v| v as f32).collect();
        let y: Vec<f32> = (100..612).map(|v| v as f32).collect();

        assert_eq!(f32::dot(&x, &y), dot(&x, &y));

        let x: Vec<f16> = (0..20).map(|v| f16::from_i32(v).unwrap()).collect();
        let y: Vec<f16> = (100..120).map(|v| f16::from_i32(v).unwrap()).collect();
        assert_eq!(f16::dot(&x, &y), dot(&x, &y));

        let x: Vec<f64> = (20..40).map(|v| f64::from_i32(v).unwrap()).collect();
        let y: Vec<f64> = (120..140).map(|v| f64::from_i32(v).unwrap()).collect();
        assert_eq!(f64::dot(&x, &y), dot(&x, &y));
    }

    /// Reference implementation of dot product.
    fn dot_scalar_ref(x: &[f64], y: &[f64]) -> f32 {
        x.iter().zip(y.iter()).map(|(&x, &y)| x * y).sum::<f64>() as f32
    }

    /// Error bound for vector dot product
    /// http://ftp.demec.ufpr.br/CFD/bibliografia/Higham_2002_Accuracy%20and%20Stability%20of%20Numerical%20Algorithms.pdf
    /// Chapter 3 (page 61) equation 3.5
    /// A float point calculation error is bounded by:
    /// (kє/(1-kє)) Sum_i(|x_i||y_i|) if kє < 1
    /// We are currently using a SIMD version of naive product and summation.
    /// Therefore, k = 2n-1 (n multiplications, n-1 additions).
    /// For f16 and bf16, kє can be >=1.
    /// When that happens, we will use a simpler estimation method:
    /// Imagine that each `x_i` can vary by `є * |x_i|`, similarly for `y_i`.
    /// (Basically, it's accurate to ±(1 + є) * |x_i|).
    /// Error for `sum(x, y)` is `є_x + є_y`.
    /// Error for multiple is `є_x * x + є_y * y + є_x * є_y`,
    /// which simplifies to `є_x * x + є_y * y`
    /// See: https://www.geol.lsu.edu/jlorenzo/geophysics/uncertainties/Uncertaintiespart2.html
    /// The multiplication of `x_i` and `y_i` can vary by `є|x_i||y_i| + є|y_i||x_i|`.
    /// This simplifies to `2є|x_i||y_i|`.
    /// So the error for the sum of all the multiplications is `2є Sum_i(|x_i||y_i|)`.
    fn max_error<T: Float + AsPrimitive<f64>>(x: &[f64], y: &[f64]) -> f32 {
        let dot = x
            .iter()
            .copied()
            .zip(y.iter().copied())
            .map(|(x, y)| x.abs() * y.abs())
            .sum::<f64>();
        let k = (2 * x.len()).saturating_sub(1) as f64;
        let k_epsilon = k * T::epsilon().as_();

        let error = if k_epsilon < 1.0 {
            k_epsilon * dot
        } else {
            2.0 * T::epsilon().as_() * dot
        };

        // Near the subnormal range the analytical error can underflow to zero,
        // but f32 accumulation can still differ by a few subnormal ULPs.
        let subnormal_rounding_floor = x.len() as f64 * f64::from(f32::from_bits(1));
        error.max(subnormal_rounding_floor) as f32
    }

    fn do_dot_test<T: Dot + AsPrimitive<f64> + Float>(
        x: &[T],
        y: &[T],
    ) -> std::result::Result<(), TestCaseError> {
        let f64_x = x.iter().map(|&v| v.as_()).collect::<Vec<f64>>();
        let f64_y = y.iter().map(|&v| v.as_()).collect::<Vec<f64>>();

        let expected = dot_scalar_ref(&f64_x, &f64_y);
        let result = dot(x, y);

        let max_error = max_error::<T>(&f64_x, &f64_y);

        prop_assert!(approx::relative_eq!(expected, result, epsilon = max_error));
        Ok(())
    }

    #[rstest::rstest]
    fn test_dot_f32(#[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize) {
        run_vector_pair_proptest(arbitrary_f32, dimension_shard(shard), |x, y| {
            do_dot_test(&x, &y)
        });
    }

    #[rstest::rstest]
    fn test_dot_f64(#[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize) {
        run_vector_pair_proptest(arbitrary_f64, dimension_shard(shard), |x, y| {
            do_dot_test(&x, &y)
        });
    }

    /// Every host-supported f32 kernel, single-pair and batch, must agree with
    /// an f64 reference. Prefixes of length 8 and 16 pin the batch kernels'
    /// PQ-width fast paths regardless of the generated dimension.
    #[rstest::rstest]
    fn test_dot_f32_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f32, dimension_shard(shard), |x, y| {
            for dimension in [8, 16, x.len()].into_iter().filter(|&d| d <= x.len()) {
                let (x, y) = (&x[..dimension], &y[..dimension]);
                let x_f64: Vec<f64> = x.iter().map(|&v| v as f64).collect();
                let y_f64: Vec<f64> = y.iter().map(|&v| v as f64).collect();
                let want = dot_scalar_ref(&x_f64, &y_f64);
                let max_error = max_error::<f32>(&x_f64, &y_f64);

                for candidate in DOT_F32.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    let got = kernel.call(x, y);
                    prop_assert!(
                        approx::relative_eq!(got, want, epsilon = max_error),
                        "{} at dim {dimension}: {got} != {want}",
                        candidate.name()
                    );
                }

                // Where an x86 batch kernel reuses its tier's pair kernel or a
                // fast path for it, the two must agree bit for bit: up to 16
                // dimensions for AVX+FMA (above that it uses the scalar
                // kernel), and at every dimension for AVX. The one allowed
                // difference is the sign of a zero result: the pair kernels
                // add products to a +0.0 accumulator, which turns -0.0 into
                // +0.0, while the dimension-8 fast paths sum the products
                // directly.
                #[cfg(target_arch = "x86_64")]
                for (pair, batch, max_dimension) in [
                    (x86::DOT_F32_AVX_FMA, x86::DOT_F32_BATCH_AVX_FMA, 16),
                    (x86::DOT_F32_AVX, x86::DOT_F32_BATCH_AVX, usize::MAX),
                ] {
                    if dimension > max_dimension {
                        continue;
                    }
                    let (Some(pair_kernel), Some(batch_kernel)) = (pair.kernel(), batch.kernel())
                    else {
                        continue;
                    };
                    let mut got = [f32::NAN];
                    batch_kernel.call(x, y, dimension, &mut got);
                    let want = pair_kernel.call(x, y);
                    prop_assert!(
                        got[0].to_bits() == want.to_bits() || (got[0] == 0.0 && want == 0.0),
                        "{} at dim {dimension}: {} != {want}",
                        batch.name(),
                        got[0]
                    );
                }

                // The zero vector pins the second output to exactly 0.
                let batch = [y, &vec![0.0; dimension]].concat();
                for candidate in DOT_F32_BATCH.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    let mut got = [f32::NAN; 2];
                    kernel.call(x, &batch, dimension, &mut got);
                    prop_assert!(
                        approx::relative_eq!(got[0], want, epsilon = max_error) && got[1] == 0.0,
                        "{} at dim {dimension}: {got:?} != [{want}, 0]",
                        candidate.name()
                    );
                }
            }
            Ok(())
        });
    }

    /// Every host-supported f64 kernel must agree with an f64 reference, and
    /// each batch kernel must match its tier's pair kernel bit for bit.
    /// Prefixes of length 0 to 3 are all tail, and 8 and 16 pin the portable
    /// batch kernel's PQ-width fast paths regardless of the generated dimension.
    /// A longer second input checks that each pair kernel reads only the
    /// shorter length.
    #[rstest::rstest]
    fn test_dot_f64_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f64, dimension_shard(shard), |x, y| {
            for dimension in [0, 1, 2, 3, 8, 16, x.len()]
                .into_iter()
                .filter(|&d| d <= x.len())
            {
                let (x, y) = (&x[..dimension], &y[..dimension]);
                let want = dot_scalar_ref(x, y);
                let max_error = max_error::<f64>(x, y);
                let batch = [y, x].concat();
                let longer_y = [y, &[f64::MAX]].concat();
                for (pair, batch_candidate) in
                    DOT_F64.candidates().iter().zip(DOT_F64_BATCH.candidates())
                {
                    let (Some(pair_kernel), Some(batch_kernel)) =
                        (pair.kernel(), batch_candidate.kernel())
                    else {
                        continue;
                    };
                    let got = pair_kernel.call(x, y);
                    prop_assert!(
                        approx::relative_eq!(got, want, epsilon = max_error),
                        "{} at dim {dimension}: {got} != {want}",
                        pair.name()
                    );
                    prop_assert!(
                        pair_kernel.call(x, &longer_y).to_bits() == got.to_bits()
                            && pair_kernel.call(&longer_y, x).to_bits() == got.to_bits(),
                        "{} read past the shorter input at dim {dimension}",
                        pair.name()
                    );

                    // Batch entry points reject dimension 0.
                    if dimension == 0 {
                        continue;
                    }
                    let mut got_batch = [f32::NAN; 2];
                    batch_kernel.call(x, &batch, dimension, &mut got_batch);
                    let want_second = pair_kernel.call(x, x);
                    prop_assert!(
                        got_batch[0].to_bits() == got.to_bits()
                            && got_batch[1].to_bits() == want_second.to_bits(),
                        "{} at dim {dimension}: {got_batch:?} != [{got}, {want_second}]",
                        batch_candidate.name()
                    );
                }
            }
            Ok(())
        });
    }

    #[test]
    fn test_dot_f64_batch_candidates_mirror_pair_candidates() {
        let pairs = DOT_F64.candidates();
        let batches = DOT_F64_BATCH.candidates();
        assert_eq!(pairs.len(), batches.len());
        for (pair, batch) in pairs.iter().zip(batches) {
            assert_eq!(
                pair.features(),
                batch.features(),
                "{} vs {}",
                pair.name(),
                batch.name()
            );
        }
    }

    /// Every host-supported half-precision kernel must agree with an f64
    /// reference.
    fn check_half_dot_kernels<T: AsPrimitive<f64> + Float>(
        dispatch: &Dispatch<PairKernel<T>>,
        x: &[T],
        y: &[T],
    ) -> std::result::Result<(), TestCaseError> {
        let x_f64 = x.iter().map(|&v| v.as_()).collect::<Vec<f64>>();
        let y_f64 = y.iter().map(|&v| v.as_()).collect::<Vec<f64>>();
        let want = dot_scalar_ref(&x_f64, &y_f64);
        let max_error = max_error::<T>(&x_f64, &y_f64);
        for candidate in dispatch.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let got = kernel.call(x, y);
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
                let clamped = kernel.call(x, y);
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
    fn test_dot_half_kernels_short_lengths() {
        run_vector_pair_proptest(arbitrary_f16, 0..4, |x, y| {
            check_half_dot_kernels(&DOT_F16, &x, &y)
        });
        run_vector_pair_proptest(arbitrary_bf16, 0..4, |x, y| {
            check_half_dot_kernels(&DOT_BF16, &x, &y)
        });
    }

    #[rstest::rstest]
    fn test_dot_f16_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f16, dimension_shard(shard), |x, y| {
            check_half_dot_kernels(&DOT_F16, &x, &y)
        });
    }

    #[rstest::rstest]
    fn test_dot_bf16_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_bf16, dimension_shard(shard), |x, y| {
            check_half_dot_kernels(&DOT_BF16, &x, &y)
        });
    }

    proptest::proptest! {
        #[test]
        fn test_dot_f16((x, y) in arbitrary_vector_pair(arbitrary_f16, 4..4048)) {
            do_dot_test(&x, &y)?;
        }

        #[test]
        fn test_dot_bf16((x, y) in arbitrary_vector_pair(arbitrary_bf16, 4..4048)){
            do_dot_test(&x, &y)?;
        }
    }

    /// An empty batch with a valid dimension, e.g. no centroids, writes
    /// nothing and does not panic. 8 and 16 take the fixed-length paths.
    #[rstest::rstest]
    #[case::dim_8(8)]
    #[case::dim_16(16)]
    #[case::dim_13(13)]
    fn test_dot_batch_into_accepts_empty_batch(#[case] dimension: usize) {
        fn accepts<T: Dot + FromPrimitive + Copy>(dimension: usize) {
            let x = vec![T::from_f32(1.0).unwrap(); dimension];
            dot_distance_batch_into::<T>(&x, &[], dimension, &mut []);
        }
        accepts::<f16>(dimension);
        accepts::<f32>(dimension);
        accepts::<f64>(dimension);
    }

    /// `dot_batch_into` must agree with the per-vector `dot`. The f32 batch
    /// kernel may differ in rounding; the f64 and half batches run the pair
    /// kernel's arithmetic, so they must match bit for bit.
    #[rstest::rstest]
    #[case::dim_8(8)]
    #[case::dim_12(12)]
    #[case::dim_13(13)]
    #[case::dim_16(16)]
    #[case::dim_32(32)]
    #[case::dim_1024(1024)]
    fn test_dot_batch_into_matches_per_vector_dot(#[case] dimension: usize) {
        fn check<T: Dot + FromPrimitive + Copy>(dimension: usize, bit_exact: bool) {
            let num_vectors = 130;
            // Values that are not multiples of a power of two, so the sums
            // round and a different summation order changes the result.
            let x: Vec<T> = (0..dimension)
                .map(|i| T::from_f32((i as f32 * 0.37).sin()).unwrap())
                .collect();
            let batch: Vec<T> = (0..dimension * num_vectors)
                .map(|i| T::from_f32((i as f32 * 0.73).cos() * 2.0).unwrap())
                .collect();

            let mut got = vec![f32::NAN; num_vectors];
            T::dot_batch_into(&x, &batch, dimension, &mut got);

            for (g, y) in got.iter().zip(batch.chunks_exact(dimension)) {
                let w = T::dot(&x, y);
                if bit_exact {
                    assert_eq!(
                        g.to_bits(),
                        w.to_bits(),
                        "dim {dimension}: batch {g} != per-vector {w}"
                    );
                } else {
                    assert!(
                        approx::relative_eq!(*g, w, epsilon = 1e-4, max_relative = 1e-5),
                        "dim {dimension}: batch {g} != per-vector {w}"
                    );
                }
            }
        }
        check::<f16>(dimension, true);
        check::<bf16>(dimension, true);
        check::<f32>(dimension, false);
        check::<f64>(dimension, true);
    }

    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    #[test]
    fn test_f16_neon_batch_follows_pair_selection() {
        let host = CpuFeatures::host();
        let c_pair = cfg!(kernel_support = "half") && host.contains(CpuFeatures::FP16);
        assert_eq!(
            DOT_F16_RUST_BATCH.is_some(),
            !c_pair && host.contains(CpuFeatures::NEON)
        );
    }

    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    #[rstest::rstest]
    fn test_f16_neon_batch_preserves_pair_fold(
        #[values(3, 8, 16, 31, 32, 33, 128, 768, 769)] dim: usize,
    ) {
        let neon = f16_neon::DOT_F16_BATCH_NEON
            .kernel()
            .expect("baseline NEON");
        let query: Vec<_> = (0..dim)
            .map(|i| f16::from_f32([8192.0, 1.0, -8192.0, 1.0, -0.0, 0.125, -2.0, 0.5][i % 8]))
            .collect();
        for rows in [0, 1, 3, 4, 5, 9] {
            let batch: Vec<_> = (0..rows * dim)
                .map(|i| {
                    let row = i / dim;
                    let col = i % dim;
                    match row % 5 {
                        0 => f16::from_f32([4096.0, 1.0, 4096.0, 1.0, 0.0, 0.0, 0.0, 0.0][col % 8]),
                        1 => f16::from_f32((i as f32 * 0.73).cos()),
                        2 => f16::NEG_ZERO,
                        3 => f16::from_bits([0x0001, 0x03ff, 0x8001][col % 3]),
                        _ => f16::from_bits([0x7c00, 0xfc00, 0x7e17, 0x7c01][col % 4]),
                    }
                })
                .collect();
            let mut selected = vec![19.0; rows];
            let mut rust_fold = vec![19.0; rows];
            f16::dot_batch_into(&query, &batch, dim, &mut selected);
            neon.call(&query, &batch, dim, &mut rust_fold);
            for (i, row) in batch.chunks_exact(dim).enumerate() {
                for (got, want) in [
                    (selected[i], f16::dot(&query, row)),
                    (rust_fold[i], dot_f16_scalar(&query, row)),
                ] {
                    if want.is_nan() {
                        assert!(got.is_nan(), "dim {dim}, row {i}: {got}");
                    } else {
                        assert_eq!(got.to_bits(), want.to_bits(), "dim {dim}, row {i}");
                    }
                }
            }
        }
    }

    /// `dot_distance_batch_into` writes `1.0 - dot`.
    #[test]
    fn test_dot_distance_batch_into_preserves_distance_semantics() {
        let dimension = 32;
        let x: Vec<f32> = (0..dimension).map(|i| (i as f32) * 0.1).collect();
        let batch: Vec<f32> = (0..dimension * 3).map(|i| (i as f32) * 0.05).collect();

        let mut got = vec![f32::NAN; 3];
        dot_distance_batch_into(&x, &batch, dimension, &mut got);
        for (chunk, &g) in batch.chunks_exact(dimension).zip(got.iter()) {
            assert!(approx::relative_eq!(
                g,
                1.0 - f32::dot(&x, chunk),
                epsilon = 1e-5
            ));
        }
    }

    #[rstest::rstest]
    #[case::dim_18(18)]
    #[case::dim_19(19)]
    #[case::dim_128(128)]
    #[case::dim_131(131)]
    fn test_dot_batch_wide_position_invariant(#[case] dim: usize) {
        let query = vec![1.0f32; dim];
        let mut row_vec = vec![0.0f32; dim];
        row_vec[0] = 1e20;
        if dim > 16 {
            row_vec[16] = -1e20;
            row_vec[17] = 1.0;
        } else {
            row_vec[dim - 1] = 1.0;
        }
        for (i, slot) in row_vec.iter_mut().enumerate().take(dim.min(16)).skip(1) {
            *slot = (i as f32) * 0.13;
        }
        let rows = 5;
        let mut batch = Vec::with_capacity(rows * dim);
        for _ in 0..rows {
            batch.extend_from_slice(&row_vec);
        }
        for candidate in DOT_F32_BATCH_WIDE.candidates() {
            if let Some(kernel) = candidate.kernel() {
                let mut out = vec![f32::NAN; rows];
                kernel.call(&query, &batch, dim, &mut out);
                for r in 1..rows {
                    assert_eq!(
                        out[r].to_bits(),
                        out[0].to_bits(),
                        "kernel {} dim={} row={} ({}) != row=0 ({})",
                        candidate.name(),
                        dim,
                        r,
                        out[r],
                        out[0]
                    );
                }
            }
        }
        // Also check signed-zero invariance on 128-dim (4-row vs remainder).
        let neg_zero_batch = vec![-0.0f32; rows * dim];
        for candidate in DOT_F32_BATCH_WIDE.candidates() {
            if let Some(kernel) = candidate.kernel() {
                let mut out = vec![f32::NAN; rows];
                kernel.call(&query, &neg_zero_batch, dim, &mut out);
                for r in 1..rows {
                    assert_eq!(
                        out[r].to_bits(),
                        out[0].to_bits(),
                        "signed-zero kernel {} dim={} row={} ({:#x}) != row=0 ({:#x})",
                        candidate.name(),
                        dim,
                        r,
                        out[r].to_bits(),
                        out[0].to_bits()
                    );
                }
            }
        }
    }

    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    #[test]
    fn test_dot_f32_batch_neon_adversarial() {
        let neon_kernel = neon::DOT_F32_BATCH_NEON
            .kernel()
            .expect("NEON batch kernel must be available on aarch64 little-endian");
        let scalar_kernel = DOT_F32_BATCH_SCALAR
            .kernel()
            .expect("scalar batch kernel must be available");

        let dims = [1, 3, 4, 7, 8, 12, 15, 16, 17, 24, 31, 32, 64, 128, 131];
        let row_counts = [0, 1, 2, 3, 4, 5, 7, 8, 9];

        for &dim in &dims {
            let x: Vec<f32> = (0..dim).map(|i| ((i as f32) * 0.37) - 3.5).collect();
            let x64: Vec<f64> = x.iter().map(|&v| v as f64).collect();
            for &rows in &row_counts {
                let batch: Vec<f32> = (0..rows * dim)
                    .map(|i| (((i * 7 + 3) % 29) as f32) * 0.25 - 2.0)
                    .collect();

                let mut got = vec![f32::NAN; rows];
                neon_kernel.call(&x, &batch, dim, &mut got);

                for r in 0..rows {
                    let y = &batch[r * dim..(r + 1) * dim];
                    let y64: Vec<f64> = y.iter().map(|&v| v as f64).collect();
                    let ref_sum = dot_scalar_ref(&x64, &y64);
                    let tol = max_error::<f32>(&x64, &y64);
                    assert!(
                        approx::relative_eq!(got[r], ref_sum, epsilon = tol),
                        "dim={dim} rows={rows} row={r}: neon={} ref={ref_sum}",
                        got[r],
                    );
                }

                // Row-parity check: repeating row 0 across all rows must be bit-identical
                // across 4-row main blocks and 1/2/3 remainder rows.
                if rows > 1 {
                    let repeated: Vec<f32> = batch[..dim].repeat(rows);
                    let mut out_rep = vec![f32::NAN; rows];
                    neon_kernel.call(&x, &repeated, dim, &mut out_rep);
                    for r in 1..rows {
                        assert_eq!(
                            out_rep[r].to_bits(),
                            out_rep[0].to_bits(),
                            "row-parity dim={dim} rows={rows} row={r}: {:#x} != {:#x}",
                            out_rep[r].to_bits(),
                            out_rep[0].to_bits()
                        );
                    }
                }
            }
        }

        // FMA-distinguishing same-lane cancellation: 4097 * 4097 rounds to
        // 16785408.0 in f32, so separate mul+add yields 0.0 while fused mul-add
        // in either direction yields +1.0 or -1.0.
        let x_cancel = [4097.0f32, 0.0, 0.0, 0.0, -4097.0, 0.0, 0.0, 0.0];
        let y_cancel = [4097.0f32, 0.0, 0.0, 0.0, 4097.0, 0.0, 0.0, 0.0];
        let batch_cancel = y_cancel.repeat(5);
        let mut out_cancel = vec![f32::NAN; 5];
        neon_kernel.call(&x_cancel, &batch_cancel, 8, &mut out_cancel);
        for r in 0..5 {
            assert_eq!(
                out_cancel[r], 0.0,
                "non-FMA cancel dim=8 row={r}: neon={} != 0.0",
                out_cancel[r]
            );
            assert_eq!(out_cancel[r].to_bits(), out_cancel[0].to_bits());
        }

        // Finite intermediate overflow during pairwise lane reduction must fall
        // back to scalar instead of turning 0.0 into NaN (full 4-row tile + tail).
        let big = 2.0f32.powi(127);
        let x_big = [1.0f32; 8];
        let y_big = [0.0f32, big, -big, 0.0, big, 0.0, 0.0, -big];
        let batch_big = y_big.repeat(5);
        let mut out_big = vec![f32::NAN; 5];
        let mut want_big = vec![f32::NAN; 5];
        neon_kernel.call(&x_big, &batch_big, 8, &mut out_big);
        scalar_kernel.call(&x_big, &batch_big, 8, &mut want_big);
        for r in 0..5 {
            assert_eq!(
                out_big[r], want_big[r],
                "overflow dim=8 row={r}: neon={} != scalar={}",
                out_big[r], want_big[r]
            );
            assert_eq!(out_big[r], 0.0);
        }

        // Special IEEE-754 values: NaN, +Inf, -Inf, -0.0.
        let specials = [
            0.0f32,
            -0.0,
            1.0,
            -1.0,
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::NAN,
            4097.0,
        ];
        for &dim in &[4usize, 8, 12, 17] {
            let x_sp: Vec<f32> = (0..dim).map(|i| specials[i % specials.len()]).collect();
            let row0: Vec<f32> = (0..dim)
                .map(|i| if i % 2 == 0 { 1.0 } else { -0.0 })
                .collect();
            let row1 = vec![-0.0f32; dim];
            let mut row2 = vec![0.0f32; dim];
            row2[0] = f32::INFINITY;
            let mut row3 = vec![0.0f32; dim];
            row3[0] = f32::NEG_INFINITY;
            let mut row4 = vec![0.0f32; dim];
            row4[0] = f32::NAN;

            let mut batch_sp = Vec::with_capacity(5 * dim);
            for row in [&row0, &row1, &row2, &row3, &row4] {
                batch_sp.extend_from_slice(row);
            }
            let x_finite = vec![1.0f32; dim];
            let mut got = vec![0.0f32; 5];
            let mut want = vec![0.0f32; 5];
            neon_kernel.call(&x_finite, &batch_sp, dim, &mut got);
            scalar_kernel.call(&x_finite, &batch_sp, dim, &mut want);
            for r in 0..5 {
                if want[r].is_nan() {
                    assert!(
                        got[r].is_nan(),
                        "dim={dim} row={r}: expected NaN, got {}",
                        got[r]
                    );
                } else {
                    assert_eq!(
                        got[r], want[r],
                        "dim={dim} row={r}: neon={} != scalar={}",
                        got[r], want[r]
                    );
                }
            }

            // Ensure NaN/Inf in `x` propagates identically to scalar without panicking.
            let y_ones = vec![1.0f32; 5 * dim];
            neon_kernel.call(&x_sp, &y_ones, dim, &mut got);
            scalar_kernel.call(&x_sp, &y_ones, dim, &mut want);
            for r in 0..5 {
                if want[r].is_nan() {
                    assert!(
                        got[r].is_nan(),
                        "dim={dim} row={r}: expected NaN, got {}",
                        got[r]
                    );
                } else {
                    assert_eq!(
                        got[r], want[r],
                        "dim={dim} row={r}: neon={} != scalar={}",
                        got[r], want[r]
                    );
                }
            }
        }
    }
}

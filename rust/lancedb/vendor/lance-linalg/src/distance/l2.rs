// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! L2 (Euclidean) distance.
//!

use std::iter::Sum;
use std::ops::AddAssign;
use std::sync::Arc;

use crate::Result;
use argminmax::ArgMinMax;
use arrow_array::{Array, FixedSizeListArray, Float32Array};
use half::{bf16, f16};
use lance_core::deepsize::DeepSizeOf;
use num_traits::{AsPrimitive, Num};

use crate::distance::{
    BatchKernel, PairKernel, U8_U32_ACCUMULATOR_MAX_LEN, assert_batch_output_layout,
    assert_equal_lengths,
};

/// Calculate the L2 distance between two vectors.
///
pub trait L2: Num {
    /// Calculate the L2 distance between two vectors.
    ///
    /// # Panics
    ///
    /// The implementations in this crate panic if `x` and `y` have different
    /// lengths. A downstream implementation may define different behavior.
    fn l2(x: &[Self], y: &[Self]) -> f32;

    /// Writes the L2 distance from `x` to each `dimension`-sized vector in
    /// `batch` into the matching element of `output`.
    ///
    /// The default calls [`L2::l2`] per vector. `f32` overrides it with one
    /// batch kernel call and `f16` selects its backend once per batch, so
    /// neither chooses a kernel per vector. `f64` picks its x86_64 SIMD tier
    /// once per batch, and on other targets specializes the loop for the
    /// common PQ sub-vector lengths.
    ///
    /// # Panics
    ///
    /// The default implementation panics if `dimension == 0`, if
    /// `x.len() != dimension`, if `batch.len()` is not a multiple of
    /// `dimension`, or if `output.len() != batch.len() / dimension`.
    fn l2_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = Self::l2(x, y);
        }
    }

    /// Score a batch with the rounding of the pair kernel, including on hosts
    /// where the throughput-oriented batch kernel selects another SIMD tier.
    fn l2_pair_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = Self::l2(x, y);
        }
    }
}

/// Squared L2 distance between two vectors of any [`L2`] element type.
///
/// # Panics
///
/// The implementations in this crate panic if `from` and `to` have different
/// lengths. A downstream [`L2`] implementation may define different behavior.
#[inline]
pub fn l2<T: L2>(from: &[T], to: &[T]) -> f32 {
    T::l2(from, to)
}

/// L2 distance between two f32 slices, dispatched to the widest SIMD backend
/// available at runtime.
///
/// On x86_64 with AVX-512 this uses 16-wide f32 lanes; otherwise it falls back
/// to [`l2`], whose x86_64 implementation selects the best runtime-supported
/// kernel. This entry point gives hot-path callers such as the in-memory HNSW
/// index an explicit f32 API.
///
/// # Panics
///
/// Panics if `x` and `y` have different lengths.
#[inline]
pub fn l2_f32(x: &[f32], y: &[f32]) -> f32 {
    f32::l2(x, y)
}

/// Calculate L2 distance between two uint8 slices.
///
/// # Panics
///
/// Panics if `key` and `target` have different lengths.
#[inline]
pub fn l2_distance_uint_scalar(key: &[u8], target: &[u8]) -> f32 {
    assert_equal_lengths(key.len(), target.len());
    // Keep the common path on a u32 accumulator so LLVM can auto-vectorize it
    // efficiently. Longer inputs are widened between overflow-safe chunks.
    if key.len() <= U8_U32_ACCUMULATOR_MAX_LEN {
        return key
            .iter()
            .zip(target.iter())
            .map(|(&x, &y)| (x.abs_diff(y) as u32).pow(2))
            .sum::<u32>() as f32;
    }

    key.chunks(U8_U32_ACCUMULATOR_MAX_LEN)
        .zip(target.chunks(U8_U32_ACCUMULATOR_MAX_LEN))
        .map(|(key, target)| {
            key.iter()
                .zip(target.iter())
                .map(|(&x, &y)| (x.abs_diff(y) as u32).pow(2))
                .sum::<u32>() as u64
        })
        .sum::<u64>() as f32
}

/// Calculate the L2 distance between two vectors, using scalar operations.
///
/// It relies on LLVM for auto-vectorization and unrolling.
///
/// This is pub for test/benchmark only. use [l2] instead.
///
/// # Panics
///
/// Panics if `from` and `to` have different lengths, and separately if `LANES`
/// is zero, which `as_chunks` rejects.
#[inline(always)]
pub fn l2_scalar<
    T: AsPrimitive<Output>,
    Output: Num + Copy + Sum + AddAssign + 'static,
    const LANES: usize,
>(
    from: &[T],
    to: &[T],
) -> Output {
    l2_scalar_mixed::<T, T, Output, LANES>(from, to)
}

/// [`l2_scalar`] with differently typed inputs, so a caller can convert a
/// query once and reuse it across a batch. Converting to `Output` up front
/// gives the same values as converting inside the loop, so results match
/// [`l2_scalar`] on the unconverted inputs bit for bit.
#[inline(always)]
fn l2_scalar_mixed<
    X: AsPrimitive<Output>,
    Y: AsPrimitive<Output>,
    Output: Num + Copy + Sum + AddAssign + 'static,
    const LANES: usize,
>(
    from: &[X],
    to: &[Y],
) -> Output {
    assert_equal_lengths(from.len(), to.len());
    let (x_chunks, x_remainder) = from.as_chunks::<LANES>();
    let (y_chunks, y_remainder) = to.as_chunks::<LANES>();

    let s = if !x_remainder.is_empty() {
        x_remainder
            .iter()
            .zip(y_remainder)
            .map(|(&x, &y)| {
                let diff = x.as_() - y.as_();
                diff * diff
            })
            .sum::<Output>()
    } else {
        Output::zero()
    };

    let mut sums = [Output::zero(); LANES];
    for (x, y) in x_chunks.iter().zip(y_chunks) {
        for i in 0..LANES {
            let diff = x[i].as_() - y[i].as_();
            sums[i] += diff * diff;
        }
    }

    s + sums.iter().copied().sum()
}

impl L2 for u8 {
    #[inline]
    fn l2(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        super::l2_u8::l2_u8_u64(x, y) as f32
    }

    fn l2_pair_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        super::l2_u8::l2_u8_batch_into(x, batch, dimension, output);
    }
}

impl L2 for bf16 {
    #[inline]
    fn l2(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        L2_BF16.get().call(x, y)
    }
}

impl L2 for f16 {
    #[inline]
    fn l2(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        L2_F16.get().call(x, y)
    }

    fn l2_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        L2_F16_BATCH.get().call(x, batch, dimension, output);
    }
}

lance_core::dispatch! {
    static L2_F16: Dispatch<PairKernel<f16>> = &[
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        half_c::L2_F16_AVX512,
        #[cfg(all(kernel_support = "half", target_arch = "x86_64"))]
        half_c::L2_F16_AVX2,
        #[cfg(all(kernel_support = "half", target_arch = "aarch64"))]
        half_c::L2_F16_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::L2_F16_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::L2_F16_LSX,
        L2_F16_SCALAR,
    ];
}

lance_core::dispatch! {
    /// Each batch candidate loops over its tier's `L2_F16` kernel. Selecting
    /// once per batch matters: at dimension 8 a selection costs about as much
    /// as a distance.
    static L2_F16_BATCH: Dispatch<BatchKernel<f16>> = &[
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        half_c::L2_F16_BATCH_AVX512,
        #[cfg(all(kernel_support = "half", target_arch = "x86_64"))]
        half_c::L2_F16_BATCH_AVX2,
        #[cfg(all(kernel_support = "half", target_arch = "aarch64"))]
        half_c::L2_F16_BATCH_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::L2_F16_BATCH_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::L2_F16_BATCH_LSX,
        L2_F16_BATCH_SCALAR,
    ];
}

lance_core::dispatch! {
    static L2_BF16: Dispatch<PairKernel<bf16>> = &[
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        half_c::L2_BF16_AVX512,
        #[cfg(all(kernel_support = "half", target_arch = "x86_64"))]
        half_c::L2_BF16_AVX2,
        #[cfg(all(kernel_support = "half", target_arch = "aarch64"))]
        half_c::L2_BF16_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::L2_BF16_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::L2_BF16_LSX,
        L2_BF16_SCALAR,
    ];
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(L2_F16_SCALAR: PairKernel<f16>)]
    fn l2_f16_scalar(x: &[f16], y: &[f16]) -> f32 {
        l2_scalar::<f16, f32, 16>(x, y)
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(L2_F16_BATCH_SCALAR: BatchKernel<f16>)]
    /// Converts the query to f32 once instead of once per vector, with the
    /// same results as `l2_f16_scalar`.
    fn l2_batch_f16_scalar(x: &[f16], batch: &[f16], dimension: usize, output: &mut [f32]) {
        let x: Vec<f32> = x.iter().map(|v| v.to_f32()).collect();
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = l2_scalar_mixed::<f32, f16, f32, 16>(&x, y);
        }
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(L2_BF16_SCALAR: PairKernel<bf16>)]
    fn l2_bf16_scalar(x: &[bf16], y: &[bf16]) -> f32 {
        l2_scalar::<bf16, f32, 16>(x, y)
    }
}

/// The `l2_f16` and `l2_bf16` functions in f16.c and bf16.c. build.rs compiles
/// each file once per SIMD level, suffixing the symbols with the level.
#[cfg(kernel_support = "half")]
mod half_c {
    use half::{bf16, f16};

    use crate::distance::{BatchKernel, PairKernel};

    pub(super) mod ffi {
        use half::{bf16, f16};

        unsafe extern "C" {
            #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
            pub fn l2_f16_avx512(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "x86_64")]
            pub fn l2_f16_avx2(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "aarch64")]
            pub fn l2_f16_neon(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "aarch64")]
            pub fn l2_batch4_f16_neon(
                x: *const f16,
                y0: *const f16,
                y1: *const f16,
                y2: *const f16,
                y3: *const f16,
                len: u32,
                out: *mut f32,
            );
            #[cfg(all(test, target_arch = "aarch64"))]
            pub fn l2_f16_stock_oracle_neon(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn l2_f16_lasx(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn l2_f16_lsx(ptr1: *const f16, ptr2: *const f16, len: u32) -> f32;

            #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
            pub fn l2_bf16_avx512(ptr1: *const bf16, ptr2: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "x86_64")]
            pub fn l2_bf16_avx2(ptr1: *const bf16, ptr2: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "aarch64")]
            pub fn l2_bf16_neon(ptr1: *const bf16, ptr2: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn l2_bf16_lasx(ptr1: *const bf16, ptr2: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn l2_bf16_lsx(ptr1: *const bf16, ptr2: *const bf16, len: u32) -> f32;
        }
    }

    half_c_kernels! {
        fn (x: &[f16], y: &[f16]) -> f32 => (x.as_ptr(), y.as_ptr(), x.len().min(y.len()) as u32);
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        L2_F16_AVX512: PairKernel<f16> = l2_f16_avx512("avx512fp16");
        #[cfg(target_arch = "x86_64")]
        L2_F16_AVX2: PairKernel<f16> = l2_f16_avx2("avx2", "fma", "f16c", "bmi1", "bmi2");
        #[cfg(target_arch = "aarch64")]
        L2_F16_NEON: PairKernel<f16> = l2_f16_neon("neon", "fp16");
        #[cfg(target_arch = "loongarch64")]
        L2_F16_LASX: PairKernel<f16> = l2_f16_lasx("lasx");
        #[cfg(target_arch = "loongarch64")]
        L2_F16_LSX: PairKernel<f16> = l2_f16_lsx("lsx");
    }

    /// Declares a batch candidate that loops over a pair kernel with the same
    /// features.
    macro_rules! batch_kernels {
        ($(
            $(#[$attr:meta])*
            $candidate:ident = $name:ident($pair:ident; $($feature:literal),*);
        )*) => {
            $(
                $(#[$attr])*
                lance_core::target_kernel! {
                    #[target_features($($feature),*)]
                    #[candidate(pub(super) $candidate: BatchKernel<f16>)]
                    /// Out of line even where the dispatch resolves at compile
                    /// time, so the loop gets registers of its own: inlined into
                    /// `l2_batch_into` on aarch64, LLVM spilled the batch pointer
                    /// to the stack, a store-to-load round trip on every
                    /// dimension-8 distance. Other tiers share it for uniformity.
                    #[inline(never)]
                    fn $name(x: &[f16], batch: &[f16], dimension: usize, output: &mut [f32]) {
                        // A pointer walk rather than `zip` with `chunks_exact`:
                        // the zip kept a row index, its successor and the row
                        // count live across the C call, more values than x86
                        // has callee-saved registers, so two of them were
                        // reloaded from the stack on every row.
                        let batch = &batch[..output.len() * dimension];
                        let mut y = batch.as_ptr();
                        for distance in output.iter_mut() {
                            // SAFETY: `batch` holds `output.len()` vectors of
                            // `dimension` elements.
                            unsafe {
                                *distance = $pair(x, std::slice::from_raw_parts(y, dimension));
                                y = y.add(dimension);
                            }
                        }
                    }
                }
            )*
        };
    }

    batch_kernels! {
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        L2_F16_BATCH_AVX512 = l2_batch_f16_avx512(l2_f16_avx512; "avx512fp16");
        #[cfg(target_arch = "x86_64")]
        L2_F16_BATCH_AVX2 = l2_batch_f16_avx2(l2_f16_avx2; "avx2", "fma", "f16c", "bmi1", "bmi2");
        #[cfg(target_arch = "loongarch64")]
        L2_F16_BATCH_LASX = l2_batch_f16_lasx(l2_f16_lasx; "lasx");
        #[cfg(target_arch = "loongarch64")]
        L2_F16_BATCH_LSX = l2_batch_f16_lsx(l2_f16_lsx; "lsx");
    }

    #[cfg(target_arch = "aarch64")]
    lance_core::target_kernel! {
        #[target_features("neon", "fp16")]
        #[candidate(pub(super) L2_F16_BATCH_NEON: BatchKernel<f16>)]
        #[inline(never)]
        fn l2_batch_f16_neon(x: &[f16], batch: &[f16], dimension: usize, output: &mut [f32]) {
            let num_rows = output.len();
            let batch = &batch[..num_rows * dimension];
            let dim_u32 = dimension as u32;
            let x_ptr = x.as_ptr();
            let mut row = 0usize;
            while row + 4 <= num_rows {
                // SAFETY: `batch` holds `num_rows * dimension` elements and
                // `output` has at least `row + 4` elements.
                unsafe {
                    let y0 = batch.as_ptr().add(row * dimension);
                    let y1 = y0.add(dimension);
                    let y2 = y1.add(dimension);
                    let y3 = y2.add(dimension);
                    ffi::l2_batch4_f16_neon(
                        x_ptr,
                        y0,
                        y1,
                        y2,
                        y3,
                        dim_u32,
                        output.as_mut_ptr().add(row),
                    );
                }
                row += 4;
            }
            while row < num_rows {
                // SAFETY: `row < num_rows` keeps `y` and `output[row]` in bounds.
                unsafe {
                    let y = batch.as_ptr().add(row * dimension);
                    output[row] = ffi::l2_f16_neon(x_ptr, y, dim_u32);
                }
                row += 1;
            }
        }
    }

    half_c_kernels! {
        fn (x: &[bf16], y: &[bf16]) -> f32 => (x.as_ptr(), y.as_ptr(), x.len().min(y.len()) as u32);
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        L2_BF16_AVX512: PairKernel<bf16> = l2_bf16_avx512("avx512fp16", "avx512bf16");
        #[cfg(target_arch = "x86_64")]
        L2_BF16_AVX2: PairKernel<bf16> = l2_bf16_avx2("avx2", "fma", "f16c", "bmi1", "bmi2");
        #[cfg(target_arch = "aarch64")]
        L2_BF16_NEON: PairKernel<bf16> = l2_bf16_neon("neon", "fp16");
        #[cfg(target_arch = "loongarch64")]
        L2_BF16_LASX: PairKernel<bf16> = l2_bf16_lasx("lasx");
        #[cfg(target_arch = "loongarch64")]
        L2_BF16_LSX: PairKernel<bf16> = l2_bf16_lsx("lsx");
    }

    // Each candidate must require what build.rs compiled its object for.
    #[cfg(target_arch = "x86_64")]
    const _: () = {
        use crate::distance::half_c_objects::{HASWELL, same_features};
        assert!(same_features(L2_F16_AVX2.features(), HASWELL));
        assert!(same_features(L2_F16_BATCH_AVX2.features(), HASWELL));
        assert!(same_features(L2_BF16_AVX2.features(), HASWELL));
    };
    #[cfg(all(target_arch = "x86_64", kernel_support = "avx512_f16"))]
    const _: () = {
        use crate::distance::half_c_objects::{SAPPHIRE_RAPIDS_F16, same_features};
        assert!(same_features(L2_F16_AVX512.features(), SAPPHIRE_RAPIDS_F16));
        assert!(same_features(
            L2_F16_BATCH_AVX512.features(),
            SAPPHIRE_RAPIDS_F16
        ));
    };
    #[cfg(all(target_arch = "x86_64", kernel_support = "avx512_bf16"))]
    const _: () = {
        use crate::distance::half_c_objects::{SAPPHIRE_RAPIDS_BF16, same_features};
        assert!(same_features(
            L2_BF16_AVX512.features(),
            SAPPHIRE_RAPIDS_BF16
        ));
    };
    #[cfg(target_arch = "aarch64")]
    const _: () = {
        use crate::distance::half_c_objects::{ARMV8_2_FP16, same_features};
        assert!(same_features(L2_F16_NEON.features(), ARMV8_2_FP16));
        assert!(same_features(L2_F16_BATCH_NEON.features(), ARMV8_2_FP16));
        assert!(same_features(L2_BF16_NEON.features(), ARMV8_2_FP16));
    };
    #[cfg(target_arch = "loongarch64")]
    const _: () = {
        use crate::distance::half_c_objects::{LASX, LSX, same_features};
        assert!(same_features(L2_F16_LASX.features(), LASX));
        assert!(same_features(L2_F16_BATCH_LASX.features(), LASX));
        assert!(same_features(L2_BF16_LASX.features(), LASX));
        assert!(same_features(L2_F16_LSX.features(), LSX));
        assert!(same_features(L2_F16_BATCH_LSX.features(), LSX));
        assert!(same_features(L2_BF16_LSX.features(), LSX));
    };
}

impl L2 for f32 {
    #[inline]
    fn l2(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        L2_F32.get().call(x, y)
    }

    fn l2_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        if dimension > 16 {
            L2_F32_BATCH_WIDE.get().call(x, batch, dimension, output);
        } else {
            L2_F32_BATCH.get().call(x, batch, dimension, output);
        }
    }

    fn l2_pair_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        let kernel = L2_F32.get();
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = kernel.call(x, y);
        }
    }
}

lance_core::dispatch! {
    static L2_F32: Dispatch<PairKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::L2_F32_AVX512,
                x86::L2_F32_AVX_FMA,
                x86::L2_F32_AVX,
                L2_F32_SCALAR,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[L2_F32_SCALAR]
        }
    };
}

lance_core::dispatch! {
    /// There is no AVX-512 candidate: the AVX+FMA kernel is the best one so
    /// that Haswell-baseline builds select it at compile time, with no
    /// per-batch dispatch at the 8-wide PQ dimension. Its dimension-dependent
    /// choice mirrors what those builds have always computed.
    static L2_F32_BATCH: Dispatch<BatchKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::L2_F32_BATCH_AVX_FMA,
                x86::L2_F32_BATCH_AVX,
                L2_F32_BATCH_SCALAR,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[L2_F32_BATCH_SCALAR]
        }
    };
}

lance_core::dispatch! {
    /// Wide batch L2 dispatch for `dimension > 16` (IVF centroid search, flat KNN).
    /// Keeps `L2_F32_BATCH` Haswell-baseline for `dimension <= 16` PQ sub-vectors.
    static L2_F32_BATCH_WIDE: Dispatch<BatchKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::L2_F32_BATCH_WIDE_AVX512,
                x86::L2_F32_BATCH_WIDE_AVX_FMA,
                x86::L2_F32_BATCH_AVX,
                L2_F32_BATCH_SCALAR,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[L2_F32_BATCH_SCALAR]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(L2_F32_SCALAR: PairKernel)]
    /// Portable L2 distance for f32, relying on LLVM to auto-vectorize it.
    #[inline]
    fn l2_f32_scalar(x: &[f32], y: &[f32]) -> f32 {
        // Below one 16-lane chunk (e.g. dimension-8 PQ sub-vectors) the
        // 16-lane kernel is all scalar remainder: a serial add chain whose
        // speed swings with code layout. 8 lanes vectorizes it.
        if x.len() < 16 {
            return l2_scalar::<f32, f32, 8>(x, y);
        }
        // 16 = 512 (avx512) / 8 bits / 4 (sizeof(f32))
        // See https://github.com/lance-format/lance/pull/2450.
        l2_scalar::<f32, f32, 16>(x, y)
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(L2_F32_BATCH_SCALAR: BatchKernel)]
    #[inline]
    fn l2_batch_f32_scalar(x: &[f32], batch: &[f32], dimension: usize, output: &mut [f32]) {
        for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
            *distance = l2_f32_scalar(x, y);
        }
    }
}

impl L2 for f64 {
    #[inline]
    fn l2(x: &[Self], y: &[Self]) -> f32 {
        assert_equal_lengths(x.len(), y.len());
        L2_F64.get().call(x, y)
    }

    fn l2_batch_into(x: &[Self], batch: &[Self], dimension: usize, output: &mut [f32]) {
        assert_batch_output_layout(x.len(), batch.len(), dimension, output.len());
        L2_F64_BATCH.get().call(x, batch, dimension, output);
    }
}

lance_core::dispatch! {
    static L2_F64: Dispatch<PairKernel<f64>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::L2_F64_AVX512,
                x86::L2_F64_AVX_FMA,
                x86::L2_F64_AVX,
                L2_F64_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[L2_F64_PORTABLE]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(L2_F64_PORTABLE: PairKernel<f64>)]
    /// The x86_64 fallback below AVX, and the only kernel elsewhere. On
    /// x86_64 `simd::f64` requires AVX, so this body is plain Rust there;
    /// elsewhere `simd::f64` is backed by the baseline NEON or LSX.
    #[inline]
    fn l2_f64_portable(x: &[f64], y: &[f64]) -> f32 {
        #[cfg(target_arch = "x86_64")]
        {
            x.iter()
                .zip(y.iter())
                .map(|(&a, &b)| {
                    let diff = a - b;
                    diff * diff
                })
                .sum::<f64>() as f32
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
                let diff = a - b;
                acc8.multiply_add(diff, diff);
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
                let diff = a - b;
                acc4.multiply_add(diff, diff);
            }

            let tail: f64 = x[aligned_len..]
                .iter()
                .zip(y[aligned_len..].iter())
                .map(|(&a, &b)| {
                    let diff = a - b;
                    diff * diff
                })
                .sum();

            (acc8.reduce_sum() + acc4.reduce_sum() + tail) as f32
        }
    }
}

lance_core::dispatch! {
    /// Each batch candidate loops over its tier's `L2_F64` kernel, so the
    /// selection runs once per batch and the pair kernel inlines. Unlike
    /// `L2_F32_BATCH`, this keeps an AVX-512 candidate: f64 batches have
    /// always used the AVX-512 kernel on AVX-512 hosts, and matching `L2_F64`
    /// tier for tier keeps batch results bit-identical to `l2`, at one
    /// indirect call per batch on Haswell builds.
    static L2_F64_BATCH: Dispatch<BatchKernel<f64>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::L2_F64_BATCH_AVX512,
                x86::L2_F64_BATCH_AVX_FMA,
                x86::L2_F64_BATCH_AVX,
                L2_F64_BATCH_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[L2_F64_BATCH_PORTABLE]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(L2_F64_BATCH_PORTABLE: BatchKernel<f64>)]
    fn l2_batch_f64_portable(x: &[f64], batch: &[f64], dimension: usize, output: &mut [f32]) {
        // A compile-time query length lets LLVM keep the query in registers
        // and drop the kernel's 4-lane and scalar tail stages, which it
        // otherwise doesn't reliably unswitch out of the loop. 8 and 16 are
        // the PQ sub-vector lengths of 128-dimension vectors.
        #[cfg(not(target_arch = "x86_64"))]
        {
            if let Ok(x) = <&[f64; 8]>::try_from(x) {
                return l2_batch_f64_fixed(x, batch, output);
            }
            if let Ok(x) = <&[f64; 16]>::try_from(x) {
                return l2_batch_f64_fixed(x, batch, output);
            }
        }
        // A pointer walk rather than `zip` with `chunks_exact`: on aarch64
        // the zip indexed each vector with a multiply, which measurably
        // slowed short vectors.
        let batch = &batch[..output.len() * dimension];
        let mut y = batch.as_ptr();
        for distance in output.iter_mut() {
            // SAFETY: `batch` holds `output.len()` vectors of `dimension` elements.
            unsafe {
                *distance = l2_f64_portable(x, std::slice::from_raw_parts(y, dimension));
                y = y.add(dimension);
            }
        }
    }
}

#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn l2_batch_f64_fixed<const N: usize>(x: &[f64; N], batch: &[f64], output: &mut [f32]) {
    for (distance, y) in output.iter_mut().zip(batch.as_chunks::<N>().0) {
        *distance = l2_f64_portable(x, y);
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    use crate::distance::{BatchKernel, PairKernel};
    use crate::simd::f64::{f64x4, f64x8};
    use crate::simd::x86::hsum256_ps;
    use crate::simd::{FloatSimd, SIMD};

    /// 4-way horizontal sum of four `__m512` accumulators into one `__m128`,
    /// replacing four serial `_mm512_reduce_add_ps` latency chains with one
    /// parallel 4x4 transpose-and-add.
    #[inline]
    #[target_feature(enable = "avx512f")]
    unsafe fn hsum4_512_ps(a0: __m512, a1: __m512, a2: __m512, a3: __m512) -> __m128 {
        // Use `vextracti64x4` (AVX-512F) rather than `vextractf32x8` (AVX-512DQ)
        // so LLVM inlines the extract under `#[target_feature(enable = "avx512f")]`.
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
        #[candidate(pub(super) L2_F32_BATCH_WIDE_AVX512: BatchKernel)]
        /// 4-row tiled AVX-512 FMA L2 distance batch kernel for `dimension > 16`.
        /// Shares each 16-float query load across 4 batch rows to saturate both
        /// AVX-512 FMA ports and cut query L1 load traffic 4x.
        pub(super) fn l2_batch_f32_wide_avx512(
            x: &[f32],
            batch: &[f32],
            dimension: usize,
            output: &mut [f32],
        ) {
            let num_rows = output.len();
            let mut row = 0;

            if dimension == 128 {
                // SAFETY: `L2::l2_batch_into` enforces `x.len() == dimension`;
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
                        if row + 8 <= num_rows {
                            let pf = p0.add(512) as *const i8;
                            _mm_prefetch::<_MM_HINT_T0>(pf);
                            _mm_prefetch::<_MM_HINT_T0>(pf.add(256));
                            _mm_prefetch::<_MM_HINT_T0>(pf.add(512));
                            _mm_prefetch::<_MM_HINT_T0>(pf.add(768));
                        }
                        let d0 = _mm512_sub_ps(q0, _mm512_loadu_ps(p0));
                        let d1 = _mm512_sub_ps(q0, _mm512_loadu_ps(p1));
                        let d2 = _mm512_sub_ps(q0, _mm512_loadu_ps(p2));
                        let d3 = _mm512_sub_ps(q0, _mm512_loadu_ps(p3));
                        let mut acc0 = _mm512_mul_ps(d0, d0);
                        let mut acc1 = _mm512_mul_ps(d1, d1);
                        let mut acc2 = _mm512_mul_ps(d2, d2);
                        let mut acc3 = _mm512_mul_ps(d3, d3);
                        for (off, q) in [
                            (16, q1),
                            (32, q2),
                            (48, q3),
                            (64, q4),
                            (80, q5),
                            (96, q6),
                            (112, q7),
                        ] {
                            let d0 = _mm512_sub_ps(q, _mm512_loadu_ps(p0.add(off)));
                            let d1 = _mm512_sub_ps(q, _mm512_loadu_ps(p1.add(off)));
                            let d2 = _mm512_sub_ps(q, _mm512_loadu_ps(p2.add(off)));
                            let d3 = _mm512_sub_ps(q, _mm512_loadu_ps(p3.add(off)));
                            acc0 = _mm512_fmadd_ps(d0, d0, acc0);
                            acc1 = _mm512_fmadd_ps(d1, d1, acc1);
                            acc2 = _mm512_fmadd_ps(d2, d2, acc2);
                            acc3 = _mm512_fmadd_ps(d3, d3, acc3);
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
                            let d0 = _mm512_sub_ps(q, _mm512_loadu_ps(y0.as_ptr().add(i)));
                            let d1 = _mm512_sub_ps(q, _mm512_loadu_ps(y1.as_ptr().add(i)));
                            let d2 = _mm512_sub_ps(q, _mm512_loadu_ps(y2.as_ptr().add(i)));
                            let d3 = _mm512_sub_ps(q, _mm512_loadu_ps(y3.as_ptr().add(i)));
                            acc0 = _mm512_fmadd_ps(d0, d0, acc0);
                            acc1 = _mm512_fmadd_ps(d1, d1, acc1);
                            acc2 = _mm512_fmadd_ps(d2, d2, acc2);
                            acc3 = _mm512_fmadd_ps(d3, d3, acc3);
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
                            let d0 = q - y0[i];
                            let d1 = q - y1[i];
                            let d2 = q - y2[i];
                            let d3 = q - y3[i];
                            t0 += d0 * d0;
                            t1 += d1 * d1;
                            t2 += d2 * d2;
                            t3 += d3 * d3;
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
                            let d = _mm512_sub_ps(
                                _mm512_loadu_ps(x.as_ptr().add(i)),
                                _mm512_loadu_ps(y.as_ptr().add(i)),
                            );
                            acc = _mm512_fmadd_ps(d, d, acc);
                        }
                    }
                    // SAFETY: The enclosing `target_kernel!` enables the target features required
                    // by this horizontal reduction.
                    let sum = unsafe { _mm_cvtss_f32(hsum4_512_ps(acc, zero, zero, zero)) };
                    let mut tail = 0.0f32;
                    for i in unrolled_len..dimension {
                        let d = x[i] - y[i];
                        tail += d * d;
                    }
                    *distance = sum + tail;
                }
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) L2_F32_BATCH_WIDE_AVX_FMA: BatchKernel)]
        /// 4-row tiled AVX+FMA L2 distance batch kernel for `dimension > 16`.
        pub(super) fn l2_batch_f32_wide_avx_fma(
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
                        let d0 = _mm256_sub_ps(q, _mm256_loadu_ps(y0.as_ptr().add(i)));
                        let d1 = _mm256_sub_ps(q, _mm256_loadu_ps(y1.as_ptr().add(i)));
                        let d2 = _mm256_sub_ps(q, _mm256_loadu_ps(y2.as_ptr().add(i)));
                        let d3 = _mm256_sub_ps(q, _mm256_loadu_ps(y3.as_ptr().add(i)));
                        acc0 = _mm256_fmadd_ps(d0, d0, acc0);
                        acc1 = _mm256_fmadd_ps(d1, d1, acc1);
                        acc2 = _mm256_fmadd_ps(d2, d2, acc2);
                        acc3 = _mm256_fmadd_ps(d3, d3, acc3);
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
                    let d0 = q - y0[i];
                    let d1 = q - y1[i];
                    let d2 = q - y2[i];
                    let d3 = q - y3[i];
                    t0 += d0 * d0;
                    t1 += d1 * d1;
                    t2 += d2 * d2;
                    t3 += d3 * d3;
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
                        let d = _mm256_sub_ps(
                            _mm256_loadu_ps(x.as_ptr().add(i)),
                            _mm256_loadu_ps(y.as_ptr().add(i)),
                        );
                        acc = _mm256_fmadd_ps(d, d, acc);
                    }
                }
                let mut tail = 0.0f32;
                for i in unrolled_len..dimension {
                    let d = x[i] - y[i];
                    tail += d * d;
                }
                // SAFETY: The enclosing `target_kernel!` enables the target features required by
                // this horizontal reduction.
                *distance = unsafe { hsum256_ps(acc) } + tail;
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) L2_F32_BATCH_AVX_FMA: BatchKernel)]
        /// Up to 16 dimensions the scalar kernel's 16-lane chunking degenerates
        /// to its remainder loop, so the explicit AVX kernel wins; above that
        /// the auto-vectorized scalar kernel is as good or better.
        pub(super) fn l2_batch_f32_avx_fma(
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
                    let diff = _mm256_sub_ps(key, unsafe { _mm256_loadu_ps(y.as_ptr()) });
                    // SAFETY: The enclosing `target_kernel!` enables the target features required
                    // by this horizontal reduction.
                    *distance = unsafe { hsum256_ps(_mm256_mul_ps(diff, diff)) };
                }
            } else if dimension == 16
                && let Ok(key) = <&[f32; 16]>::try_from(x)
            {
                // Same sums as `l2_f32_avx_fma`, whose first FMA adds to zero,
                // with the key loaded once per batch.
                let (key_lo, key_hi) =
                    // SAFETY: `key` is a sixteen-element array, so these two unaligned loads read
                    // exactly sixteen floats.
                    unsafe { (_mm256_loadu_ps(key.as_ptr()), _mm256_loadu_ps(key.as_ptr().add(8))) };
                for (distance, y) in output.iter_mut().zip(batch.as_chunks::<16>().0) {
                    let (y_lo, y_hi) =
                        // SAFETY: `y` is a sixteen-element array, so these two unaligned loads read
                        // exactly sixteen floats.
                        unsafe { (_mm256_loadu_ps(y.as_ptr()), _mm256_loadu_ps(y.as_ptr().add(8))) };
                    let (diff_lo, diff_hi) = (_mm256_sub_ps(key_lo, y_lo), _mm256_sub_ps(key_hi, y_hi));
                    let sum = _mm256_fmadd_ps(diff_hi, diff_hi, _mm256_mul_ps(diff_lo, diff_lo));
                    // SAFETY: The enclosing `target_kernel!` enables the target features required
                    // by this horizontal reduction.
                    *distance = unsafe { hsum256_ps(sum) };
                }
            } else if dimension <= 16 {
                for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                    *distance = l2_f32_avx_fma(x, y);
                }
            } else {
                for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                    *distance = super::l2_f32_scalar(x, y);
                }
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) L2_F32_BATCH_AVX: BatchKernel)]
        pub(super) fn l2_batch_f32_avx(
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
                    let diff = _mm256_sub_ps(key, unsafe { _mm256_loadu_ps(y.as_ptr()) });
                    // SAFETY: The enclosing `target_kernel!` enables the target features required
                    // by this horizontal reduction.
                    *distance = unsafe { hsum256_ps(_mm256_mul_ps(diff, diff)) };
                }
            } else {
                for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                    *distance = l2_f32_avx(x, y);
                }
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) L2_F64_AVX512: PairKernel<f64>)]
        /// 8-wide `__m512d` with `vsubpd` + `vfmadd231pd` per iteration.
        #[inline]
        pub(super) fn l2_f64_avx512(x: &[f64], y: &[f64]) -> f32 {
            // See `l2_f32_avx512` for `min`.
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
                let diff = _mm512_sub_pd(a, b);
                acc = _mm512_fmadd_pd(diff, diff, acc);
            }

            let tail: f64 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| {
                    let diff = a - b;
                    diff * diff
                })
                .sum();

            (_mm512_reduce_add_pd(acc) + tail) as f32
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) L2_F64_AVX_FMA: PairKernel<f64>)]
        /// Covers both AVX+FMA and AVX2 hosts (body uses no AVX2-specific intrinsics).
        #[inline]
        pub(super) fn l2_f64_avx_fma(x: &[f64], y: &[f64]) -> f32 {
            // See `l2_f32_avx512` for `min`.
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
                let diff = a - b;
                acc8.multiply_add(diff, diff);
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
                let diff = a - b;
                acc4.multiply_add(diff, diff);
            }

            let tail: f64 = x[aligned_len..]
                .iter()
                .zip(y[aligned_len..].iter())
                .map(|(&a, &b)| {
                    let diff = a - b;
                    diff * diff
                })
                .sum();

            (acc8.reduce_sum() + acc4.reduce_sum() + tail) as f32
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) L2_F64_AVX: PairKernel<f64>)]
        /// AVX-only path (no FMA): squared diff via `_mm256_mul_pd` + `_mm256_add_pd` for Sandy/Ivy Bridge.
        #[inline]
        pub(super) fn l2_f64_avx(x: &[f64], y: &[f64]) -> f32 {
            // See `l2_f32_avx512` for `min`.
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
                let diff = _mm256_sub_pd(a, b);
                acc = _mm256_add_pd(acc, _mm256_mul_pd(diff, diff));
            }

            // Horizontal sum of __m256d -> f64.
            let lo = _mm256_castpd256_pd128(acc);
            let hi = _mm256_extractf128_pd(acc, 1);
            let sum128 = _mm_add_pd(lo, hi);
            let sum64 = _mm_add_pd(sum128, _mm_unpackhi_pd(sum128, sum128));
            let acc_sum = _mm_cvtsd_f64(sum64);

            let tail: f64 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| {
                    let diff = a - b;
                    diff * diff
                })
                .sum();

            (acc_sum + tail) as f32
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) L2_F64_BATCH_AVX512: BatchKernel<f64>)]
        pub(super) fn l2_batch_f64_avx512(
            x: &[f64],
            batch: &[f64],
            dimension: usize,
            output: &mut [f32],
        ) {
            // With the key the same length as each vector, the pair kernel's
            // `min` folds away, which frees registers in the per-vector loop.
            let x = &x[..dimension];
            for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *distance = l2_f64_avx512(x, y);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) L2_F64_BATCH_AVX_FMA: BatchKernel<f64>)]
        pub(super) fn l2_batch_f64_avx_fma(
            x: &[f64],
            batch: &[f64],
            dimension: usize,
            output: &mut [f32],
        ) {
            // See `l2_batch_f64_avx512` for slicing the key.
            let x = &x[..dimension];
            for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *distance = l2_f64_avx_fma(x, y);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) L2_F64_BATCH_AVX: BatchKernel<f64>)]
        pub(super) fn l2_batch_f64_avx(
            x: &[f64],
            batch: &[f64],
            dimension: usize,
            output: &mut [f32],
        ) {
            // See `l2_batch_f64_avx512` for slicing the key.
            let x = &x[..dimension];
            for (distance, y) in output.iter_mut().zip(batch.chunks_exact(dimension)) {
                *distance = l2_f64_avx(x, y);
            }
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) L2_F32_AVX512: PairKernel)]
        /// AVX-512 path for f32: 16-wide `__m512` with `vsubps` + `vfmadd231ps` per iteration.
        #[inline]
        pub(super) fn l2_f32_avx512(x: &[f32], y: &[f32]) -> f32 {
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
                let diff = _mm512_sub_ps(a, b);
                acc = _mm512_fmadd_ps(diff, diff, acc);
            }

            let tail: f32 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| {
                    let diff = a - b;
                    diff * diff
                })
                .sum();

            _mm512_reduce_add_ps(acc) + tail
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) L2_F32_AVX_FMA: PairKernel)]
        /// AVX + FMA path for f32. Covers both AvxFma and AVX2 hosts (body uses no AVX2-specific intrinsics).
        #[inline]
        pub(super) fn l2_f32_avx_fma(x: &[f32], y: &[f32]) -> f32 {
            // See `l2_f32_avx512` for `min`.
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
                let diff = _mm256_sub_ps(a, b);
                acc = _mm256_fmadd_ps(diff, diff, acc);
            }

            let tail: f32 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| {
                    let diff = a - b;
                    diff * diff
                })
                .sum();

            // SAFETY: The enclosing `target_kernel!` enables the target features required by this
            // horizontal reduction.
            let sum = unsafe { hsum256_ps(acc) };
            sum + tail
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) L2_F32_AVX: PairKernel)]
        /// AVX-only path for f32 (no FMA): squared diff via `_mm256_mul_ps` + `_mm256_add_ps` for Sandy/Ivy Bridge.
        #[inline]
        pub(super) fn l2_f32_avx(x: &[f32], y: &[f32]) -> f32 {
            // See `l2_f32_avx512` for `min`.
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
                let diff = _mm256_sub_ps(a, b);
                acc = _mm256_add_ps(acc, _mm256_mul_ps(diff, diff));
            }

            let tail: f32 = x[unrolled_len..]
                .iter()
                .zip(y[unrolled_len..].iter())
                .map(|(&a, &b)| {
                    let diff = a - b;
                    diff * diff
                })
                .sum();

            // SAFETY: The enclosing `target_kernel!` enables the target features required by this
            // horizontal reduction.
            let sum = unsafe { hsum256_ps(acc) };
            sum + tail
        }
    }

    /// Targets whose sums one block of the prepared L2 kernels holds in
    /// registers across every dimension: 4 AVX-512 or 8 AVX registers.
    const PREPARED_BLOCK: usize = 64;

    lance_core::target_kernel! {
        #[target_features("avx512f", "fma")]
        #[candidate(pub(super) L2_PREPARED_AVX512: super::PreparedKernel)]
        pub(super) fn l2_prepared_avx512(
            transposed: &[f32],
            query: &[f32],
            num_targets: usize,
            out: &mut [f32],
        ) {
            let wide_end = num_targets / PREPARED_BLOCK * PREPARED_BLOCK;
            let narrow_end = num_targets / 16 * 16;
            prepared_blocks_avx512::<{ PREPARED_BLOCK / 16 }>(transposed, query, num_targets, 0..wide_end, out);
            prepared_blocks_avx512::<1>(transposed, query, num_targets, wide_end..narrow_end, out);
            prepared_tail_fma(transposed, query, num_targets, narrow_end, out);
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) L2_PREPARED_AVX_FMA: super::PreparedKernel)]
        pub(super) fn l2_prepared_avx_fma(
            transposed: &[f32],
            query: &[f32],
            num_targets: usize,
            out: &mut [f32],
        ) {
            let wide_end = num_targets / PREPARED_BLOCK * PREPARED_BLOCK;
            let narrow_end = num_targets / 8 * 8;
            prepared_blocks_avx::<{ PREPARED_BLOCK / 8 }>(transposed, query, num_targets, 0..wide_end, out);
            prepared_blocks_avx::<1>(transposed, query, num_targets, wide_end..narrow_end, out);
            prepared_tail_fma(transposed, query, num_targets, narrow_end, out);
        }
    }

    /// Writes the distances of `targets`, whose length is a multiple of
    /// `REGS * 16`, keeping each block's sums in `REGS` registers.
    #[target_feature(enable = "avx512f,fma")]
    #[inline]
    fn prepared_blocks_avx512<const REGS: usize>(
        transposed: &[f32],
        query: &[f32],
        num_targets: usize,
        targets: std::ops::Range<usize>,
        out: &mut [f32],
    ) {
        for start in targets.step_by(REGS * 16) {
            let mut sums = [_mm512_setzero_ps(); REGS];
            for (d, &q) in query.iter().enumerate() {
                let q = _mm512_set1_ps(q);
                let row = &transposed[d * num_targets + start..][..REGS * 16];
                for (i, sum) in sums.iter_mut().enumerate() {
                    // SAFETY: `row` holds `REGS * 16` values.
                    let diff =
                        _mm512_sub_ps(q, unsafe { _mm512_loadu_ps(row.as_ptr().add(i * 16)) });
                    *sum = _mm512_fmadd_ps(diff, diff, *sum);
                }
            }
            let block = &mut out[start..][..REGS * 16];
            for (i, sum) in sums.iter().enumerate() {
                // SAFETY: `block` holds `REGS * 16` values.
                unsafe { _mm512_storeu_ps(block.as_mut_ptr().add(i * 16), *sum) };
            }
        }
    }

    /// [`prepared_blocks_avx512`] with 8-lane AVX registers.
    #[target_feature(enable = "avx,fma")]
    #[inline]
    fn prepared_blocks_avx<const REGS: usize>(
        transposed: &[f32],
        query: &[f32],
        num_targets: usize,
        targets: std::ops::Range<usize>,
        out: &mut [f32],
    ) {
        for start in targets.step_by(REGS * 8) {
            let mut sums = [_mm256_setzero_ps(); REGS];
            for (d, &q) in query.iter().enumerate() {
                let q = _mm256_set1_ps(q);
                let row = &transposed[d * num_targets + start..][..REGS * 8];
                for (i, sum) in sums.iter_mut().enumerate() {
                    // SAFETY: `row` holds `REGS * 8` values.
                    let diff =
                        _mm256_sub_ps(q, unsafe { _mm256_loadu_ps(row.as_ptr().add(i * 8)) });
                    *sum = _mm256_fmadd_ps(diff, diff, *sum);
                }
            }
            let block = &mut out[start..][..REGS * 8];
            for (i, sum) in sums.iter().enumerate() {
                // SAFETY: `block` holds `REGS * 8` values.
                unsafe { _mm256_storeu_ps(block.as_mut_ptr().add(i * 8), *sum) };
            }
        }
    }

    /// The distances of the targets from `start` on, one at a time, with the
    /// same fused sums as the register blocks.
    #[target_feature(enable = "fma")]
    #[inline]
    fn prepared_tail_fma(
        transposed: &[f32],
        query: &[f32],
        num_targets: usize,
        start: usize,
        out: &mut [f32],
    ) {
        for (target, distance) in out.iter_mut().enumerate().take(num_targets).skip(start) {
            *distance = query.iter().enumerate().fold(0.0, |sum, (d, &q)| {
                let diff = q - transposed[d * num_targets + target];
                diff.mul_add(diff, sum)
            });
        }
    }
}

/// Accumulate squared differences for one dimension into per-target results.
///
/// Separated into its own function so that LLVM sees `row` and `result`
/// as non-aliasing via the function signature (`&[f32]` vs `&mut [f32]`),
/// enabling packed SIMD vectorization (vbroadcastss + vsubps + vfmadd231ps).
#[inline(never)]
fn accumulate_l2_dimension(q: f32, row: &[f32], result: &mut [f32]) {
    for (dist, &target) in result.iter_mut().zip(row.iter()) {
        let diff = q - target;
        *dist += diff * diff;
    }
}

/// Writes the L2 distance from `query` to each of `num_targets` targets into
/// `out`, from targets stored as `query.len()` rows of `num_targets` values.
type PreparedKernel = unsafe fn(&[f32], &[f32], usize, &mut [f32]);

lance_core::dispatch! {
    /// The x86 kernels hold a block of targets' sums in registers across all
    /// dimensions and fuse each square into its sum; the portable kernel adds
    /// separately rounded squares, one dimension at a time.
    static L2_PREPARED: Dispatch<PreparedKernel> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::L2_PREPARED_AVX512,
                x86::L2_PREPARED_AVX_FMA,
                L2_PREPARED_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[L2_PREPARED_PORTABLE]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(L2_PREPARED_PORTABLE: PreparedKernel)]
    fn l2_prepared_portable(transposed: &[f32], query: &[f32], num_targets: usize, out: &mut [f32]) {
        out.fill(0.0);
        for (d, &q) in query.iter().enumerate() {
            let row = &transposed[d * num_targets..][..num_targets];
            accumulate_l2_dimension(q, row, out);
        }
    }
}

/// Pre-transposed target vectors for batched L2 distance computation.
///
/// Stores targets in SoA layout `[dimension][num_targets]` so the inner
/// distance loop iterates over targets contiguously. The AoS-to-SoA
/// transpose is done once at construction; callers should reuse the
/// struct across many queries to amortize that cost.
///
/// **Cache constraint**: this is designed for cases where
/// `num_targets × dimension × 4` fits in L1 cache (~32 KB), such as PQ
/// sub-vector codebooks (e.g. 256 centroids × 16 dims = 16 KB).
/// For large target sets the SoA layout causes L1 thrashing and
/// [`l2_distance_batch_into`] with its AoS per-target locality is faster.
#[derive(Debug, Clone, DeepSizeOf)]
pub struct L2Prepared {
    transposed: Vec<f32>,
    dimension: usize,
    num_targets: usize,
}

impl L2Prepared {
    /// Transpose `targets` from AoS `[num_targets][dimension]` to SoA layout.
    ///
    /// `targets.len()` must be a multiple of `dimension`.
    ///
    /// # Panics
    ///
    /// Panics if `dimension` is zero. With debug assertions on, also panics if
    /// `targets.len()` is not a multiple of `dimension`; without them the
    /// trailing partial vector is dropped.
    pub fn new(targets: &[f32], dimension: usize) -> Self {
        let num_targets = targets.len() / dimension;
        debug_assert_eq!(targets.len(), num_targets * dimension);

        let mut transposed = vec![0.0f32; targets.len()];
        for t in 0..num_targets {
            for d in 0..dimension {
                transposed[d * num_targets + t] = targets[t * dimension + d];
            }
        }

        Self {
            transposed,
            dimension,
            num_targets,
        }
    }

    /// Compute L2 distances from `query` to every target, writing into `out`.
    ///
    /// `query` must have length `dimension` and `out` must have length
    /// `num_targets`. `out` will be zeroed before accumulation.
    ///
    /// # Panics
    ///
    /// With debug assertions on, panics unless both lengths match. A `query`
    /// longer than `dimension` can also panic on a slice range without them.
    pub fn distances_into(&self, query: &[f32], out: &mut [f32]) {
        debug_assert_eq!(query.len(), self.dimension);
        debug_assert_eq!(out.len(), self.num_targets);

        L2_PREPARED
            .get()
            .call(&self.transposed, query, self.num_targets, out);
    }

    /// Compute L2 distances from `query` to every target.
    ///
    /// `query` must have length `dimension`.
    ///
    /// # Panics
    ///
    /// Panics under the conditions [`Self::distances_into`] documents, with the
    /// same debug/release behavior.
    pub fn distances(&self, query: &[f32]) -> Vec<f32> {
        let mut result = vec![0.0f32; self.num_targets];
        self.distances_into(query, &mut result);
        result
    }

    /// Return the index of the nearest target to `query`, using `buf` as scratch space.
    ///
    /// `query` must have length `dimension`, and `buf` must have length
    /// `num_targets`. NaN distances are ignored; on ties the lowest index wins.
    /// Returns `None` if there are no targets or no distance is finite.
    ///
    /// # Panics
    ///
    /// Panics under the conditions [`Self::distances_into`] documents, with the
    /// same debug/release behavior.
    pub fn nearest_into(&self, query: &[f32], buf: &mut [f32]) -> Option<u32> {
        self.distances_into(query, buf);
        let distances: &[f32] = buf;
        // `argmin` panics on an empty slice, and returns an index even when no
        // distance is finite (all NaN or infinite).
        if distances.is_empty() {
            return None;
        }
        let idx = distances.argmin();
        (distances[idx] < f32::INFINITY).then_some(idx as u32)
    }

    /// Return the index of the nearest target to `query`.
    ///
    /// `query` must have length `dimension`.
    ///
    /// # Panics
    ///
    /// Panics under the conditions [`Self::distances_into`] documents, with the
    /// same debug/release behavior.
    pub fn nearest(&self, query: &[f32]) -> Option<u32> {
        self.nearest_into(query, &mut vec![0.0f32; self.num_targets])
    }

    /// Number of targets in this set.
    pub fn num_targets(&self) -> usize {
        self.num_targets
    }

    /// Dimension of each target vector.
    pub fn dimension(&self) -> usize {
        self.dimension
    }

    /// Size of the internal buffer in bytes.
    pub fn size_bytes(&self) -> usize {
        self.transposed.len() * std::mem::size_of::<f32>()
    }
}

/// Compute L2 distance between two vectors.
///
/// # Panics
///
/// Panics if `from` and `to` have different lengths.
#[inline]
pub fn l2_distance(from: &[f32], to: &[f32]) -> f32 {
    l2(from, to)
}

/// Writes the L2 distance from `from` to each `dimension`-sized vector in `to`
/// into the matching element of `output`.
///
/// # Panics
///
/// The implementations in this crate panic if `dimension == 0`, if
/// `from.len() != dimension`, if `to.len()` is not a multiple of `dimension`,
/// or if `output.len() != to.len() / dimension`.
///
/// ```
/// # use lance_linalg::distance::l2_distance_batch_into;
/// let mut distances = [0.0; 2];
/// l2_distance_batch_into(&[1.0_f32, 2.0], &[1.0, 2.0, 3.0, 4.0], 2, &mut distances);
/// assert_eq!(distances, [0.0, 8.0]);
/// ```
#[inline]
pub fn l2_distance_batch_into<T: L2>(from: &[T], to: &[T], dimension: usize, output: &mut [f32]) {
    T::l2_batch_into(from, to, dimension, output);
}

/// Compute l2 distances, propagating the null buffer of `to`.
///
/// See [`super::DistanceType::batch`] for supported types and input validation.
#[deprecated(note = "Use DistanceType::L2.batch")]
pub fn l2_distance_arrow_batch(
    from: &dyn Array,
    to: &FixedSizeListArray,
) -> Result<Arc<Float32Array>> {
    super::DistanceType::L2.batch(from, to).map(Arc::new)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{cast::AsArray, types::Float32Type};

    use approx::assert_relative_eq;
    use lance_core::utils::cpu::Dispatch;
    use num_traits::ToPrimitive;
    use proptest::prelude::*;

    #[test]
    fn test_l2_rejects_mismatched_lengths() {
        let short = [1.0_f32];
        let long = [1.0_f32, 2.0];

        assert!(std::panic::catch_unwind(|| l2(&short, &long)).is_err());
        assert!(std::panic::catch_unwind(|| l2_f32(&short, &long)).is_err());
        assert!(std::panic::catch_unwind(|| f32::l2(&short, &long)).is_err());
        assert!(std::panic::catch_unwind(|| l2(&[1.0_f64], &[1.0_f64, 2.0])).is_err());
        assert!(std::panic::catch_unwind(|| f64::l2(&[1.0_f64], &[1.0_f64, 2.0])).is_err());
        assert!(std::panic::catch_unwind(|| l2_distance(&short, &long)).is_err());
        assert!(std::panic::catch_unwind(|| l2_distance_batch_vec(&short, &long, 2)).is_err());
        assert!(
            std::panic::catch_unwind(|| l2_distance_batch_vec(&long, &[1.0_f32; 3], 2)).is_err()
        );
        assert!(
            std::panic::catch_unwind(|| l2_distance_batch_into::<f32>(&[], &[], 0, &mut []))
                .is_err()
        );
        assert!(std::panic::catch_unwind(|| l2_distance_uint_scalar(&[1, 2], &[1])).is_err());
        assert!(std::panic::catch_unwind(|| l2_scalar::<u8, f32, 16>(&[1, 2], &[1])).is_err());
    }

    use crate::test_utils::{
        arbitrary_bf16, arbitrary_f16, arbitrary_f32, arbitrary_f64, arbitrary_vector_pair,
        dimension_shard, run_vector_pair_proptest,
    };

    fn l2_distance_batch_vec<T: L2>(from: &[T], to: &[T], dimension: usize) -> Vec<f32> {
        let mut distances = vec![0.0; to.len() / dimension];
        l2_distance_batch_into(from, to, dimension, &mut distances);
        distances
    }

    #[test]
    fn test_l2_f32_dispatch_matches_scalar() {
        // Covers tail handling for lengths around the 16-lane AVX-512 stride.
        for dim in [1usize, 7, 15, 16, 17, 31, 33, 64, 100, 1024] {
            let x: Vec<f32> = (0..dim).map(|i| (i as f32) * 0.5 - 3.0).collect();
            let y: Vec<f32> = (0..dim).map(|i| (i as f32) * -0.25 + 1.5).collect();
            assert_relative_eq!(l2_f32(&x, &y), l2(&x, &y), max_relative = 1e-5);
        }
    }

    /// PQ distance tables call this per sub-vector, so Haswell-baseline
    /// builds must reach the kernel without a runtime dispatch.
    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_l2_f32_batch_is_static_on_haswell() {
        use lance_core::utils::cpu::CpuFeatures;
        let haswell =
            CpuFeatures::from_target_features(&["avx2", "fma", "f16c", "bmi1", "bmi2", "popcnt"]);
        assert!(haswell.contains(L2_F32_BATCH.candidates()[0].features()));
    }

    #[test]
    fn test_euclidean_distance() {
        let mat = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            vec![
                Some((0..8).map(|v| Some(v as f32)).collect::<Vec<_>>()),
                Some((1..9).map(|v| Some(v as f32)).collect::<Vec<_>>()),
                Some((2..10).map(|v| Some(v as f32)).collect::<Vec<_>>()),
                Some((3..11).map(|v| Some(v as f32)).collect::<Vec<_>>()),
            ],
            8,
        );
        let point = Float32Array::from((2..10).map(|v| Some(v as f32)).collect::<Vec<_>>());
        let distances = l2_distance_batch_vec(
            point.values(),
            mat.values().as_primitive::<Float32Type>().values(),
            8,
        );

        assert_eq!(distances, vec![32.0, 8.0, 0.0, 8.0]);
    }

    #[test]
    fn test_not_aligned() {
        let mat = (0..6)
            .chain(0..8)
            .chain(1..9)
            .chain(2..10)
            .chain(3..11)
            .map(|v| v as f32)
            .collect::<Vec<_>>();
        let point = Float32Array::from((0..10).map(|v| Some(v as f32)).collect::<Vec<_>>());
        let distances = l2_distance_batch_vec(&point.values()[2..], &mat[6..], 8);

        assert_eq!(distances, vec![32.0, 8.0, 0.0, 8.0]);
    }

    #[test]
    fn test_odd_length_vector() {
        let mat = Float32Array::from_iter((0..5).map(|v| Some(v as f32)));
        let point = Float32Array::from((2..7).map(|v| Some(v as f32)).collect::<Vec<_>>());
        let distances = l2_distance_batch_vec(point.values(), mat.values(), 5);

        assert_eq!(distances, vec![20.0]);
    }

    #[test]
    fn test_l2_distance_cases() {
        let values: Float32Array = vec![
            0.25335717, 0.24663818, 0.26330215, 0.14988247, 0.06042378, 0.21077952, 0.26687378,
            0.22145681, 0.18319066, 0.18688454, 0.05216244, 0.11470364, 0.10554603, 0.19964123,
            0.06387895, 0.18992095, 0.00123718, 0.13500804, 0.09516747, 0.19508345, 0.2582458,
            0.1211653, 0.21121833, 0.24809816, 0.04078768, 0.19586588, 0.16496408, 0.14766085,
            0.04898421, 0.14728612, 0.21263947, 0.16763233,
        ]
        .into();

        let q: Float32Array = vec![
            0.18549609,
            0.29954708,
            0.28318876,
            0.05424477,
            0.093134984,
            0.21580857,
            0.2951282,
            0.19866848,
            0.13868214,
            0.19819534,
            0.23271298,
            0.047727287,
            0.14394054,
            0.023316395,
            0.18589257,
            0.037315924,
            0.07037327,
            0.32609823,
            0.07344752,
            0.020155912,
            0.18485495,
            0.32763934,
            0.14296658,
            0.04498596,
            0.06254237,
            0.24348071,
            0.16009757,
            0.053892266,
            0.05918874,
            0.040363103,
            0.19913352,
            0.14545348,
        ]
        .into();

        let d = l2_distance_batch_vec(q.values(), values.values(), 32);
        assert_relative_eq!(0.319_357_84, d[0]);
    }

    /// Reference implementation of L2 distance.
    ///
    /// Note that we skip the final square root step for performance reasons.
    fn l2_distance_reference(x: &[f64], y: &[f64]) -> f64 {
        x.iter()
            .zip(y.iter())
            .map(|(x, y)| (*x - *y).powi(2))
            .sum::<f64>()
    }

    fn do_l2_test<T: L2 + ToPrimitive>(x: &[T], y: &[T]) -> std::result::Result<(), TestCaseError> {
        let x_f64 = x.iter().map(|v| v.to_f64().unwrap()).collect::<Vec<f64>>();
        let y_f64 = y.iter().map(|v| v.to_f64().unwrap()).collect::<Vec<f64>>();

        let result = l2(x, y);
        let reference = l2_distance_reference(&x_f64, &y_f64) as f32;

        prop_assert!(approx::relative_eq!(result, reference, max_relative = 1e-6));
        Ok(())
    }

    #[test]
    fn test_l2_distance_f16_max() {
        let x = vec![f16::MAX; 4048];
        let y = vec![-f16::MAX; 4048];
        do_l2_test(&x, &y).unwrap();
    }

    #[rstest::rstest]
    fn test_l2_distance_f32(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f32, dimension_shard(shard), |x, y| {
            do_l2_test(&x, &y)
        });
    }

    #[rstest::rstest]
    fn test_l2_distance_f64(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f64, dimension_shard(shard), |x, y| {
            do_l2_test(&x, &y)
        });
    }

    /// Every host-supported f32 kernel, single-pair and batch, must agree with
    /// an f64 reference. Prefixes of length 8 and 16 pin the batch kernels'
    /// PQ-width fast paths regardless of the generated dimension.
    #[rstest::rstest]
    fn test_l2_f32_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f32, dimension_shard(shard), |x, y| {
            for dimension in [8, 16, x.len()].into_iter().filter(|&d| d <= x.len()) {
                let (x, y) = (&x[..dimension], &y[..dimension]);
                let x_f64 = x.iter().map(|&v| v as f64).collect::<Vec<_>>();
                let y_f64 = y.iter().map(|&v| v as f64).collect::<Vec<_>>();
                let want = l2_distance_reference(&x_f64, &y_f64) as f32;

                for candidate in L2_F32.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    let got = kernel.call(x, y);
                    prop_assert!(
                        approx::relative_eq!(got, want, max_relative = 1e-3),
                        "{} at dim {dimension}: {got} != {want}",
                        candidate.name()
                    );
                }

                // Where an x86 batch kernel reuses its tier's pair kernel or a
                // fast path for it, the two must match bit for bit: up to 16
                // dimensions for AVX+FMA (above that it uses the scalar
                // kernel), and at every dimension for AVX.
                #[cfg(target_arch = "x86_64")]
                for (pair, batch, max_dimension) in [
                    (x86::L2_F32_AVX_FMA, x86::L2_F32_BATCH_AVX_FMA, 16),
                    (x86::L2_F32_AVX, x86::L2_F32_BATCH_AVX, usize::MAX),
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
                    prop_assert_eq!(
                        got[0].to_bits(),
                        pair_kernel.call(x, y).to_bits(),
                        "{} at dim {}",
                        batch.name(),
                        dimension
                    );
                }

                // The second vector equals the key, so its distance is exactly 0.
                let batch = [y, x].concat();
                for candidate in L2_F32_BATCH.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    let mut got = [f32::NAN; 2];
                    kernel.call(x, &batch, dimension, &mut got);
                    prop_assert!(
                        approx::relative_eq!(got[0], want, max_relative = 1e-3) && got[1] == 0.0,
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
    fn test_l2_f64_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f64, dimension_shard(shard), |x, y| {
            for dimension in [0, 1, 2, 3, 8, 16, x.len()]
                .into_iter()
                .filter(|&d| d <= x.len())
            {
                let (x, y) = (&x[..dimension], &y[..dimension]);
                let want = l2_distance_reference(x, y) as f32;
                // The second vector equals the key, so its distance is exactly 0.
                let batch = [y, x].concat();
                let longer_y = [y, &[f64::MAX]].concat();
                for (pair, batch_candidate) in
                    L2_F64.candidates().iter().zip(L2_F64_BATCH.candidates())
                {
                    let (Some(pair_kernel), Some(batch_kernel)) =
                        (pair.kernel(), batch_candidate.kernel())
                    else {
                        continue;
                    };
                    let got = pair_kernel.call(x, y);
                    prop_assert!(
                        approx::relative_eq!(got, want, max_relative = 1e-6),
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
                    prop_assert!(
                        got_batch[0].to_bits() == got.to_bits() && got_batch[1] == 0.0,
                        "{} at dim {dimension}: {got_batch:?} != [{got}, 0]",
                        batch_candidate.name()
                    );
                }
            }
            Ok(())
        });
    }

    #[test]
    fn test_l2_f64_batch_candidates_mirror_pair_candidates() {
        let pairs = L2_F64.candidates();
        let batches = L2_F64_BATCH.candidates();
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
    fn check_half_l2_kernels<T: ToPrimitive + Copy>(
        dispatch: &Dispatch<PairKernel<T>>,
        x: &[T],
        y: &[T],
    ) -> std::result::Result<(), TestCaseError> {
        let x_f64 = x.iter().map(|v| v.to_f64().unwrap()).collect::<Vec<_>>();
        let y_f64 = y.iter().map(|v| v.to_f64().unwrap()).collect::<Vec<_>>();
        let want = l2_distance_reference(&x_f64, &y_f64) as f32;
        for candidate in dispatch.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let got = kernel.call(x, y);
            prop_assert!(
                approx::relative_eq!(got, want, max_relative = 1e-6),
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

    /// Also checks that each f16 batch kernel matches its tier's pair kernel
    /// bit for bit.
    #[rstest::rstest]
    fn test_l2_f16_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_f16, dimension_shard(shard), |x, y| {
            check_half_l2_kernels(&L2_F16, &x, &y)?;
            let batch = [&y[..], &x[..]].concat();
            for (pair, batch_candidate) in L2_F16.candidates().iter().zip(L2_F16_BATCH.candidates())
            {
                let (Some(pair_kernel), Some(batch_kernel)) =
                    (pair.kernel(), batch_candidate.kernel())
                else {
                    continue;
                };
                let mut got = [f32::NAN; 2];
                batch_kernel.call(&x, &batch, x.len(), &mut got);
                let want = [pair_kernel.call(&x, &y), pair_kernel.call(&x, &x)];
                prop_assert!(
                    got.map(f32::to_bits) == want.map(f32::to_bits),
                    "{} at dim {}: {got:?} != {want:?}",
                    batch_candidate.name(),
                    x.len()
                );
            }
            Ok(())
        });
    }

    #[test]
    fn test_l2_half_kernels_short_lengths() {
        run_vector_pair_proptest(arbitrary_f16, 0..4, |x, y| {
            check_half_l2_kernels(&L2_F16, &x, &y)
        });
        run_vector_pair_proptest(arbitrary_bf16, 0..4, |x, y| {
            check_half_l2_kernels(&L2_BF16, &x, &y)
        });
    }

    /// With `fp16kernels` on a target build.rs supports, the C kernels must
    /// be candidates; otherwise every candidate test passes on scalar alone.
    #[cfg(all(
        feature = "fp16kernels",
        not(target_os = "windows"),
        any(
            target_arch = "x86_64",
            target_arch = "aarch64",
            target_arch = "loongarch64"
        )
    ))]
    #[test]
    fn test_half_c_kernels_are_candidates() {
        assert!(L2_F16.candidates().len() > 1);
        assert!(L2_F16_BATCH.candidates().len() > 1);
        assert!(L2_BF16.candidates().len() > 1);
    }

    #[test]
    fn test_l2_f16_batch_candidates_mirror_pair_candidates() {
        let pairs = L2_F16.candidates();
        let batches = L2_F16_BATCH.candidates();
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

    #[rstest::rstest]
    fn test_l2_bf16_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_pair_proptest(arbitrary_bf16, dimension_shard(shard), |x, y| {
            check_half_l2_kernels(&L2_BF16, &x, &y)
        });
    }

    // Test L2 distance over different types.
    // * L2 is valid over the entire range of f16.
    // * L2 is valid over f32 and bf16 in the range of +-1e12.
    // * L2 for f64 should match the reference implementation.
    proptest::proptest! {
        #[test]
        fn test_l2_distance_f16((x, y) in arbitrary_vector_pair(arbitrary_f16, 4..4048)) {
            do_l2_test(&x, &y)?;
        }

        #[test]
        fn test_l2_distance_bf16((x, y) in arbitrary_vector_pair(arbitrary_bf16, 4..4048)){
            do_l2_test(&x, &y)?;
        }
    }

    #[test]
    fn test_uint8_l2_edge_cases() {
        let q = vec![0_u8; 2048];
        let v = vec![0_u8; 2048];
        assert_eq!(l2_distance_uint_scalar(&q, &v), 0.0);

        let q = vec![0_u8; 2048];
        let v = vec![255_u8; 2048];
        assert_eq!(
            l2_distance_uint_scalar(&q, &v),
            (255_u32.pow(2) * 2048) as f32
        );
        assert_eq!(
            l2_distance_uint_scalar(&v, &q),
            (255_u32.pow(2) * 2048) as f32
        );
    }

    #[test]
    fn test_l2_targets_matches_scalar() {
        let cases = vec![
            (16, 8),   // small target count
            (16, 16),  // exact SIMD width
            (16, 256), // PQ-like: 256 centroids, 16-dim sub-vectors
            (16, 17),  // one remainder
            (16, 31),  // 15 remainder
            (1, 32),   // dim=1
            (3, 20),   // odd dimension
            (128, 64), // larger dimension
        ];

        for (dim, num_targets) in cases {
            let query: Vec<f32> = (0..dim).map(|i| (i as f32) * 0.1 + 0.05).collect();
            let targets: Vec<f32> = (0..dim * num_targets)
                .map(|i| ((i * 7 + 3) % 100) as f32 * 0.01)
                .collect();

            let expected: Vec<f32> = targets
                .chunks_exact(dim)
                .map(|v| l2_scalar::<f32, f32, 16>(&query, v))
                .collect();

            let prepared = L2Prepared::new(&targets, dim);
            let actual = prepared.distances(&query);

            assert_eq!(
                actual.len(),
                expected.len(),
                "length mismatch for dim={dim}, num_targets={num_targets}"
            );
            for (i, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
                assert!(
                    approx::relative_eq!(a, e, max_relative = 1e-6),
                    "mismatch at index {i} for dim={dim}, num_targets={num_targets}: \
                     prepared={a}, scalar={e}"
                );
            }
        }
    }

    #[test]
    fn test_l2_targets_zeros() {
        let dim = 16;
        let num_targets = 32;
        let query = vec![0.0f32; dim];
        let targets = vec![0.0f32; dim * num_targets];

        let prepared = L2Prepared::new(&targets, dim);
        let distances = prepared.distances(&query);
        assert_eq!(distances.len(), num_targets);
        for d in &distances {
            assert_eq!(*d, 0.0);
        }
    }

    #[test]
    fn test_l2_targets_known_values() {
        let dim = 2;
        let query = vec![1.0f32, 0.0];

        // 16 targets: [1,0], [0,1], [2,0], [0,0], then 12x [0,0]
        let mut targets = vec![1.0, 0.0, 0.0, 1.0, 2.0, 0.0, 0.0, 0.0];
        for _ in 4..16 {
            targets.extend_from_slice(&[0.0, 0.0]);
        }

        let prepared = L2Prepared::new(&targets, dim);
        let distances = prepared.distances(&query);
        assert_eq!(distances.len(), 16);
        assert_relative_eq!(distances[0], 0.0);
        assert_relative_eq!(distances[1], 2.0);
        assert_relative_eq!(distances[2], 1.0);
        assert_relative_eq!(distances[3], 1.0);
        for d in &distances[4..] {
            assert_relative_eq!(*d, 1.0);
        }
    }

    #[test]
    fn test_l2_targets_reuse() {
        // Verify that the same L2Prepared can be queried multiple times
        let dim = 4;
        let targets = vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let prepared = L2Prepared::new(&targets, dim);

        let q1 = vec![1.0, 2.0, 3.0, 4.0];
        let q2 = vec![5.0, 6.0, 7.0, 8.0];

        let d1 = prepared.distances(&q1);
        let d2 = prepared.distances(&q2);

        assert_relative_eq!(d1[0], 0.0); // q1 == target[0]
        assert_relative_eq!(d2[1], 0.0); // q2 == target[1]
    }

    /// With dimension 1 and a zero query, the distance to target `t` is `t * t`.
    /// PQ uses 16 (4-bit) or 256 (8-bit) targets. The 258 targets of `first_of_equal`
    /// put 2 targets after the last full SIMD vector, so the tie spans both parts.
    #[rstest::rstest]
    #[case::last_of_16([vec![3.0; 15], vec![2.0]].concat(), Some(15))]
    #[case::first_of_equal([3.0, 1.0, -1.0].repeat(86), Some(1))]
    #[case::skips_nan([vec![f32::NAN; 255], vec![2.0]].concat(), Some(255))]
    #[case::all_nan(vec![f32::NAN; 16], None)]
    #[case::all_infinite(vec![f32::INFINITY; 256], None)]
    #[case::nan_and_infinite([f32::NAN, f32::INFINITY].repeat(8), None)]
    #[case::no_targets(vec![], None)]
    fn test_l2_targets_nearest(#[case] targets: Vec<f32>, #[case] expected: Option<u32>) {
        let prepared = L2Prepared::new(&targets, 1);
        assert_eq!(prepared.nearest(&[0.0]), expected);
    }

    /// Every prepared kernel the host runs matches an f64 reference, at target
    /// counts that fill whole register blocks, leave a partial block, or leave
    /// targets for the scalar tail, and keeps NaN and infinite distances.
    #[rstest::rstest]
    fn test_l2_prepared_kernels_match_reference(
        #[values(1, 3, 8, 16)] dimension: usize,
        #[values(1, 7, 8, 15, 16, 17, 64, 65, 100, 256, 258)] num_targets: usize,
    ) {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64 ^ (dimension * 1000 + num_targets) as u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 40) as f32 / (1u64 << 24) as f32 * 4.0 - 2.0
        };
        let query: Vec<f32> = (0..dimension).map(|_| next()).collect();
        let mut targets: Vec<f32> = (0..dimension * num_targets).map(|_| next()).collect();
        if num_targets > 2 {
            targets[dimension] = f32::NAN;
            targets[2 * dimension] = f32::INFINITY;
        }
        let want: Vec<f64> = targets
            .chunks_exact(dimension)
            .map(|target| {
                target
                    .iter()
                    .zip(&query)
                    .map(|(&t, &q)| (q as f64 - t as f64).powi(2))
                    .sum()
            })
            .collect();
        let prepared = L2Prepared::new(&targets, dimension);

        for candidate in L2_PREPARED.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            // Distances are never negative, so a slot left unwritten fails.
            let mut got = vec![-1.0f32; num_targets];
            kernel.call(&prepared.transposed, &query, num_targets, &mut got);
            for (target, (&got, &want)) in got.iter().zip(&want).enumerate() {
                let matches = if want.is_nan() {
                    got.is_nan()
                } else if want.is_infinite() {
                    got == want as f32
                } else {
                    approx::relative_eq!(got, want as f32, max_relative = 1e-5)
                };
                assert!(
                    matches,
                    "{} at dimension {dimension}, target {target} of {num_targets}: {got} != {want}",
                    candidate.name()
                );
            }
        }
    }

    /// `l2_batch_into` must agree with the per-vector `l2` for the f32 batch
    /// kernel and for the f64 and f16 loops that select their backend once
    /// per batch.
    #[rstest::rstest]
    #[case::dim_8(8)]
    #[case::dim_12(12)]
    #[case::dim_13(13)]
    #[case::dim_16(16)]
    #[case::dim_32(32)]
    #[case::dim_1024(1024)]
    fn test_l2_batch_into_matches_per_vector_l2(#[case] dimension: usize) {
        fn check<T: L2 + num_traits::FromPrimitive + Copy>(dimension: usize, bit_exact: bool) {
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
            T::l2_batch_into(&x, &batch, dimension, &mut got);

            for (g, y) in got.iter().zip(batch.chunks_exact(dimension)) {
                let w = T::l2(&x, y);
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
        // Above dimension 16 the f32 batch kernel is a different kernel from
        // the pair kernel, so only f32 is compared with a tolerance. The f64
        // and f16 batch loops run the pair kernel's arithmetic.
        check::<f32>(dimension, false);
        check::<f64>(dimension, true);
        check::<f16>(dimension, true);
    }

    #[cfg(all(target_arch = "aarch64", kernel_support = "half"))]
    #[test]
    fn test_l2_f16_neon_pair_and_batch4_match_bit_for_bit_and_stock_oracle() {
        let Some(pair_kernel) = half_c::L2_F16_NEON.kernel() else {
            return;
        };
        let Some(batch_kernel) = half_c::L2_F16_BATCH_NEON.kernel() else {
            return;
        };
        for &dim in &[
            0usize, 1, 7, 8, 13, 15, 16, 17, 31, 32, 33, 63, 1024, 1027, 1536,
        ] {
            let x: Vec<f16> = (0..dim)
                .map(|i| f16::from_f32((i as f32 * 0.37).sin()))
                .collect();
            for &num_rows in &[1usize, 2, 3, 4, 5, 6, 7, 8, 11] {
                let batch: Vec<f16> = (0..dim * num_rows)
                    .map(|i| f16::from_f32((i as f32 * 0.73).cos() * 2.0))
                    .collect();
                let mut got_batch = vec![f32::NAN; num_rows];
                batch_kernel.call(&x, &batch, dim, &mut got_batch);

                for row in 0..num_rows {
                    let y = &batch[row * dim..(row + 1) * dim];
                    let got_pair = pair_kernel.call(&x, y);
                    assert_eq!(
                        got_batch[row].to_bits(),
                        got_pair.to_bits(),
                        "dim={dim} num_rows={num_rows} row={row}: batch={} pair={}",
                        got_batch[row],
                        got_pair
                    );

                    // Independent stock C pair oracle compiled with identical compiler & flags.
                    // SAFETY: both `kernel()` calls above verified the host
                    // NEON/FP16 features; `x` and `y` each contain `dim` values.
                    let stock_oracle = unsafe {
                        half_c::ffi::l2_f16_stock_oracle_neon(x.as_ptr(), y.as_ptr(), dim as u32)
                    };
                    let scalar_ref: f64 = x
                        .iter()
                        .zip(y.iter())
                        .map(|(a, b)| {
                            let d = f64::from(*a) - f64::from(*b);
                            d * d
                        })
                        .sum();
                    assert!(
                        approx::relative_eq!(
                            got_pair,
                            stock_oracle,
                            epsilon = 1e-4,
                            max_relative = 1e-5
                        ),
                        "dim={dim} row={row}: pair={got_pair} vs stock_oracle={stock_oracle}"
                    );
                    assert!(
                        approx::relative_eq!(
                            got_pair,
                            scalar_ref as f32,
                            epsilon = 1e-6,
                            max_relative = 1e-6
                        ),
                        "dim={dim} row={row}: pair={got_pair} vs scalar_ref={scalar_ref}"
                    );
                }
            }
        }

        // Regression probe for long constant-difference f16 vectors where naive
        // single-precision lane accumulation drifts past the 1e-6 contract
        // (e.g. dim=768, x=0.0, y=0.27001953125).
        for &dim in &[768usize, 1024, 1536, 4096] {
            let x = vec![f16::from_f32(0.0); dim];
            let y_val = f16::from_f32(0.27001953125);
            let batch = vec![y_val; dim * 5];
            let mut got_batch = vec![f32::NAN; 5];
            batch_kernel.call(&x, &batch, dim, &mut got_batch);

            let y = &batch[..dim];
            let got_pair = pair_kernel.call(&x, y);
            let d = f64::from(y_val);
            let scalar_ref = (d * d * dim as f64) as f32;
            for (row, &got_row) in got_batch.iter().enumerate() {
                assert_eq!(
                    got_row.to_bits(),
                    got_pair.to_bits(),
                    "const probe dim={dim} row={row}: batch={got_row} pair={got_pair}"
                );
            }
            assert!(
                approx::relative_eq!(got_pair, scalar_ref, epsilon = 1e-6, max_relative = 1e-6),
                "const probe dim={dim}: pair={got_pair} vs scalar_ref={scalar_ref}"
            );
        }
    }

    /// The f64 batch loops off x86 walk `batch` by pointer, sized by `output`,
    /// so the layout check must reject a wrong `output` length for every type.
    #[rstest::rstest]
    #[case::short(1)]
    #[case::long(3)]
    fn test_l2_batch_into_rejects_wrong_output_len(#[case] output_len: usize) {
        fn rejects<T: L2 + num_traits::FromPrimitive + Copy>(output_len: usize) {
            let x = [T::from_f32(1.0).unwrap(), T::from_f32(2.0).unwrap()];
            let batch = [T::from_f32(1.0).unwrap(); 4];
            let mut output = vec![0.0; output_len];
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                l2_distance_batch_into(&x, &batch, 2, &mut output)
            }));
            assert!(
                result.is_err(),
                "{} accepted output length {output_len}",
                std::any::type_name::<T>()
            );
        }
        rejects::<f16>(output_len);
        rejects::<f32>(output_len);
        rejects::<f64>(output_len);
    }

    /// An empty batch with a valid dimension, e.g. no centroids, writes
    /// nothing and does not panic. 8 and 16 take the fixed-length paths.
    #[rstest::rstest]
    #[case::dim_8(8)]
    #[case::dim_16(16)]
    #[case::dim_13(13)]
    fn test_l2_batch_into_accepts_empty_batch(#[case] dimension: usize) {
        fn accepts<T: L2 + num_traits::FromPrimitive + Copy>(dimension: usize) {
            let x = vec![T::from_f32(1.0).unwrap(); dimension];
            l2_distance_batch_into::<T>(&x, &[], dimension, &mut []);
        }
        accepts::<f16>(dimension);
        accepts::<f32>(dimension);
        accepts::<f64>(dimension);
    }

    #[rstest::rstest]
    #[case::dim_128_rows_13(128, 13)]
    #[case::dim_131_rows_11(131, 11)]
    #[case::dim_1536_rows_9(1536, 9)]
    fn test_l2_batch_wide_kernels_match_scalar(#[case] dim: usize, #[case] rows: usize) {
        let query: Vec<f32> = (0..dim)
            .map(|i| ((i * 37) % 101) as f32 * 0.03 - 1.5)
            .collect();
        let batch: Vec<f32> = (0..rows * dim)
            .map(|i| ((i * 53 + 7) % 97) as f32 * 0.02 - 1.0)
            .collect();
        let mut expected = vec![0.0f32; rows];
        l2_batch_f32_scalar(&query, &batch, dim, &mut expected);
        for candidate in L2_F32_BATCH_WIDE.candidates() {
            if let Some(kernel) = candidate.kernel() {
                let mut actual = vec![0.0f32; rows];
                kernel.call(&query, &batch, dim, &mut actual);
                for (r, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
                    let tol = 1e-4 * e.abs().max(1.0);
                    assert!(
                        (a - e).abs() <= tol,
                        "kernel {} dim={} row={}: actual={} expected={}",
                        candidate.name(),
                        dim,
                        r,
                        a,
                        e
                    );
                }
            }
        }
    }

    #[rstest::rstest]
    #[case::dim_18(18)]
    #[case::dim_19(19)]
    #[case::dim_128(128)]
    #[case::dim_131(131)]
    fn test_l2_batch_wide_position_invariant(#[case] dim: usize) {
        let query = vec![0.0f32; dim];
        let mut row_vec = vec![0.0f32; dim];
        row_vec[0] = 1e10;
        if dim > 16 {
            row_vec[16] = 1e4;
            row_vec[17] = 1.0;
        }
        for (i, slot) in row_vec.iter_mut().enumerate().take(dim.min(16)).skip(1) {
            *slot = (i as f32) * 0.17;
        }
        let rows = 5;
        let mut batch = Vec::with_capacity(rows * dim);
        for _ in 0..rows {
            batch.extend_from_slice(&row_vec);
        }
        for candidate in L2_F32_BATCH_WIDE.candidates() {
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
    }
}

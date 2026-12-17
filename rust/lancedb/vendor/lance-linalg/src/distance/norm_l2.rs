// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::{iter::Sum, ops::AddAssign};

use arrow_array::{FixedSizeListArray, Float32Array};
use half::{bf16, f16};

use super::arrow::{Norm, Operation, dispatch};
use num_traits::{AsPrimitive, Float, Num};

/// L2 normalization
pub trait Normalize: Num {
    /// L2 Normalization over a Vector.
    fn norm_l2(vector: &[Self]) -> f32;
}

impl Normalize for u8 {
    #[inline]
    fn norm_l2(vector: &[Self]) -> f32 {
        norm_l2_impl::<Self, f32, 16>(vector)
    }
}

/// L2 norm of one vector.
type NormKernel<T> = unsafe fn(&[T]) -> f32;

impl Normalize for f16 {
    #[inline]
    fn norm_l2(vector: &[Self]) -> f32 {
        NORM_L2_F16.get().call(vector)
    }
}

impl Normalize for bf16 {
    #[inline]
    fn norm_l2(vector: &[Self]) -> f32 {
        NORM_L2_BF16.get().call(vector)
    }
}

lance_core::dispatch! {
    pub(super) static NORM_L2_F16: Dispatch<NormKernel<f16>> = &[
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        half_c::NORM_L2_F16_AVX512,
        #[cfg(target_arch = "x86_64")]
        x86::NORM_L2_F16_F16C,
        #[cfg(all(kernel_support = "half", target_arch = "aarch64"))]
        half_c::NORM_L2_F16_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::NORM_L2_F16_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::NORM_L2_F16_LSX,
        NORM_L2_F16_SCALAR,
    ];
}

lance_core::dispatch! {
    static NORM_L2_BF16: Dispatch<NormKernel<bf16>> = &[
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        half_c::NORM_L2_BF16_AVX512,
        #[cfg(all(kernel_support = "half", target_arch = "x86_64"))]
        half_c::NORM_L2_BF16_AVX2,
        #[cfg(all(kernel_support = "half", target_arch = "aarch64"))]
        half_c::NORM_L2_BF16_NEON,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::NORM_L2_BF16_LASX,
        #[cfg(all(kernel_support = "half", target_arch = "loongarch64"))]
        half_c::NORM_L2_BF16_LSX,
        NORM_L2_BF16_SCALAR,
    ];
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(NORM_L2_F16_SCALAR: NormKernel<f16>)]
    fn norm_l2_f16_scalar(vector: &[f16]) -> f32 {
        norm_l2_impl::<f16, f32, 32>(vector)
    }
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(NORM_L2_BF16_SCALAR: NormKernel<bf16>)]
    fn norm_l2_bf16_scalar(vector: &[bf16]) -> f32 {
        norm_l2_impl::<bf16, f32, 32>(vector)
    }
}

/// The `norm_l2_f16` and `norm_l2_bf16` functions in f16.c and bf16.c.
/// build.rs compiles each file once per SIMD level, suffixing the symbols with
/// the level.
#[cfg(kernel_support = "half")]
mod half_c {
    use half::{bf16, f16};

    use super::NormKernel;

    mod ffi {
        use half::{bf16, f16};

        unsafe extern "C" {
            #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
            pub fn norm_l2_f16_avx512(ptr: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "aarch64")]
            pub fn norm_l2_f16_neon(ptr: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn norm_l2_f16_lasx(ptr: *const f16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn norm_l2_f16_lsx(ptr: *const f16, len: u32) -> f32;

            #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
            pub fn norm_l2_bf16_avx512(ptr: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "x86_64")]
            pub fn norm_l2_bf16_avx2(ptr: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "aarch64")]
            pub fn norm_l2_bf16_neon(ptr: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn norm_l2_bf16_lasx(ptr: *const bf16, len: u32) -> f32;
            #[cfg(target_arch = "loongarch64")]
            pub fn norm_l2_bf16_lsx(ptr: *const bf16, len: u32) -> f32;
        }
    }

    half_c_kernels! {
        fn (vector: &[f16]) -> f32 => (vector.as_ptr(), vector.len() as u32);
        #[cfg(all(kernel_support = "avx512_f16", target_arch = "x86_64"))]
        NORM_L2_F16_AVX512: NormKernel<f16> = norm_l2_f16_avx512("avx512fp16");
        #[cfg(target_arch = "aarch64")]
        NORM_L2_F16_NEON: NormKernel<f16> = norm_l2_f16_neon("neon", "fp16");
        #[cfg(target_arch = "loongarch64")]
        NORM_L2_F16_LASX: NormKernel<f16> = norm_l2_f16_lasx("lasx");
        #[cfg(target_arch = "loongarch64")]
        NORM_L2_F16_LSX: NormKernel<f16> = norm_l2_f16_lsx("lsx");
    }

    half_c_kernels! {
        fn (vector: &[bf16]) -> f32 => (vector.as_ptr(), vector.len() as u32);
        #[cfg(all(kernel_support = "avx512_bf16", target_arch = "x86_64"))]
        NORM_L2_BF16_AVX512: NormKernel<bf16> = norm_l2_bf16_avx512("avx512fp16", "avx512bf16");
        #[cfg(target_arch = "x86_64")]
        NORM_L2_BF16_AVX2: NormKernel<bf16> = norm_l2_bf16_avx2("avx2", "fma", "f16c", "bmi1", "bmi2");
        #[cfg(target_arch = "aarch64")]
        NORM_L2_BF16_NEON: NormKernel<bf16> = norm_l2_bf16_neon("neon", "fp16");
        #[cfg(target_arch = "loongarch64")]
        NORM_L2_BF16_LASX: NormKernel<bf16> = norm_l2_bf16_lasx("lasx");
        #[cfg(target_arch = "loongarch64")]
        NORM_L2_BF16_LSX: NormKernel<bf16> = norm_l2_bf16_lsx("lsx");
    }

    // Each candidate must require what build.rs compiled its object for.
    #[cfg(target_arch = "x86_64")]
    const _: () = {
        use crate::distance::half_c_objects::{HASWELL, same_features};
        assert!(same_features(NORM_L2_BF16_AVX2.features(), HASWELL));
    };
    #[cfg(all(target_arch = "x86_64", kernel_support = "avx512_f16"))]
    const _: () = {
        use crate::distance::half_c_objects::{SAPPHIRE_RAPIDS_F16, same_features};
        assert!(same_features(
            NORM_L2_F16_AVX512.features(),
            SAPPHIRE_RAPIDS_F16
        ));
    };
    #[cfg(all(target_arch = "x86_64", kernel_support = "avx512_bf16"))]
    const _: () = {
        use crate::distance::half_c_objects::{SAPPHIRE_RAPIDS_BF16, same_features};
        assert!(same_features(
            NORM_L2_BF16_AVX512.features(),
            SAPPHIRE_RAPIDS_BF16
        ));
    };
    #[cfg(target_arch = "aarch64")]
    const _: () = {
        use crate::distance::half_c_objects::{ARMV8_2_FP16, same_features};
        assert!(same_features(NORM_L2_F16_NEON.features(), ARMV8_2_FP16));
        assert!(same_features(NORM_L2_BF16_NEON.features(), ARMV8_2_FP16));
    };
    #[cfg(target_arch = "loongarch64")]
    const _: () = {
        use crate::distance::half_c_objects::{LASX, LSX, same_features};
        assert!(same_features(NORM_L2_F16_LASX.features(), LASX));
        assert!(same_features(NORM_L2_BF16_LASX.features(), LASX));
        assert!(same_features(NORM_L2_F16_LSX.features(), LSX));
        assert!(same_features(NORM_L2_BF16_LSX.features(), LSX));
    };
}

impl Normalize for f32 {
    #[inline]
    fn norm_l2(vector: &[Self]) -> f32 {
        NORM_L2_F32.get().call(vector)
    }
}

lance_core::dispatch! {
    static NORM_L2_F32: Dispatch<NormKernel<f32>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::NORM_L2_F32_AVX512,
                x86::NORM_L2_F32_AVX_FMA,
                x86::NORM_L2_F32_AVX,
                NORM_L2_F32_SCALAR,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[NORM_L2_F32_SCALAR]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(NORM_L2_F32_SCALAR: NormKernel<f32>)]
    /// Portable L2 norm for f32, relying on LLVM to auto-vectorize it. The
    /// `LANES = 16` chunking matches the explicit-SIMD kernels.
    #[inline]
    fn norm_l2_f32_scalar(vector: &[f32]) -> f32 {
        norm_l2_impl::<f32, f32, 16>(vector)
    }
}

impl Normalize for f64 {
    #[inline]
    fn norm_l2(vector: &[Self]) -> f32 {
        NORM_L2_F64.get().call(vector)
    }
}

/// L2 norm for f64, using the best kernel the host supports.
#[deprecated(note = "use norm_l2, which selects the same kernel")]
#[inline]
pub fn norm_l2_f64_simd(vector: &[f64]) -> f32 {
    f64::norm_l2(vector)
}

lance_core::dispatch! {
    static NORM_L2_F64: Dispatch<NormKernel<f64>> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[
                x86::NORM_L2_F64_AVX512,
                x86::NORM_L2_F64_AVX_FMA,
                x86::NORM_L2_F64_AVX,
                NORM_L2_F64_PORTABLE,
            ]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[NORM_L2_F64_PORTABLE]
        }
    };
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(NORM_L2_F64_PORTABLE: NormKernel<f64>)]
    /// The x86_64 fallback below AVX, and the only kernel elsewhere. On
    /// x86_64 `simd::f64` requires AVX, so this body is plain Rust there;
    /// elsewhere `simd::f64` is backed by the baseline NEON or LSX. As in
    /// `COSINE_F64_PORTABLE`, `_PORTABLE` marks a per-architecture body, while
    /// `NORM_L2_F32_SCALAR` is plain Rust everywhere.
    #[inline]
    fn norm_l2_f64_portable(vector: &[f64]) -> f32 {
        #[cfg(target_arch = "x86_64")]
        {
            vector.iter().map(|v| v * v).sum::<f64>().sqrt() as f32
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            use crate::simd::f64::{f64x4, f64x8};
            use crate::simd::{FloatSimd, SIMD};

            let dim = vector.len();
            let unrolled_len = dim / 8 * 8;

            let mut acc8 = f64x8::zeros();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds.
                let v = unsafe { f64x8::load_unaligned(vector.as_ptr().add(i)) };
                acc8.multiply_add(v, v);
            }

            let aligned_len = dim / 4 * 4;
            let mut acc4 = f64x4::zeros();
            for i in (unrolled_len..aligned_len).step_by(4) {
                // SAFETY: `i + 4 <= dim`, which is in bounds.
                let v = unsafe { f64x4::load_unaligned(vector.as_ptr().add(i)) };
                acc4.multiply_add(v, v);
            }

            let tail: f64 = vector[aligned_len..].iter().map(|&v| v * v).sum();
            (acc8.reduce_sum() + acc4.reduce_sum() + tail).sqrt() as f32
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::x86_64::*;

    use half::f16;

    use super::NormKernel;
    use crate::simd::f64::{f64x4, f64x8};
    use crate::simd::x86::{hsum256_ps, load_f16x8};
    use crate::simd::{FloatSimd, SIMD};

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) NORM_L2_F64_AVX512: NormKernel<f64>)]
        /// 8-wide `__m512d` with `vfmadd231pd` per iteration.
        #[inline]
        pub(super) fn norm_l2_f64_avx512(vector: &[f64]) -> f32 {
            let dim = vector.len();
            let unrolled_len = dim / 8 * 8;

            let mut acc = _mm512_setzero_pd();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds.
                let v = unsafe { _mm512_loadu_pd(vector.as_ptr().add(i)) };
                acc = _mm512_fmadd_pd(v, v, acc);
            }

            let tail: f64 = vector[unrolled_len..].iter().map(|&v| v * v).sum();
            (_mm512_reduce_add_pd(acc) + tail).sqrt() as f32
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) NORM_L2_F64_AVX_FMA: NormKernel<f64>)]
        /// Covers both AVX+FMA and AVX2 hosts (body uses no AVX2-specific intrinsics).
        #[inline]
        pub(super) fn norm_l2_f64_avx_fma(vector: &[f64]) -> f32 {
            let dim = vector.len();
            let unrolled_len = dim / 8 * 8;

            let mut acc8 = f64x8::zeros();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds.
                let v = unsafe { f64x8::load_unaligned(vector.as_ptr().add(i)) };
                acc8.multiply_add(v, v);
            }

            let aligned_len = dim / 4 * 4;
            let mut acc4 = f64x4::zeros();
            for i in (unrolled_len..aligned_len).step_by(4) {
                // SAFETY: `i + 4 <= dim`, which is in bounds.
                let v = unsafe { f64x4::load_unaligned(vector.as_ptr().add(i)) };
                acc4.multiply_add(v, v);
            }

            let tail: f64 = vector[aligned_len..].iter().map(|&v| v * v).sum();
            (acc8.reduce_sum() + acc4.reduce_sum() + tail).sqrt() as f32
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) NORM_L2_F64_AVX: NormKernel<f64>)]
        /// AVX-only path (no FMA): `_mm256_mul_pd` + `_mm256_add_pd` per iteration for Sandy/Ivy Bridge.
        #[inline]
        pub(super) fn norm_l2_f64_avx(vector: &[f64]) -> f32 {
            let dim = vector.len();
            let unrolled_len = dim / 4 * 4;

            let mut acc = _mm256_setzero_pd();
            for i in (0..unrolled_len).step_by(4) {
                // SAFETY: `i + 4 <= dim`, which is in bounds.
                let v = unsafe { _mm256_loadu_pd(vector.as_ptr().add(i)) };
                acc = _mm256_add_pd(acc, _mm256_mul_pd(v, v));
            }

            // Horizontal sum of __m256d -> f64. Two pairwise adds across lanes.
            let lo = _mm256_castpd256_pd128(acc);
            let hi = _mm256_extractf128_pd(acc, 1);
            let sum128 = _mm_add_pd(lo, hi);
            let sum64 = _mm_add_pd(sum128, _mm_unpackhi_pd(sum128, sum128));
            let acc_sum = _mm_cvtsd_f64(sum64);

            let tail: f64 = vector[unrolled_len..].iter().map(|&v| v * v).sum();
            (acc_sum + tail).sqrt() as f32
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx512f")]
        #[candidate(pub(super) NORM_L2_F32_AVX512: NormKernel<f32>)]
        /// 16-wide `__m512` with `vfmadd231ps` per iteration.
        #[inline]
        pub(super) fn norm_l2_f32_avx512(vector: &[f32]) -> f32 {
            let dim = vector.len();
            let unrolled_len = dim / 16 * 16;

            let mut acc = _mm512_setzero_ps();
            for i in (0..unrolled_len).step_by(16) {
                // SAFETY: `i + 16 <= dim`, which is in bounds.
                let v = unsafe { _mm512_loadu_ps(vector.as_ptr().add(i)) };
                acc = _mm512_fmadd_ps(v, v, acc);
            }

            let tail: f32 = vector[unrolled_len..].iter().map(|&v| v * v).sum();
            (_mm512_reduce_add_ps(acc) + tail).sqrt()
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma")]
        #[candidate(pub(super) NORM_L2_F32_AVX_FMA: NormKernel<f32>)]
        /// Covers both AVX+FMA and AVX2 hosts (body uses no AVX2-specific intrinsics).
        #[inline]
        pub(super) fn norm_l2_f32_avx_fma(vector: &[f32]) -> f32 {
            let dim = vector.len();
            let unrolled_len = dim / 8 * 8;

            let mut acc = _mm256_setzero_ps();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds.
                let v = unsafe { _mm256_loadu_ps(vector.as_ptr().add(i)) };
                acc = _mm256_fmadd_ps(v, v, acc);
            }

            let tail: f32 = vector[unrolled_len..].iter().map(|&v| v * v).sum();
            // SAFETY: AVX is enabled for this function.
            (unsafe { hsum256_ps(acc) } + tail).sqrt()
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx")]
        #[candidate(pub(super) NORM_L2_F32_AVX: NormKernel<f32>)]
        /// AVX-only path (no FMA): `_mm256_mul_ps` + `_mm256_add_ps` per iteration for Sandy/Ivy Bridge.
        #[inline]
        pub(super) fn norm_l2_f32_avx(vector: &[f32]) -> f32 {
            let dim = vector.len();
            let unrolled_len = dim / 8 * 8;

            let mut acc = _mm256_setzero_ps();
            for i in (0..unrolled_len).step_by(8) {
                // SAFETY: `i + 8 <= dim`, which is in bounds.
                let v = unsafe { _mm256_loadu_ps(vector.as_ptr().add(i)) };
                acc = _mm256_add_ps(acc, _mm256_mul_ps(v, v));
            }

            let tail: f32 = vector[unrolled_len..].iter().map(|&v| v * v).sum();
            // SAFETY: AVX is enabled for this function.
            (unsafe { hsum256_ps(acc) } + tail).sqrt()
        }
    }

    lance_core::target_kernel! {
        #[target_features("avx", "fma", "f16c")]
        #[candidate(pub(super) NORM_L2_F16_F16C: NormKernel<f16>)]
        /// F16C + FMA f16 L2 norm with 4×-unrolled 256-element two-level `f64`
        /// block accumulation (<= 8 FMAs/lane per block, `< 1e-6` rel error).
        #[inline]
        pub(super) fn norm_l2_f16_f16c(vector: &[f16]) -> f32 {
            let (dim, ptr) = (vector.len(), vector.as_ptr());
            // SAFETY: AVX, FMA, and F16C are enabled; all loads are bounded by `dim`.
            unsafe {
                if matches!(dim, 8 | 16 | 32) {
                    macro_rules! sq {
                        ($o:expr) => {{
                            let v = load_f16x8(ptr.add($o));
                            _mm256_mul_ps(v, v)
                        }};
                    }
                    let sum = match dim {
                        8 => sq!(0),
                        16 => _mm256_add_ps(sq!(0), sq!(8)),
                        _ => _mm256_add_ps(_mm256_add_ps(sq!(0), sq!(16)), _mm256_add_ps(sq!(8), sq!(24))),
                    };
                    return hsum256_ps(sum).sqrt();
                }
                let (mut total, vec_end, mut i) = (0.0f64, dim & !31, 0);
                while i < vec_end {
                    let block_end = (i + 256).min(vec_end);
                    let mut a = [_mm256_setzero_ps(); 4];
                    while i < block_end {
                        for (u, slot) in a.iter_mut().enumerate() {
                            let v = load_f16x8(ptr.add(i + u * 8));
                            *slot = _mm256_fmadd_ps(v, v, *slot);
                        }
                        i += 32;
                    }
                    total += hsum256_ps(_mm256_add_ps(_mm256_add_ps(a[0], a[1]), _mm256_add_ps(a[2], a[3]))) as f64;
                }
                if i + 8 <= dim {
                    let mut rem = _mm256_setzero_ps();
                    while i + 8 <= dim {
                        let v = load_f16x8(ptr.add(i));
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

/// NOTE: this is only pub for benchmarking purposes
#[inline]
pub fn norm_l2_impl<
    T: AsPrimitive<Output>,
    Output: Float + Sum + 'static + AddAssign,
    const LANES: usize,
>(
    vector: &[T],
) -> Output {
    let (chunks, remainder) = vector.as_chunks::<LANES>();
    let sum = if remainder.is_empty() {
        Output::zero()
    } else {
        remainder.iter().map(|&v| v.as_().powi(2)).sum::<Output>()
    };
    let mut sums = [Output::zero(); LANES];
    for chunk in chunks {
        for i in 0..LANES {
            sums[i] += chunk[i].as_().powi(2);
        }
    }
    (sum + sums.iter().copied().sum::<Output>()).sqrt()
}

/// Normalize a vector.
///
/// The parameters must be cache line aligned. For example, from
/// Arrow Arrays, i.e., Float32Array
#[inline]
pub fn norm_l2<T: Normalize>(vector: &[T]) -> f32 {
    T::norm_l2(vector)
}

/// L2 norm of every vector in a [FixedSizeListArray], Returns one norm per row.
pub fn norm_l2_fsl(fsl: &FixedSizeListArray) -> crate::Result<Float32Array> {
    dispatch(Operation::Norm(Norm::L2), None, fsl).map(Float32Array::from)
}

/// Squared L2 norm of every vector in a [`FixedSizeListArray`].
///
/// Supports Float16/Float32/Float64 and rejects zero dimensions. Each square is
/// accumulated in `f32` (or wider) rather than the element type, avoiding f16
/// overflow and underflow. Like [`norm_l2_fsl`], reads the values of null rows.
///
/// ```
/// use arrow_array::{FixedSizeListArray, types::Float32Type};
/// use lance_linalg::distance::try_norm_squared_fsl;
/// let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
///     [Some(vec![Some(3.0), Some(4.0)])], 2);
/// assert_eq!(try_norm_squared_fsl(&vectors)?, vec![25.0]);
/// # Ok::<(), arrow_schema::ArrowError>(())
/// ```
pub fn try_norm_squared_fsl(fsl: &FixedSizeListArray) -> crate::Result<Vec<f32>> {
    dispatch(Operation::Norm(Norm::Squared), None, fsl)
}

/// Squared L2 norms through the legacy infallible API.
///
/// # Panics
/// Panics for unsupported element types or zero dimensions. Use
/// [`try_norm_squared_fsl`] to receive an error instead.
#[deprecated(note = "Use try_norm_squared_fsl")]
pub fn norm_squared_fsl(fsl: &FixedSizeListArray) -> Vec<f32> {
    // Retain the public signature while callers migrate to the fallible API.
    try_norm_squared_fsl(fsl)
        .expect("squared L2 norms require float vectors with positive dimension")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{
        arbitrary_bf16, arbitrary_f16, arbitrary_f32, arbitrary_f64, dimension_shard,
        run_vector_proptest,
    };
    use arrow_array::{Float16Array, Float64Array, UInt8Array};
    use arrow_schema::{ArrowError, DataType};
    use lance_arrow::FixedSizeListArrayExt;
    use lance_core::utils::cpu::Dispatch;
    use num_traits::ToPrimitive;
    use proptest::prelude::*;
    use std::sync::Arc;

    /// Reference implementation of L2 norm.
    fn norm_l2_reference(data: &[f64]) -> f32 {
        data.iter().map(|v| *v * *v).sum::<f64>().sqrt() as f32
    }

    fn do_norm_l2_test<T: Normalize + ToPrimitive>(
        data: &[T],
    ) -> std::result::Result<(), TestCaseError> {
        let f64_data = data
            .iter()
            .map(|v| v.to_f64().unwrap())
            .collect::<Vec<f64>>();

        let result = norm_l2(data);
        let reference = norm_l2_reference(&f64_data);

        prop_assert!(approx::relative_eq!(result, reference, max_relative = 1e-6));
        Ok(())
    }

    #[rstest::rstest]
    fn test_l2_norm_f32(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_proptest(arbitrary_f32, dimension_shard(shard), |data| {
            do_norm_l2_test(&data)
        });
    }

    #[rstest::rstest]
    fn test_l2_norm_f64(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_proptest(arbitrary_f64, dimension_shard(shard), |data| {
            do_norm_l2_test(&data)
        });
    }

    /// Every host-supported f32 kernel must agree with an f64 reference.
    /// Prefixes of length 0 to 3 are all tail.
    #[rstest::rstest]
    fn test_norm_l2_f32_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_proptest(arbitrary_f32, dimension_shard(shard), |data| {
            for data in [0, 1, 2, 3, data.len()].map(|dim| &data[..dim]) {
                let want = norm_l2_reference(&data.iter().map(|&v| v as f64).collect::<Vec<_>>());
                for candidate in NORM_L2_F32.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    let got = kernel.call(data);
                    prop_assert!(
                        approx::relative_eq!(got, want, max_relative = 1e-3),
                        "{} at dim {}: {got} != {want}",
                        candidate.name(),
                        data.len()
                    );
                }
            }
            Ok(())
        });
    }

    /// Every host-supported f64 kernel must agree with an f64 reference.
    /// Prefixes of length 0 to 3 are all tail.
    #[rstest::rstest]
    fn test_norm_l2_f64_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_proptest(arbitrary_f64, dimension_shard(shard), |data| {
            for data in [0, 1, 2, 3, data.len()].map(|dim| &data[..dim]) {
                let want = norm_l2_reference(data);
                for candidate in NORM_L2_F64.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    let got = kernel.call(data);
                    prop_assert!(
                        approx::relative_eq!(got, want, max_relative = 1e-6),
                        "{} at dim {}: {got} != {want}",
                        candidate.name(),
                        data.len()
                    );
                }
            }
            Ok(())
        });
    }

    /// Every host-supported half-precision kernel must agree with an f64
    /// reference.
    fn check_half_norm_l2_kernels<T: ToPrimitive>(
        dispatch: &Dispatch<NormKernel<T>>,
        data: &[T],
    ) -> std::result::Result<(), TestCaseError> {
        let data_f64 = data.iter().map(|v| v.to_f64().unwrap()).collect::<Vec<_>>();
        let want = norm_l2_reference(&data_f64);
        for candidate in dispatch.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let got = kernel.call(data);
            prop_assert!(
                approx::relative_eq!(got, want, max_relative = 1e-6),
                "{} at dim {}: {got} != {want}",
                candidate.name(),
                data.len()
            );
        }
        Ok(())
    }

    #[rstest::rstest]
    fn test_norm_l2_f16_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_proptest(arbitrary_f16, dimension_shard(shard), |data| {
            check_half_norm_l2_kernels(&NORM_L2_F16, &data)
        });
    }

    #[rstest::rstest]
    fn test_norm_l2_bf16_kernels_match_reference(
        #[values(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15)] shard: usize,
    ) {
        run_vector_proptest(arbitrary_bf16, dimension_shard(shard), |data| {
            check_half_norm_l2_kernels(&NORM_L2_BF16, &data)
        });
    }

    proptest::proptest! {
        #[test]
        fn test_l2_norm_f16(data in prop::collection::vec(arbitrary_f16(), 4..4048)) {
            do_norm_l2_test(&data)?;
        }

        #[test]
        fn test_l2_norm_bf16(data in prop::collection::vec(arbitrary_bf16(), 4..4048)){
            do_norm_l2_test(&data)?;
        }
    }

    #[test]
    fn test_norm_l2_fsl_f32() {
        let values = Float32Array::from(vec![3.0, 4.0, 6.0, 8.0]);
        let fsl = FixedSizeListArray::try_new_from_values(values, 2).unwrap();

        let norms = norm_l2_fsl(&fsl).unwrap();
        assert_eq!(norms.len(), 2);
        assert!(approx::relative_eq!(
            norms.value(0),
            5.0,
            max_relative = 1e-6
        ));
        assert!(approx::relative_eq!(
            norms.value(1),
            10.0,
            max_relative = 1e-6
        ));
    }

    #[test]
    fn test_norm_l2_fsl_f16_and_f64_match_norm_l2() {
        // The FSL helper must agree with the per-vector `norm_l2` kernel for
        // every supported value type, since callers cache these norms and feed
        // them to `cosine_with_norms`.
        let f16_vals: Vec<f16> = [3.0f32, 4.0, 6.0, 8.0]
            .iter()
            .map(|&v| f16::from_f32(v))
            .collect();
        let f16_fsl =
            FixedSizeListArray::try_new_from_values(Float16Array::from(f16_vals), 2).unwrap();
        let f16_norms = norm_l2_fsl(&f16_fsl).unwrap();
        assert_eq!(
            f16_norms.value(0),
            norm_l2(&[f16::from_f32(3.0), f16::from_f32(4.0)])
        );
        assert_eq!(
            f16_norms.value(1),
            norm_l2(&[f16::from_f32(6.0), f16::from_f32(8.0)])
        );

        let f64_fsl = FixedSizeListArray::try_new_from_values(
            Float64Array::from(vec![3.0, 4.0, 6.0, 8.0]),
            2,
        )
        .unwrap();
        let f64_norms = norm_l2_fsl(&f64_fsl).unwrap();
        assert_eq!(f64_norms.value(0), norm_l2(&[3.0f64, 4.0]));
        assert_eq!(f64_norms.value(1), norm_l2(&[6.0f64, 8.0]));
    }

    #[test]
    fn test_norm_l2_fsl_rejects_unsupported_value_type() {
        let fsl = FixedSizeListArray::try_new_from_values(UInt8Array::from(vec![1u8, 2, 3, 4]), 2)
            .unwrap();
        let err = norm_l2_fsl(&fsl).unwrap_err().to_string();
        assert!(
            err.contains("unsupported vector element type UInt8"),
            "got: {err}"
        );
    }

    /// `norm_squared_fsl` must accumulate in a type wider than the element type.
    /// `f16 * f16` rounds each square back to `f16`, which saturates to `inf` at
    /// `|x| >= 256` and to zero at `|x| <= 1.726e-4`.
    #[test]
    fn test_norm_squared_fsl_f16_accumulates_wide() {
        use arrow_array::Float16Array;
        use arrow_schema::Field;
        use std::sync::Arc;

        // dim 2: row 0 overflows at the square, row 1 underflows at the square.
        let raw = [256.0f32, 0.0, 1e-4, 1e-4];
        let values = Float16Array::from_iter_values(raw.map(f16::from_f32));
        let field = Arc::new(Field::new("item", DataType::Float16, true));
        let fsl = FixedSizeListArray::try_new(field, 2, Arc::new(values), None).unwrap();

        let got = try_norm_squared_fsl(&fsl).unwrap();
        // Independent reference: square and sum the same f16 inputs in f64.
        let expected = raw
            .chunks(2)
            .map(|c| {
                c.iter()
                    .map(|&x| {
                        let x = f16::from_f32(x).to_f64();
                        x * x
                    })
                    .sum::<f64>()
            })
            .collect::<Vec<_>>();

        for (row, (&got, &want)) in got.iter().zip(expected.iter()).enumerate() {
            assert!(
                approx::relative_eq!(got as f64, want, max_relative = 1e-3),
                "row {row}: got {got}, want {want}"
            );
        }
    }
    #[rstest::rstest]
    #[case::f16(DataType::Float16)]
    #[case::f32(DataType::Float32)]
    #[case::f64(DataType::Float64)]
    #[case::i8(DataType::Int8)]
    #[case::u8(DataType::UInt8)]
    #[case::i32(DataType::Int32)]
    fn test_arrow_norm_support_and_dimension(#[case] dtype: DataType) {
        let values = super::super::tests::arrow_values(&dtype, vec![99, 99, 3, 4, 5, 12]);
        let vectors = FixedSizeListArray::try_new_from_values(values, 2)
            .unwrap()
            .slice(1, 2);
        let supported = matches!(
            dtype,
            DataType::Float16 | DataType::Float32 | DataType::Float64
        );
        let norms = norm_l2_fsl(&vectors);
        let squared = try_norm_squared_fsl(&vectors);
        if supported {
            assert_eq!(norms.unwrap().values(), &[5.0, 13.0]);
            assert_eq!(squared.unwrap(), vec![25.0, 169.0]);
        } else {
            for error in [norms.unwrap_err(), squared.unwrap_err()] {
                assert!(
                    matches!(&error, ArrowError::InvalidArgumentError(message)
                    if message.contains("unsupported vector element type") && message.contains(&dtype.to_string())),
                    "{error}"
                );
            }
        }
        let zero_dim = FixedSizeListArray::try_new_with_length(
            Arc::new(arrow_schema::Field::new("item", dtype.clone(), true)),
            0,
            super::super::tests::arrow_values(&dtype, vec![]),
            None,
            1,
        )
        .unwrap();
        for error in [
            norm_l2_fsl(&zero_dim).unwrap_err(),
            try_norm_squared_fsl(&zero_dim).unwrap_err(),
        ] {
            assert!(
                matches!(&error, ArrowError::InvalidArgumentError(message)
                if message.contains(if supported {"dimension 0"} else {"unsupported vector element type"})),
                "{error}"
            );
        }
    }
}

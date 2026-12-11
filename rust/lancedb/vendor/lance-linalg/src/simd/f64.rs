// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! `f64x4` and `f64x8` SIMD types for f64 distance computations.

use std::fmt::Formatter;

#[cfg(target_arch = "aarch64")]
use std::arch::aarch64::*;
#[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
use std::arch::loongarch64::*;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;
#[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
use std::mem::transmute;
use std::ops::{Add, AddAssign, Mul, Sub, SubAssign};

use super::{FloatSimd, SIMD};

#[cfg(target_arch = "x86_64")]
fn min_lane_x86(lhs: f64, rhs: f64) -> f64 {
    if lhs < rhs { lhs } else { rhs }
}

#[cfg(target_arch = "x86_64")]
fn reduce_min_x4_x86(values: [f64; 4]) -> f64 {
    min_lane_x86(
        min_lane_x86(values[0], values[2]),
        min_lane_x86(values[1], values[3]),
    )
}

#[cfg(target_arch = "x86_64")]
fn reduce_min_x8_x86(values: [f64; 8]) -> f64 {
    let paired = std::array::from_fn(|i| min_lane_x86(values[i], values[i + 4]));
    reduce_min_x4_x86(paired)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
#[inline]
unsafe fn reduce_sum_x4_avx(value: f64x4) -> f64 {
    let sum = _mm256_hadd_pd(value.0, value.0);
    let lo = _mm256_castpd256_pd128(sum);
    let hi = _mm256_extractf128_pd(sum, 1);
    let result = _mm_add_pd(lo, hi);
    _mm_cvtsd_f64(result)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
#[inline]
unsafe fn reduce_sum_x8_avx(value: f64x8) -> f64 {
    let sum = _mm256_add_pd(value.0, value.1);
    let hi = _mm256_permute2f128_pd(sum, sum, 1);
    let sum = _mm256_add_pd(sum, hi);
    let sum = _mm256_hadd_pd(sum, sum);
    _mm256_cvtsd_f64(sum)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
#[inline]
unsafe fn reduce_min_x4_avx(value: f64x4) -> f64 {
    let hi = _mm256_permute2f128_pd(value.0, value.0, 1);
    let min = _mm256_min_pd(value.0, hi);
    let shuffled = _mm256_permute_pd(min, 0b0101);
    let min = _mm256_min_pd(min, shuffled);
    _mm256_cvtsd_f64(min)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
#[inline]
unsafe fn reduce_min_x8_avx(value: f64x8) -> f64 {
    let min = _mm256_min_pd(value.0, value.1);
    let hi = _mm256_permute2f128_pd(min, min, 1);
    let min = _mm256_min_pd(min, hi);
    let shuffled = _mm256_permute_pd(min, 0b0101);
    let min = _mm256_min_pd(min, shuffled);
    _mm256_cvtsd_f64(min)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
#[inline]
unsafe fn multiply_add_x4_avx_fma(acc: &mut f64x4, a: f64x4, b: f64x4) {
    acc.0 = _mm256_fmadd_pd(a.0, b.0, acc.0);
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
#[inline]
unsafe fn multiply_add_x8_avx_fma(acc: &mut f64x8, a: f64x8, b: f64x8) {
    acc.0 = _mm256_fmadd_pd(a.0, b.0, acc.0);
    acc.1 = _mm256_fmadd_pd(a.1, b.1, acc.1);
}

/// 4 of 64-bit `f64` values. Uses 256-bit SIMD if possible.
#[allow(non_camel_case_types)]
#[cfg(target_arch = "x86_64")]
#[derive(Clone, Copy)]
pub struct f64x4(std::arch::x86_64::__m256d);

#[allow(non_camel_case_types)]
#[cfg(target_arch = "aarch64")]
#[derive(Clone, Copy)]
pub struct f64x4(float64x2x2_t);

#[allow(non_camel_case_types)]
#[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
#[derive(Clone, Copy)]
pub struct f64x4(v4f64);

#[allow(non_camel_case_types)]
#[cfg(simd_fallback)]
#[derive(Clone, Copy)]
pub struct f64x4([f64; 4]);

impl std::fmt::Debug for f64x4 {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut arr = [0.0_f64; 4];
        // SAFETY: `arr` has 4 elements, exactly matching this store; the active backend satisfies
        // its own target-feature requirements.
        unsafe {
            self.store_unaligned(arr.as_mut_ptr());
        }
        write!(f, "f64x4({:?})", arr)
    }
}

impl From<&[f64]> for f64x4 {
    /// Loads the first 4 values from `value`.
    ///
    /// # Panics
    ///
    /// Panics if `value` contains fewer than 4 values.
    fn from(value: &[f64]) -> Self {
        assert!(
            value.len() >= 4,
            "f64x4 requires at least 4 values, got {}",
            value.len()
        );
        // SAFETY: The assertion above proves that `value` contains at least 4 elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl<'a> From<&'a [f64; 4]> for f64x4 {
    fn from(value: &'a [f64; 4]) -> Self {
        // SAFETY: `value` is an array of exactly 4 initialized elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl SIMD<f64, 4> for f64x4 {
    fn splat(val: f64) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_set1_pd(val)) }
        } else {
            Self::from(&[val; 4])
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float64x2x2_t(vdupq_n_f64(val), vdupq_n_f64(val)))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(transmute(lasx_xvreplgr2vr_d(transmute(val))))
        }
        #[cfg(simd_fallback)]
        {
            Self([val; 4])
        }
    }

    fn zeros() -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_setzero_pd()) }
        } else {
            Self::splat(0.0)
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self::splat(0.0)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            Self::splat(0.0)
        }
        #[cfg(simd_fallback)]
        {
            Self::splat(0.0)
        }
    }

    #[inline]
    unsafe fn load(ptr: *const f64) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees vector alignment and 4 readable elements at `ptr`; this
        // plain-data read requires no additional CPU features.
        unsafe {
            Self(ptr.cast::<__m256d>().read())
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self::load_unaligned(ptr)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            Self(transmute(lasx_xvld::<0>(transmute(ptr))))
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees an aligned pointer readable for 4 elements, which also
            // satisfies the unaligned fallback load.
            unsafe { Self::load_unaligned(ptr) }
        }
    }

    #[inline]
    unsafe fn load_unaligned(ptr: *const f64) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 4 readable elements at `ptr`; this plain-data read permits
        // unaligned addresses.
        unsafe {
            // Treat the register as plain data so this load remains valid on
            // pre-AVX hosts. LLVM still lowers this to an AVX move when AVX is
            // enabled for the caller.
            Self(ptr.cast::<__m256d>().read_unaligned())
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self(vld1q_f64_x2(ptr))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            Self(transmute(lasx_xvld::<0>(transmute(ptr))))
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees that `ptr` is readable for 4 elements; `read_unaligned`
            // requires no alignment.
            unsafe { Self(std::ptr::read_unaligned(ptr as *const [f64; 4])) }
        }
    }

    unsafe fn store(&self, ptr: *mut f64) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees vector alignment and 4 writable elements at `ptr`; this
        // plain-data write requires no additional CPU features.
        unsafe {
            ptr.cast::<__m256d>().write(self.0);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is aligned and writable for 4 elements; NEON is
        // part of the aarch64 baseline.
        unsafe {
            vst1q_f64_x2(ptr, self.0);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            lasx_xvst::<0>(transmute(self.0), transmute(ptr));
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees an aligned pointer writable for 4 elements, which also
            // satisfies the unaligned fallback store.
            unsafe { self.store_unaligned(ptr) }
        }
    }

    unsafe fn store_unaligned(&self, ptr: *mut f64) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 4 writable elements at `ptr`; this plain-data write permits
        // unaligned addresses.
        unsafe {
            ptr.cast::<__m256d>().write_unaligned(self.0);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is writable for 4 elements; NEON stores permit
        // unaligned addresses.
        unsafe {
            vst1q_f64_x2(ptr, self.0);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            lasx_xvst::<0>(transmute(self.0), transmute(ptr));
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees that `ptr` is writable for 4 elements;
            // `write_unaligned` requires no alignment.
            unsafe { std::ptr::write_unaligned(ptr as *mut [f64; 4], self.0) }
        }
    }

    #[inline]
    fn reduce_sum(&self) -> f64 {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { reduce_sum_x4_avx(*self) }
        } else {
            self.as_array().iter().sum()
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            let sum = vaddq_f64(self.0.0, self.0.1);
            vaddvq_f64(sum)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            self.as_array().iter().sum()
        }
        #[cfg(simd_fallback)]
        {
            self.0.iter().sum()
        }
    }

    fn reduce_min(&self) -> f64 {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { reduce_min_x4_avx(*self) }
        } else {
            reduce_min_x4_x86(self.as_array())
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            let m = vminq_f64(self.0.0, self.0.1);
            vminvq_f64(m)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            self.as_array()
                .iter()
                .copied()
                .fold(f64::INFINITY, f64::min)
        }
        #[cfg(simd_fallback)]
        {
            self.0.iter().copied().fold(f64::INFINITY, f64::min)
        }
    }

    fn min(&self, rhs: &Self) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_min_pd(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 4] = std::array::from_fn(|i| min_lane_x86(lhs[i], rhs[i]));
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float64x2x2_t(
                vminq_f64(self.0.0, rhs.0.0),
                vminq_f64(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfmin_d(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i].min(rhs.0[i])))
        }
    }

    fn find(&self, val: f64) -> Option<i32> {
        // SAFETY: The loop bound is 4, matching the fixed-size array returned by `as_array`.
        unsafe {
            for i in 0..4 {
                if self.as_array().get_unchecked(i) == &val {
                    return Some(i as i32);
                }
            }
        }
        None
    }
}

impl FloatSimd<f64, 4> for f64x4 {
    fn multiply_add(&mut self, a: Self, b: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") && is_x86_feature_detected!("fma") {
            // SAFETY: The runtime checks above prove AVX and FMA support, which are the helper's
            // only preconditions.
            unsafe { multiply_add_x4_avx_fma(self, a, b) }
        } else {
            let acc = self.as_array();
            let a = a.as_array();
            let b = b.as_array();
            let values: [f64; 4] = std::array::from_fn(|i| a[i].mul_add(b[i], acc[i]));
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vfmaq_f64(self.0.0, a.0.0, b.0.0);
            self.0.1 = vfmaq_f64(self.0.1, a.0.1, b.0.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfmadd_d(a.0, b.0, self.0);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..4 {
                self.0[i] = a.0[i].mul_add(b.0[i], self.0[i]);
            }
        }
    }
}

impl Add for f64x4 {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_add_pd(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 4] = std::array::from_fn(|i| lhs[i] + rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float64x2x2_t(
                vaddq_f64(self.0.0, rhs.0.0),
                vaddq_f64(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfadd_d(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] + rhs.0[i]))
        }
    }
}

impl AddAssign for f64x4 {
    #[inline]
    fn add_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { self.0 = _mm256_add_pd(self.0, rhs.0) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 4] = std::array::from_fn(|i| lhs[i] + rhs[i]);
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vaddq_f64(self.0.0, rhs.0.0);
            self.0.1 = vaddq_f64(self.0.1, rhs.0.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfadd_d(self.0, rhs.0);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..4 {
                self.0[i] += rhs.0[i];
            }
        }
    }
}

impl Sub for f64x4 {
    type Output = Self;

    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_sub_pd(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 4] = std::array::from_fn(|i| lhs[i] - rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float64x2x2_t(
                vsubq_f64(self.0.0, rhs.0.0),
                vsubq_f64(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfsub_d(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] - rhs.0[i]))
        }
    }
}

impl SubAssign for f64x4 {
    #[inline]
    fn sub_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { self.0 = _mm256_sub_pd(self.0, rhs.0) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 4] = std::array::from_fn(|i| lhs[i] - rhs[i]);
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vsubq_f64(self.0.0, rhs.0.0);
            self.0.1 = vsubq_f64(self.0.1, rhs.0.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfsub_d(self.0, rhs.0);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..4 {
                self.0[i] -= rhs.0[i];
            }
        }
    }
}

impl Mul for f64x4 {
    type Output = Self;

    #[inline]
    fn mul(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_mul_pd(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 4] = std::array::from_fn(|i| lhs[i] * rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float64x2x2_t(
                vmulq_f64(self.0.0, rhs.0.0),
                vmulq_f64(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfmul_d(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] * rhs.0[i]))
        }
    }
}

// ---------------------------------------------------------------------------
// f64x8: 8 × f64 values (512-bit SIMD or 2 × 256-bit)
// ---------------------------------------------------------------------------

/// 8 of 64-bit `f64` values. Stored as a pair of 256-bit AVX vectors on
/// x86_64. Originally there was a sibling AVX-512 variant gated on
/// `target_feature = "avx512f"`, but no project CI configuration enables
/// `+avx512f` globally, so the variant was dead code. Removed in the
/// runtime-SIMD-dispatch retrofit; `crate::distance::*` now selects a
/// per-tier `target_kernel!` candidate through a `Dispatch` list.
#[allow(non_camel_case_types)]
#[cfg(target_arch = "x86_64")]
#[derive(Clone, Copy)]
pub struct f64x8(__m256d, __m256d);

#[allow(non_camel_case_types)]
#[cfg(target_arch = "aarch64")]
#[derive(Clone, Copy)]
pub struct f64x8(float64x2x2_t, float64x2x2_t);

#[allow(non_camel_case_types)]
#[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
#[derive(Clone, Copy)]
pub struct f64x8(v4f64, v4f64);

#[allow(non_camel_case_types)]
#[cfg(simd_fallback)]
#[derive(Clone, Copy)]
pub struct f64x8([f64; 8]);

impl std::fmt::Debug for f64x8 {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut arr = [0.0_f64; 8];
        // SAFETY: `arr` has 8 elements, exactly matching this store; the active backend satisfies
        // its own target-feature requirements.
        unsafe {
            self.store_unaligned(arr.as_mut_ptr());
        }
        write!(f, "f64x8({:?})", arr)
    }
}

impl From<&[f64]> for f64x8 {
    /// Loads the first 8 values from `value`.
    ///
    /// # Panics
    ///
    /// Panics if `value` contains fewer than 8 values.
    fn from(value: &[f64]) -> Self {
        assert!(
            value.len() >= 8,
            "f64x8 requires at least 8 values, got {}",
            value.len()
        );
        // SAFETY: The assertion above proves that `value` contains at least 8 elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl<'a> From<&'a [f64; 8]> for f64x8 {
    fn from(value: &'a [f64; 8]) -> Self {
        // SAFETY: `value` is an array of exactly 8 initialized elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl SIMD<f64, 8> for f64x8 {
    #[inline]
    fn splat(val: f64) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_set1_pd(val), _mm256_set1_pd(val)) }
        } else {
            Self::from(&[val; 8])
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            let v = vdupq_n_f64(val);
            Self(float64x2x2_t(v, v), float64x2x2_t(v, v))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            let v = transmute(lasx_xvreplgr2vr_d(transmute(val)));
            Self(v, v)
        }
        #[cfg(simd_fallback)]
        {
            Self([val; 8])
        }
    }

    #[inline]
    fn zeros() -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_setzero_pd(), _mm256_setzero_pd()) }
        } else {
            Self::splat(0.0)
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self::splat(0.0)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            Self::splat(0.0)
        }
        #[cfg(simd_fallback)]
        {
            Self::splat(0.0)
        }
    }

    #[inline]
    unsafe fn load(ptr: *const f64) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees vector alignment and 8 readable elements at `ptr`; this
        // plain-data read requires no additional CPU features.
        unsafe {
            Self(
                ptr.cast::<__m256d>().read(),
                ptr.add(4).cast::<__m256d>().read(),
            )
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self::load_unaligned(ptr)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            Self(
                transmute(lasx_xvld::<0>(transmute(ptr))),
                transmute(lasx_xvld::<32>(transmute(ptr))),
            )
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees an aligned pointer readable for 8 elements, which also
            // satisfies the unaligned fallback load.
            unsafe { Self::load_unaligned(ptr) }
        }
    }

    #[inline]
    unsafe fn load_unaligned(ptr: *const f64) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 8 readable elements at `ptr`; this plain-data read permits
        // unaligned addresses.
        unsafe {
            // Treat the registers as plain data so this load remains valid on
            // pre-AVX hosts. LLVM still lowers these to AVX moves when AVX is
            // enabled for the caller.
            let ptr = ptr.cast::<__m256d>();
            Self(ptr.read_unaligned(), ptr.add(1).read_unaligned())
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is readable for 8 `f64` elements,
        // so both four-element NEON loads are in bounds. NEON is part of the aarch64
        // baseline, and these loads permit unaligned addresses.
        unsafe {
            Self(vld1q_f64_x2(ptr), vld1q_f64_x2(ptr.add(4)))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            Self(
                transmute(lasx_xvld::<0>(transmute(ptr))),
                transmute(lasx_xvld::<32>(transmute(ptr))),
            )
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees that `ptr` is readable for 8 elements; `read_unaligned`
            // requires no alignment.
            unsafe { Self(std::ptr::read_unaligned(ptr as *const [f64; 8])) }
        }
    }

    #[inline]
    unsafe fn store(&self, ptr: *mut f64) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees vector alignment and 8 writable elements at `ptr`; this
        // plain-data write requires no additional CPU features.
        unsafe {
            ptr.cast::<__m256d>().write(self.0);
            ptr.add(4).cast::<__m256d>().write(self.1);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is aligned and writable for 8 elements; NEON is
        // part of the aarch64 baseline.
        unsafe {
            vst1q_f64_x2(ptr, self.0);
            vst1q_f64_x2(ptr.add(4), self.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            lasx_xvst::<0>(transmute(self.0), transmute(ptr));
            lasx_xvst::<32>(transmute(self.1), transmute(ptr));
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees an aligned pointer writable for 8 elements, which also
            // satisfies the unaligned fallback store.
            unsafe { self.store_unaligned(ptr) }
        }
    }

    #[inline]
    unsafe fn store_unaligned(&self, ptr: *mut f64) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 8 writable elements at `ptr`; this plain-data write permits
        // unaligned addresses.
        unsafe {
            ptr.cast::<__m256d>().write_unaligned(self.0);
            ptr.add(4).cast::<__m256d>().write_unaligned(self.1);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is writable for 8 elements; NEON stores permit
        // unaligned addresses.
        unsafe {
            vst1q_f64_x2(ptr, self.0);
            vst1q_f64_x2(ptr.add(4), self.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            lasx_xvst::<0>(transmute(self.0), transmute(ptr));
            lasx_xvst::<32>(transmute(self.1), transmute(ptr));
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees that `ptr` is writable for 8 elements;
            // `write_unaligned` requires no alignment.
            unsafe { std::ptr::write_unaligned(ptr as *mut [f64; 8], self.0) }
        }
    }

    #[inline]
    fn reduce_sum(&self) -> f64 {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { reduce_sum_x8_avx(*self) }
        } else {
            self.as_array().iter().sum()
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            let sum0 = vaddq_f64(self.0.0, self.0.1);
            let sum1 = vaddq_f64(self.1.0, self.1.1);
            let sum = vaddq_f64(sum0, sum1);
            vaddvq_f64(sum)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            self.as_array().iter().sum()
        }
        #[cfg(simd_fallback)]
        {
            self.0.iter().sum()
        }
    }

    #[inline]
    fn reduce_min(&self) -> f64 {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { reduce_min_x8_avx(*self) }
        } else {
            reduce_min_x8_x86(self.as_array())
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            let m0 = vminq_f64(self.0.0, self.0.1);
            let m1 = vminq_f64(self.1.0, self.1.1);
            let m = vminq_f64(m0, m1);
            vminvq_f64(m)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            self.as_array()
                .iter()
                .copied()
                .fold(f64::INFINITY, f64::min)
        }
        #[cfg(simd_fallback)]
        {
            self.0.iter().copied().fold(f64::INFINITY, f64::min)
        }
    }

    #[inline]
    fn min(&self, rhs: &Self) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_min_pd(self.0, rhs.0), _mm256_min_pd(self.1, rhs.1)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 8] = std::array::from_fn(|i| min_lane_x86(lhs[i], rhs[i]));
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(
                float64x2x2_t(vminq_f64(self.0.0, rhs.0.0), vminq_f64(self.0.1, rhs.0.1)),
                float64x2x2_t(vminq_f64(self.1.0, rhs.1.0), vminq_f64(self.1.1, rhs.1.1)),
            )
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfmin_d(self.0, rhs.0), lasx_xvfmin_d(self.1, rhs.1))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i].min(rhs.0[i])))
        }
    }

    #[inline]
    fn find(&self, val: f64) -> Option<i32> {
        // SAFETY: The loop bound is 8, matching the fixed-size array returned by `as_array`.
        unsafe {
            for i in 0..8 {
                if self.as_array().get_unchecked(i) == &val {
                    return Some(i as i32);
                }
            }
        }
        None
    }
}

impl FloatSimd<f64, 8> for f64x8 {
    #[inline]
    fn multiply_add(&mut self, a: Self, b: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") && is_x86_feature_detected!("fma") {
            // SAFETY: The runtime checks above prove AVX and FMA support, which are the helper's
            // only preconditions.
            unsafe { multiply_add_x8_avx_fma(self, a, b) }
        } else {
            let acc = self.as_array();
            let a = a.as_array();
            let b = b.as_array();
            let values: [f64; 8] = std::array::from_fn(|i| a[i].mul_add(b[i], acc[i]));
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vfmaq_f64(self.0.0, a.0.0, b.0.0);
            self.0.1 = vfmaq_f64(self.0.1, a.0.1, b.0.1);
            self.1.0 = vfmaq_f64(self.1.0, a.1.0, b.1.0);
            self.1.1 = vfmaq_f64(self.1.1, a.1.1, b.1.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfmadd_d(a.0, b.0, self.0);
            self.1 = lasx_xvfmadd_d(a.1, b.1, self.1);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..8 {
                self.0[i] = a.0[i].mul_add(b.0[i], self.0[i]);
            }
        }
    }
}

impl Add for f64x8 {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_add_pd(self.0, rhs.0), _mm256_add_pd(self.1, rhs.1)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 8] = std::array::from_fn(|i| lhs[i] + rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(
                float64x2x2_t(vaddq_f64(self.0.0, rhs.0.0), vaddq_f64(self.0.1, rhs.0.1)),
                float64x2x2_t(vaddq_f64(self.1.0, rhs.1.0), vaddq_f64(self.1.1, rhs.1.1)),
            )
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfadd_d(self.0, rhs.0), lasx_xvfadd_d(self.1, rhs.1))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] + rhs.0[i]))
        }
    }
}

impl AddAssign for f64x8 {
    #[inline]
    fn add_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe {
                self.0 = _mm256_add_pd(self.0, rhs.0);
                self.1 = _mm256_add_pd(self.1, rhs.1);
            }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 8] = std::array::from_fn(|i| lhs[i] + rhs[i]);
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vaddq_f64(self.0.0, rhs.0.0);
            self.0.1 = vaddq_f64(self.0.1, rhs.0.1);
            self.1.0 = vaddq_f64(self.1.0, rhs.1.0);
            self.1.1 = vaddq_f64(self.1.1, rhs.1.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfadd_d(self.0, rhs.0);
            self.1 = lasx_xvfadd_d(self.1, rhs.1);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..8 {
                self.0[i] += rhs.0[i];
            }
        }
    }
}

impl Mul for f64x8 {
    type Output = Self;

    #[inline]
    fn mul(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_mul_pd(self.0, rhs.0), _mm256_mul_pd(self.1, rhs.1)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 8] = std::array::from_fn(|i| lhs[i] * rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(
                float64x2x2_t(vmulq_f64(self.0.0, rhs.0.0), vmulq_f64(self.0.1, rhs.0.1)),
                float64x2x2_t(vmulq_f64(self.1.0, rhs.1.0), vmulq_f64(self.1.1, rhs.1.1)),
            )
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfmul_d(self.0, rhs.0), lasx_xvfmul_d(self.1, rhs.1))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] * rhs.0[i]))
        }
    }
}

impl Sub for f64x8 {
    type Output = Self;

    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_sub_pd(self.0, rhs.0), _mm256_sub_pd(self.1, rhs.1)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 8] = std::array::from_fn(|i| lhs[i] - rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(
                float64x2x2_t(vsubq_f64(self.0.0, rhs.0.0), vsubq_f64(self.0.1, rhs.0.1)),
                float64x2x2_t(vsubq_f64(self.1.0, rhs.1.0), vsubq_f64(self.1.1, rhs.1.1)),
            )
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfsub_d(self.0, rhs.0), lasx_xvfsub_d(self.1, rhs.1))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] - rhs.0[i]))
        }
    }
}

impl SubAssign for f64x8 {
    #[inline]
    fn sub_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe {
                self.0 = _mm256_sub_pd(self.0, rhs.0);
                self.1 = _mm256_sub_pd(self.1, rhs.1);
            }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f64; 8] = std::array::from_fn(|i| lhs[i] - rhs[i]);
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vsubq_f64(self.0.0, rhs.0.0);
            self.0.1 = vsubq_f64(self.0.1, rhs.0.1);
            self.1.0 = vsubq_f64(self.1.0, rhs.1.0);
            self.1.1 = vsubq_f64(self.1.1, rhs.1.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfsub_d(self.0, rhs.0);
            self.1 = lasx_xvfsub_d(self.1, rhs.1);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..8 {
                self.0[i] -= rhs.0[i];
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_slice_conversion_rejects_short_input() {
        assert!(std::panic::catch_unwind(|| f64x4::from(&[0.0; 3][..])).is_err());
        assert!(std::panic::catch_unwind(|| f64x8::from(&[0.0; 7][..])).is_err());
    }

    #[test]
    fn test_slice_conversion_uses_cpu_baseline() {
        let values4 = [1.0_f64, 2.0, 3.0, 4.0];
        let values8 = [1.0_f64, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let vectors = (
            f64x4::from(&values4[..]),
            f64x4::from(&values4),
            f64x8::from(&values8[..]),
            f64x8::from(&values8),
        );

        assert_eq!(vectors.0.as_array(), values4);
        assert_eq!(vectors.1.as_array(), values4);
        assert_eq!(vectors.2.as_array(), values8);
        assert_eq!(vectors.3.as_array(), values8);

        #[repr(align(32))]
        struct Aligned<T>(T);

        let input4 = Aligned(values4);
        let mut output4 = Aligned([0.0; 4]);
        // SAFETY: `Aligned` provides 32-byte alignment, and the input and output arrays contain
        // exactly 4 elements for this load and store.
        unsafe {
            let vector = f64x4::load(input4.0.as_ptr());
            vector.store(output4.0.as_mut_ptr());
        }
        assert_eq!(output4.0, values4);

        let input8 = Aligned(values8);
        let mut output8 = Aligned([0.0; 8]);
        // SAFETY: `Aligned` provides 32-byte alignment, and the input and output arrays contain
        // exactly 8 elements for this load and store.
        unsafe {
            let vector = f64x8::load(input8.0.as_ptr());
            vector.store(output8.0.as_mut_ptr());
        }
        assert_eq!(output8.0, values8);
    }

    #[test]
    fn test_f64x4_basic_ops() {
        // Exercise both the AVX path and the scalar fallback on legacy hosts.
        let a = [1.0_f64, 2.0, 3.0, 4.0];
        let b = [5.0_f64, 6.0, 7.0, 8.0];

        let simd_a: f64x4 = (&a).into();
        let simd_b: f64x4 = (&b).into();

        let sum = simd_a + simd_b;
        assert_eq!(sum.as_array(), [6.0, 8.0, 10.0, 12.0]);

        let product = simd_a * simd_b;
        assert_eq!(product.as_array(), [5.0, 12.0, 21.0, 32.0]);

        let diff = simd_b - simd_a;
        assert_eq!(diff.as_array(), [4.0, 4.0, 4.0, 4.0]);

        let mut assigned = f64x4::zeros();
        assigned += simd_a;
        assigned -= simd_b;
        assert_eq!(assigned.as_array(), [-4.0; 4]);
        assert_eq!(f64x4::splat(2.0).as_array(), [2.0; 4]);

        assert_eq!(simd_a.reduce_sum(), 10.0);
        assert_eq!(simd_a.reduce_min(), 1.0);
    }

    #[test]
    fn test_f64x4_fma() {
        // `multiply_add` lowers to `_mm256_fmadd_pd`, which needs FMA.
        let a = [0.1_f64, 0.2, 0.3, 0.4];
        let b = [0.5_f64, 0.6, 0.7, 0.8];
        let initial = [0.01_f64, 0.02, 0.03, 0.04];

        let simd_a: f64x4 = (&a).into();
        let simd_b: f64x4 = (&b).into();
        let mut acc = f64x4::from(&initial);
        acc.multiply_add(simd_a, simd_b);
        let expected = std::array::from_fn(|i| a[i].mul_add(b[i], initial[i]));
        assert_eq!(acc.as_array().map(f64::to_bits), expected.map(f64::to_bits));
    }

    #[test]
    fn test_f64x4_min() {
        // `min` / `reduce_min` are AVX intrinsics.
        let a = [1.0_f64, 5.0, 2.0, 8.0];
        let b = [3.0_f64, 2.0, 4.0, 1.0];
        let simd_a: f64x4 = (&a).into();
        let simd_b: f64x4 = (&b).into();

        let m = simd_a.min(&simd_b);
        assert_eq!(m.as_array(), [1.0, 2.0, 2.0, 1.0]);
        assert_eq!(m.reduce_min(), 1.0);

        #[cfg(target_arch = "x86_64")]
        {
            let numeric = f64x4::splat(1.0);
            let nan = f64x4::splat(f64::NAN);
            assert!(numeric.min(&nan).as_array().iter().all(|v| v.is_nan()));
            assert_eq!(nan.min(&numeric).as_array(), [1.0; 4]);
            assert!(nan.reduce_min().is_nan());

            let positive_zero = f64x4::splat(0.0);
            let negative_zero = f64x4::splat(-0.0);
            assert!(positive_zero.min(&negative_zero).as_array()[0].is_sign_negative());
            assert!(negative_zero.min(&positive_zero).as_array()[0].is_sign_positive());

            for lane in 0..4 {
                let mut values = [1.0; 4];
                values[lane] = f64::NAN;
                values[(lane + 1) % 4] = 2.0;
                let got = f64x4::from(&values).reduce_min();
                assert_eq!(got.to_bits(), reduce_min_x4_x86(values).to_bits());
            }
        }
    }

    #[test]
    fn test_f64x8_basic_ops() {
        // `f64x8` is a pair of `__m256d`; add / reduce are AVX intrinsics.
        let a: [f64; 8] = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let b: [f64; 8] = [10.0, 20.0, 30.0, 40.0, 50.0, 60.0, 70.0, 80.0];

        let simd_a: f64x8 = (&a).into();
        let simd_b: f64x8 = (&b).into();

        let sum = simd_a + simd_b;
        assert_eq!(
            sum.as_array(),
            [11.0, 22.0, 33.0, 44.0, 55.0, 66.0, 77.0, 88.0]
        );

        let product = simd_a * simd_b;
        assert_eq!(
            product.as_array(),
            [10.0, 40.0, 90.0, 160.0, 250.0, 360.0, 490.0, 640.0]
        );
        let diff = simd_b - simd_a;
        assert_eq!(
            diff.as_array(),
            [9.0, 18.0, 27.0, 36.0, 45.0, 54.0, 63.0, 72.0]
        );

        let mut assigned = f64x8::zeros();
        assigned += simd_a;
        assigned -= simd_b;
        assert_eq!(
            assigned.as_array(),
            [-9.0, -18.0, -27.0, -36.0, -45.0, -54.0, -63.0, -72.0]
        );
        assert_eq!(f64x8::splat(2.0).as_array(), [2.0; 8]);

        assert_eq!(simd_a.reduce_sum(), 36.0);
        assert_eq!(simd_a.reduce_min(), 1.0);
    }

    #[test]
    fn test_f64x8_fma() {
        // `multiply_add` lowers to `_mm256_fmadd_pd`, which needs FMA.
        let a: [f64; 8] = [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8];
        let b: [f64; 8] = [0.9, 1.0, 1.1, 1.2, 1.3, 1.4, 1.5, 1.6];
        let initial: [f64; 8] = [0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08];

        let simd_a: f64x8 = (&a).into();
        let simd_b: f64x8 = (&b).into();
        let mut acc = f64x8::from(&initial);
        acc.multiply_add(simd_a, simd_b);
        let expected = std::array::from_fn(|i| a[i].mul_add(b[i], initial[i]));
        assert_eq!(acc.as_array().map(f64::to_bits), expected.map(f64::to_bits));
    }

    #[test]
    fn test_f64x8_min() {
        // `min` / `reduce_min` are AVX intrinsics.
        let a: [f64; 8] = [5.0, 1.0, 8.0, 3.0, 9.0, 2.0, 7.0, 4.0];
        let b: [f64; 8] = [2.0, 6.0, 3.0, 7.0, 1.0, 8.0, 4.0, 9.0];
        let simd_a: f64x8 = (&a).into();
        let simd_b: f64x8 = (&b).into();

        let m = simd_a.min(&simd_b);
        assert_eq!(m.as_array(), [2.0, 1.0, 3.0, 3.0, 1.0, 2.0, 4.0, 4.0]);
        assert_eq!(m.reduce_min(), 1.0);

        // Test with negative values
        let c: [f64; 8] = [-1.0, 5.0, 3.0, 7.0, 2.0, 4.0, 6.0, -3.0];
        let simd_c: f64x8 = (&c).into();
        assert_eq!(simd_c.reduce_min(), -3.0);

        #[cfg(target_arch = "x86_64")]
        {
            let numeric = f64x8::splat(1.0);
            let nan = f64x8::splat(f64::NAN);
            assert!(numeric.min(&nan).as_array().iter().all(|v| v.is_nan()));
            assert_eq!(nan.min(&numeric).as_array(), [1.0; 8]);
            assert!(nan.reduce_min().is_nan());

            let positive_zero = f64x8::splat(0.0);
            let negative_zero = f64x8::splat(-0.0);
            assert!(positive_zero.min(&negative_zero).as_array()[0].is_sign_negative());
            assert!(negative_zero.min(&positive_zero).as_array()[0].is_sign_positive());

            for lane in 0..8 {
                let mut values = [1.0; 8];
                values[lane] = f64::NAN;
                values[(lane + 1) % 8] = 2.0;
                let got = f64x8::from(&values).reduce_min();
                assert_eq!(got.to_bits(), reduce_min_x8_x86(values).to_bits());
            }
        }
    }
}

// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! `f32x8`, 8 of `f32` values.s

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
fn min_lane_x86(lhs: f32, rhs: f32) -> f32 {
    if lhs < rhs { lhs } else { rhs }
}

#[cfg(target_arch = "x86_64")]
fn reduce_min_x8_x86(values: [f32; 8]) -> f32 {
    let m0 = min_lane_x86(values[0], values[4]);
    let m1 = min_lane_x86(values[1], values[5]);
    let m2 = min_lane_x86(values[2], values[6]);
    let m3 = min_lane_x86(values[3], values[7]);
    min_lane_x86(min_lane_x86(m0, m2), min_lane_x86(m1, m3))
}

#[cfg(target_arch = "x86_64")]
fn reduce_min_x16_x86(values: [f32; 16]) -> f32 {
    let paired = std::array::from_fn(|i| min_lane_x86(values[i], values[i + 8]));
    reduce_min_x8_x86(paired)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
#[inline]
unsafe fn reduce_sum_x8_avx(value: f32x8) -> f32 {
    let mut sum = value.0;
    let mut shift = _mm256_permute2f128_ps(sum, sum, 1);
    sum = _mm256_add_ps(sum, shift);
    shift = _mm256_permute_ps(sum, 14);
    sum = _mm256_add_ps(sum, shift);
    sum = _mm256_hadd_ps(sum, sum);
    let mut results = [0.0_f32; 8];
    _mm256_storeu_ps(results.as_mut_ptr(), sum);
    results[0]
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
#[inline]
unsafe fn reduce_sum_x16_avx(value: f32x16) -> f32 {
    let mut sum = _mm256_add_ps(value.0, value.1);
    let mut shift = _mm256_permute2f128_ps(sum, sum, 1);
    sum = _mm256_add_ps(sum, shift);
    shift = _mm256_permute_ps(sum, 14);
    sum = _mm256_add_ps(sum, shift);
    sum = _mm256_hadd_ps(sum, sum);
    let mut results = [0.0_f32; 8];
    _mm256_storeu_ps(results.as_mut_ptr(), sum);
    results[0]
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
#[inline]
unsafe fn reduce_min_x8_avx(value: f32x8) -> f32 {
    let mut min = value.0;
    let mut shift = _mm256_permute2f128_ps(min, min, 1);
    min = _mm256_min_ps(min, shift);
    shift = _mm256_permute_ps(min, 14);
    min = _mm256_min_ps(min, shift);
    shift = _mm256_permute_ps(min, 1);
    min = _mm256_min_ps(min, shift);
    _mm256_cvtss_f32(min)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx")]
#[inline]
unsafe fn reduce_min_x16_avx(value: f32x16) -> f32 {
    let mut m1 = _mm256_min_ps(value.0, value.1);
    let mut m2 = _mm256_permute2f128_ps(m1, m1, 1);
    m1 = _mm256_min_ps(m1, m2);
    m2 = _mm256_permute_ps(m1, 14);
    m1 = _mm256_min_ps(m1, m2);
    m2 = _mm256_permute_ps(m1, 1);
    m1 = _mm256_min_ps(m1, m2);
    _mm256_cvtss_f32(m1)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
#[inline]
unsafe fn multiply_add_x8_avx_fma(acc: &mut f32x8, a: f32x8, b: f32x8) {
    acc.0 = _mm256_fmadd_ps(a.0, b.0, acc.0);
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx,fma")]
#[inline]
unsafe fn multiply_add_x16_avx_fma(acc: &mut f32x16, a: f32x16, b: f32x16) {
    acc.0 = _mm256_fmadd_ps(a.0, b.0, acc.0);
    acc.1 = _mm256_fmadd_ps(a.1, b.1, acc.1);
}

/// 8 of 32-bit `f32` values. Use 256-bit SIMD if possible.
#[allow(non_camel_case_types)]
#[cfg(target_arch = "x86_64")]
#[derive(Clone, Copy)]
pub struct f32x8(std::arch::x86_64::__m256);

/// 8 of 32-bit `f32` values. Use 256-bit SIMD if possible.
#[allow(non_camel_case_types)]
#[cfg(target_arch = "aarch64")]
#[derive(Clone, Copy)]
pub struct f32x8(float32x4x2_t);

/// 8 of 32-bit `f32` values. Use 256-bit SIMD if possible.
#[allow(non_camel_case_types)]
#[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
#[derive(Clone, Copy)]
pub struct f32x8(v8f32);

#[allow(non_camel_case_types)]
#[cfg(simd_fallback)]
#[derive(Clone, Copy)]
pub struct f32x8([f32; 8]);

impl std::fmt::Debug for f32x8 {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut arr = [0.0_f32; 8];
        // SAFETY: `arr` has 8 elements, exactly matching this store; the active backend satisfies
        // its own target-feature requirements.
        unsafe {
            self.store_unaligned(arr.as_mut_ptr());
        }
        write!(f, "f32x8({:?})", arr)
    }
}

impl f32x8 {
    /// Gather 8 f32 values from `slice` at the offsets in `indices`.
    ///
    /// On x86_64 this uses the AVX2 `vgatherdps` instruction when the host
    /// supports it (gated at runtime via `is_x86_feature_detected!`). On
    /// other architectures (and on x86_64 hosts without AVX2) the function
    /// falls back to a per-index scalar load followed by `Self::from(&out)`,
    /// which uses the platform's unaligned load or portable array representation. Per-tier macro stamping (e.g., the
    /// `multiversion` crate) was considered but doesn't fit here: the function
    /// returns `Self` and `_mm256_i32gather_ps::<4>` requires the const-generic
    /// stride to be a compile-time literal — neither composes with the macro.
    ///
    /// # Panics
    ///
    /// If any index is negative or lands outside `slice`.
    #[inline]
    pub fn gather(slice: &[f32], indices: &[i32; 8]) -> Self {
        // The AVX2 and NEON backends below read without bounds checking:
        // `vgatherdps` does none, and the NEON arm offsets a raw pointer. Check
        // once here so an out-of-range index panics on every host rather than
        // reading out of bounds on some and panicking on others.
        for &i in indices {
            assert!(
                (i as usize) < slice.len(),
                "gather index {i} is out of bounds for a slice of length {}",
                slice.len()
            );
        }

        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx2") {
                // SAFETY: All indices were checked above, and AVX2 was detected before calling the
                // gather kernel.
                unsafe { gather_avx2(slice, indices) }
            } else {
                gather_scalar_x86(slice, indices)
            }
        }

        #[cfg(target_arch = "aarch64")]
        // SAFETY: All indices were checked above; the scalar reads are in bounds, and `values` has
        // eight initialized elements for the final load.
        unsafe {
            // aarch64 does not have relevant SIMD instructions.
            let ptr = slice.as_ptr();

            let values = [
                *ptr.add(indices[0] as usize),
                *ptr.add(indices[1] as usize),
                *ptr.add(indices[2] as usize),
                *ptr.add(indices[3] as usize),
                *ptr.add(indices[4] as usize),
                *ptr.add(indices[5] as usize),
                *ptr.add(indices[6] as usize),
                *ptr.add(indices[7] as usize),
            ];
            Self::load_unaligned(values.as_ptr())
        }

        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            // loongarch64 does not have relevant SIMD instructions.
            let ptr = slice.as_ptr();

            let values = [
                *ptr.add(indices[0] as usize),
                *ptr.add(indices[1] as usize),
                *ptr.add(indices[2] as usize),
                *ptr.add(indices[3] as usize),
                *ptr.add(indices[4] as usize),
                *ptr.add(indices[5] as usize),
                *ptr.add(indices[6] as usize),
                *ptr.add(indices[7] as usize),
            ];
            Self::load_unaligned(values.as_ptr())
        }
        #[cfg(simd_fallback)]
        {
            Self(indices.map(|i| slice[i as usize]))
        }
    }
}

/// AVX2 gather. Caller must ensure the host supports AVX2 (gated by
/// the `is_x86_feature_detected!("avx2")` check in `f32x8::gather`).
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn gather_avx2(slice: &[f32], indices: &[i32; 8]) -> f32x8 {
    use super::i32::i32x8;

    let idx = i32x8::from(indices);
    f32x8(_mm256_i32gather_ps::<4>(slice.as_ptr(), idx.0))
}

/// Portable scalar gather for x86_64 hosts without AVX2.
///
/// Indexes the slice rather than offsetting a raw pointer: this is the slow
/// path already, so an out-of-range index should panic instead of reading out
/// of bounds.
#[cfg(target_arch = "x86_64")]
#[inline]
fn gather_scalar_x86(slice: &[f32], indices: &[i32; 8]) -> f32x8 {
    let values = indices.map(|i| slice[i as usize]);
    // SAFETY: `values` is eight contiguous, initialized `f32`.
    unsafe { f32x8::load_unaligned(values.as_ptr()) }
}

impl From<&[f32]> for f32x8 {
    /// Loads the first 8 values from `value`.
    ///
    /// # Panics
    ///
    /// Panics if `value` contains fewer than 8 values.
    fn from(value: &[f32]) -> Self {
        assert!(
            value.len() >= 8,
            "f32x8 requires at least 8 values, got {}",
            value.len()
        );
        // SAFETY: The assertion above proves that `value` contains at least 8 elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl<'a> From<&'a [f32; 8]> for f32x8 {
    fn from(value: &'a [f32; 8]) -> Self {
        // SAFETY: `value` is an array of exactly 8 initialized elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl SIMD<f32, 8> for f32x8 {
    fn splat(val: f32) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_set1_ps(val)) }
        } else {
            Self::from(&[val; 8])
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x2_t(vdupq_n_f32(val), vdupq_n_f32(val)))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(transmute(lasx_xvreplgr2vr_w(transmute(val))))
        }
        #[cfg(simd_fallback)]
        {
            Self([val; 8])
        }
    }

    fn zeros() -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_setzero_ps()) }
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
    unsafe fn load(ptr: *const f32) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees vector alignment and 8 readable elements at `ptr`; this
        // plain-data read requires no additional CPU features.
        unsafe {
            Self(ptr.cast::<__m256>().read())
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
            // SAFETY: The caller guarantees an aligned pointer readable for 8 elements, which also
            // satisfies the unaligned fallback load.
            unsafe { Self::load_unaligned(ptr) }
        }
    }

    #[inline]
    unsafe fn load_unaligned(ptr: *const f32) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 8 readable elements at `ptr`; this plain-data read permits
        // unaligned addresses.
        unsafe {
            // Treat the register as plain data so this load remains valid on
            // pre-AVX hosts. LLVM still lowers this to an AVX move when AVX is
            // enabled for the caller.
            Self(ptr.cast::<__m256>().read_unaligned())
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self(vld1q_f32_x2(ptr))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            Self(transmute(lasx_xvld::<0>(transmute(ptr))))
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees that `ptr` is readable for 8 elements; `read_unaligned`
            // requires no alignment.
            unsafe { Self(std::ptr::read_unaligned(ptr as *const [f32; 8])) }
        }
    }

    unsafe fn store(&self, ptr: *mut f32) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees vector alignment and 8 writable elements at `ptr`; this
        // plain-data write requires no additional CPU features.
        unsafe {
            ptr.cast::<__m256>().write(self.0);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is aligned and writable for 8 elements; NEON is
        // part of the aarch64 baseline.
        unsafe {
            vst1q_f32_x2(ptr, self.0);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            lasx_xvst::<0>(transmute(self.0), transmute(ptr));
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees an aligned pointer writable for 8 elements, which also
            // satisfies the unaligned fallback store.
            unsafe { self.store_unaligned(ptr) }
        }
    }

    unsafe fn store_unaligned(&self, ptr: *mut f32) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 8 writable elements at `ptr`; this plain-data write permits
        // unaligned addresses.
        unsafe {
            ptr.cast::<__m256>().write_unaligned(self.0);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is writable for 8 elements; NEON stores permit
        // unaligned addresses.
        unsafe {
            vst1q_f32_x2(ptr, self.0);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            lasx_xvst::<0>(transmute(self.0), transmute(ptr));
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees that `ptr` is writable for 8 elements;
            // `write_unaligned` requires no alignment.
            unsafe { std::ptr::write_unaligned(ptr as *mut [f32; 8], self.0) }
        }
    }

    #[inline]
    fn reduce_sum(&self) -> f32 {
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
            let sum = vaddq_f32(self.0.0, self.0.1);
            vaddvq_f32(sum)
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

    fn reduce_min(&self) -> f32 {
        #[cfg(target_arch = "x86_64")]
        {
            if is_x86_feature_detected!("avx") {
                // SAFETY: The runtime check above proves AVX support, and all operands are
                // initialized SIMD registers.
                unsafe { reduce_min_x8_avx(*self) }
            } else {
                reduce_min_x8_x86(self.as_array())
            }
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            let m = vminq_f32(self.0.0, self.0.1);
            vminvq_f32(m)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            let m1 = lasx_xvpermi_d::<14>(transmute(self.0));
            let m2 = lasx_xvfmin_s(transmute(m1), self.0);
            let m1 = lasx_xvpermi_w::<14>(transmute(m2), transmute(m2));
            let m2 = lasx_xvfmin_s(transmute(m1), transmute(m2));
            let m1 = lasx_xvpermi_w::<1>(transmute(m2), transmute(m2));
            let m2 = lasx_xvfmin_s(transmute(m1), transmute(m2));
            transmute(lasx_xvpickve2gr_w::<0>(transmute(m2)))
        }
        #[cfg(simd_fallback)]
        {
            self.0.iter().copied().fold(f32::INFINITY, f32::min)
        }
    }

    fn min(&self, rhs: &Self) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_min_ps(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 8] = std::array::from_fn(|i| min_lane_x86(lhs[i], rhs[i]));
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x2_t(
                vminq_f32(self.0.0, rhs.0.0),
                vminq_f32(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfmin_s(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i].min(rhs.0[i])))
        }
    }

    fn find(&self, val: f32) -> Option<i32> {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The loop bound is 8, matching the fixed-size array returned by `as_array`.
        unsafe {
            for i in 0..8 {
                if self.as_array().get_unchecked(i) == &val {
                    return Some(i as i32);
                }
            }
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The loop bound is 8, matching the fixed-size array, and every NEON store remains
        // within that array.
        unsafe {
            let tgt = vdupq_n_f32(val);
            let mut arr = [0; 8];
            let mask1 = vceqq_f32(self.0.0, tgt);
            let mask2 = vceqq_f32(self.0.1, tgt);
            vst1q_u32(arr.as_mut_ptr(), mask1);
            vst1q_u32(arr.as_mut_ptr().add(4), mask2);
            for i in 0..8 {
                if arr.get_unchecked(i) != &0 {
                    return Some(i as i32);
                }
            }
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            for i in 0..8 {
                if self.as_array().get_unchecked(i) == &val {
                    return Some(i as i32);
                }
            }
        }
        #[cfg(simd_fallback)]
        {
            if let Some(i) = self.0.iter().position(|&v| v == val) {
                return Some(i as i32);
            }
        }
        None
    }
}

impl FloatSimd<f32, 8> for f32x8 {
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
            let values: [f32; 8] = std::array::from_fn(|i| a[i].mul_add(b[i], acc[i]));
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vfmaq_f32(self.0.0, a.0.0, b.0.0);
            self.0.1 = vfmaq_f32(self.0.1, a.0.1, b.0.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfmadd_s(a.0, b.0, self.0);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..8 {
                self.0[i] = a.0[i].mul_add(b.0[i], self.0[i]);
            }
        }
    }
}

impl Add for f32x8 {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_add_ps(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 8] = std::array::from_fn(|i| lhs[i] + rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x2_t(
                vaddq_f32(self.0.0, rhs.0.0),
                vaddq_f32(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfadd_s(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] + rhs.0[i]))
        }
    }
}

impl AddAssign for f32x8 {
    #[inline]
    fn add_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { self.0 = _mm256_add_ps(self.0, rhs.0) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 8] = std::array::from_fn(|i| lhs[i] + rhs[i]);
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vaddq_f32(self.0.0, rhs.0.0);
            self.0.1 = vaddq_f32(self.0.1, rhs.0.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfadd_s(self.0, rhs.0);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..8 {
                self.0[i] += rhs.0[i];
            }
        }
    }
}

impl Sub for f32x8 {
    type Output = Self;

    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_sub_ps(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 8] = std::array::from_fn(|i| lhs[i] - rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x2_t(
                vsubq_f32(self.0.0, rhs.0.0),
                vsubq_f32(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfsub_s(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] - rhs.0[i]))
        }
    }
}

impl SubAssign for f32x8 {
    #[inline]
    fn sub_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { self.0 = _mm256_sub_ps(self.0, rhs.0) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 8] = std::array::from_fn(|i| lhs[i] - rhs[i]);
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vsubq_f32(self.0.0, rhs.0.0);
            self.0.1 = vsubq_f32(self.0.1, rhs.0.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfsub_s(self.0, rhs.0);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..8 {
                self.0[i] -= rhs.0[i];
            }
        }
    }
}

impl Mul for f32x8 {
    type Output = Self;

    #[inline]
    fn mul(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_mul_ps(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 8] = std::array::from_fn(|i| lhs[i] * rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x2_t(
                vmulq_f32(self.0.0, rhs.0.0),
                vmulq_f32(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfmul_s(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] * rhs.0[i]))
        }
    }
}

/// 16 of 32-bit `f32` values. Stored as a pair of 256-bit AVX vectors on
/// x86_64. Originally there was a sibling AVX-512 variant gated on
/// `target_feature = "avx512f"`, but no project CI configuration enables
/// `+avx512f` globally (and one of the avx512 arms still contained `todo!()`),
/// so the variant was dead code. Removed in the runtime-SIMD-dispatch
/// retrofit; `crate::distance::*` now selects a per-tier `target_kernel!`
/// candidate through a `Dispatch` list.
#[allow(non_camel_case_types)]
#[cfg(target_arch = "x86_64")]
#[derive(Clone, Copy)]
pub struct f32x16(__m256, __m256);

/// 16 of 32-bit `f32` values. Use 512-bit SIMD if possible.
#[allow(non_camel_case_types)]
#[cfg(target_arch = "aarch64")]
#[derive(Clone, Copy)]
pub struct f32x16(float32x4x4_t);

/// 16 of 32-bit `f32` values. Use 256-bit SIMD
#[allow(non_camel_case_types)]
#[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
#[derive(Clone, Copy)]
pub struct f32x16(v8f32, v8f32);

#[allow(non_camel_case_types)]
#[cfg(simd_fallback)]
#[derive(Clone, Copy)]
pub struct f32x16([f32; 16]);

impl std::fmt::Debug for f32x16 {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut arr = [0.0_f32; 16];
        // SAFETY: `arr` has 16 elements, exactly matching this store; the active backend satisfies
        // its own target-feature requirements.
        unsafe {
            self.store_unaligned(arr.as_mut_ptr());
        }
        write!(f, "f32x16({:?})", arr)
    }
}

impl From<&[f32]> for f32x16 {
    /// Loads the first 16 values from `value`.
    ///
    /// # Panics
    ///
    /// Panics if `value` contains fewer than 16 values.
    fn from(value: &[f32]) -> Self {
        assert!(
            value.len() >= 16,
            "f32x16 requires at least 16 values, got {}",
            value.len()
        );
        // SAFETY: The assertion above proves that `value` contains at least 16 elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl<'a> From<&'a [f32; 16]> for f32x16 {
    fn from(value: &'a [f32; 16]) -> Self {
        // SAFETY: `value` is an array of exactly 16 initialized elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl SIMD<f32, 16> for f32x16 {
    #[inline]
    fn splat(val: f32) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_set1_ps(val), _mm256_set1_ps(val)) }
        } else {
            Self::from(&[val; 16])
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x4_t(
                vdupq_n_f32(val),
                vdupq_n_f32(val),
                vdupq_n_f32(val),
                vdupq_n_f32(val),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(
                transmute(lasx_xvreplgr2vr_w(transmute(val))),
                transmute(lasx_xvreplgr2vr_w(transmute(val))),
            )
        }
        #[cfg(simd_fallback)]
        {
            Self([val; 16])
        }
    }

    #[inline]
    fn zeros() -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_setzero_ps(), _mm256_setzero_ps()) }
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
    unsafe fn load(ptr: *const f32) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees vector alignment and 16 readable elements at `ptr`; this
        // plain-data read requires no additional CPU features.
        unsafe {
            Self(
                ptr.cast::<__m256>().read(),
                ptr.add(8).cast::<__m256>().read(),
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
            // SAFETY: The caller guarantees an aligned pointer readable for 16 elements, which also
            // satisfies the unaligned fallback load.
            unsafe { Self::load_unaligned(ptr) }
        }
    }

    #[inline]
    unsafe fn load_unaligned(ptr: *const f32) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 16 readable elements at `ptr`; this plain-data read permits
        // unaligned addresses.
        unsafe {
            // Treat the registers as plain data so this load remains valid on
            // pre-AVX hosts. LLVM still lowers these to AVX moves when AVX is
            // enabled for the caller.
            let ptr = ptr.cast::<__m256>();
            Self(ptr.read_unaligned(), ptr.add(1).read_unaligned())
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self(vld1q_f32_x4(ptr))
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
            // SAFETY: The caller guarantees that `ptr` is readable for 16 elements;
            // `read_unaligned` requires no alignment.
            unsafe { Self(std::ptr::read_unaligned(ptr as *const [f32; 16])) }
        }
    }

    #[inline]
    unsafe fn store(&self, ptr: *mut f32) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees vector alignment and 16 writable elements at `ptr`; this
        // plain-data write requires no additional CPU features.
        unsafe {
            ptr.cast::<__m256>().write(self.0);
            ptr.add(8).cast::<__m256>().write(self.1);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is aligned and writable for 16 elements; NEON is
        // part of the aarch64 baseline.
        unsafe {
            vst1q_f32_x4(ptr, self.0);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            lasx_xvst::<0>(transmute(self.0), transmute(ptr));
            lasx_xvst::<32>(transmute(self.1), transmute(ptr));
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees an aligned pointer writable for 16 elements, which also
            // satisfies the unaligned fallback store.
            unsafe { self.store_unaligned(ptr) }
        }
    }

    #[inline]
    unsafe fn store_unaligned(&self, ptr: *mut f32) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 16 writable elements at `ptr`; this plain-data write
        // permits unaligned addresses.
        unsafe {
            ptr.cast::<__m256>().write_unaligned(self.0);
            ptr.add(8).cast::<__m256>().write_unaligned(self.1);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is writable for 16 elements; NEON stores permit
        // unaligned addresses.
        unsafe {
            vst1q_f32_x4(ptr, self.0);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            lasx_xvst::<0>(transmute(self.0), transmute(ptr));
            lasx_xvst::<32>(transmute(self.1), transmute(ptr));
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees that `ptr` is writable for 16 elements;
            // `write_unaligned` requires no alignment.
            unsafe { std::ptr::write_unaligned(ptr as *mut [f32; 16], self.0) }
        }
    }

    #[inline]
    fn reduce_sum(&self) -> f32 {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { reduce_sum_x16_avx(*self) }
        } else {
            self.as_array().iter().sum()
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            let mut sum1 = vaddq_f32(self.0.0, self.0.1);
            let sum2 = vaddq_f32(self.0.2, self.0.3);
            sum1 = vaddq_f32(sum1, sum2);
            vaddvq_f32(sum1)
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
    fn reduce_min(&self) -> f32 {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { reduce_min_x16_avx(*self) }
        } else {
            reduce_min_x16_x86(self.as_array())
        }

        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            let m1 = vminq_f32(self.0.0, self.0.1);
            let m2 = vminq_f32(self.0.2, self.0.3);
            let m = vminq_f32(m1, m2);
            vminvq_f32(m)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            let m1 = lasx_xvfmin_s(self.0, self.1);
            let m2 = lasx_xvpermi_d::<14>(transmute(m1));
            let m1 = lasx_xvfmin_s(transmute(m1), transmute(m2));
            let m2 = lasx_xvpermi_w::<14>(transmute(m1), transmute(m1));
            let m1 = lasx_xvfmin_s(transmute(m1), transmute(m2));
            let m2 = lasx_xvpermi_w::<1>(transmute(m1), transmute(m1));
            let m1 = lasx_xvfmin_s(transmute(m1), transmute(m2));
            transmute(lasx_xvpickve2gr_w::<0>(transmute(m1)))
        }
        #[cfg(simd_fallback)]
        {
            self.0.iter().copied().fold(f32::INFINITY, f32::min)
        }
    }

    #[inline]
    fn min(&self, rhs: &Self) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_min_ps(self.0, rhs.0), _mm256_min_ps(self.1, rhs.1)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 16] = std::array::from_fn(|i| min_lane_x86(lhs[i], rhs[i]));
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x4_t(
                vminq_f32(self.0.0, rhs.0.0),
                vminq_f32(self.0.1, rhs.0.1),
                vminq_f32(self.0.2, rhs.0.2),
                vminq_f32(self.0.3, rhs.0.3),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfmin_s(self.0, rhs.0), lasx_xvfmin_s(self.1, rhs.1))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i].min(rhs.0[i])))
        }
    }

    #[inline]
    fn find(&self, val: f32) -> Option<i32> {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The loop bound is 16, matching the fixed-size array returned by `as_array`.
        unsafe {
            // _mm256_cmpeq_ps_mask requires AVX-512 (avx512f); use a scalar scan here
            // since we only require AVX2.
            let arr = self.as_array();
            for i in 0..16 {
                if arr.get_unchecked(i) == &val {
                    return Some(i as i32);
                }
            }
            None
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The loop bound is 16, matching the fixed-size array, and every NEON store remains
        // within that array.
        unsafe {
            let tgt = vdupq_n_f32(val);
            let mut arr = [0; 16];
            let mask1 = vceqq_f32(self.0.0, tgt);
            let mask2 = vceqq_f32(self.0.1, tgt);
            let mask3 = vceqq_f32(self.0.2, tgt);
            let mask4 = vceqq_f32(self.0.3, tgt);

            vst1q_u32(arr.as_mut_ptr(), mask1);
            vst1q_u32(arr.as_mut_ptr().add(4), mask2);
            vst1q_u32(arr.as_mut_ptr().add(8), mask3);
            vst1q_u32(arr.as_mut_ptr().add(12), mask4);

            for i in 0..16 {
                if arr.get_unchecked(i) != &0 {
                    return Some(i as i32);
                }
            }
            None
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            for i in 0..16 {
                if self.as_array().get_unchecked(i) == &val {
                    return Some(i as i32);
                }
            }
            None
        }
        #[cfg(simd_fallback)]
        {
            self.0.iter().position(|&v| v == val).map(|i| i as i32)
        }
    }
}

impl FloatSimd<f32, 16> for f32x16 {
    #[inline]
    fn multiply_add(&mut self, a: Self, b: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") && is_x86_feature_detected!("fma") {
            // SAFETY: The runtime checks above prove AVX and FMA support, which are the helper's
            // only preconditions.
            unsafe { multiply_add_x16_avx_fma(self, a, b) }
        } else {
            let acc = self.as_array();
            let a = a.as_array();
            let b = b.as_array();
            let values: [f32; 16] = std::array::from_fn(|i| a[i].mul_add(b[i], acc[i]));
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vfmaq_f32(self.0.0, a.0.0, b.0.0);
            self.0.1 = vfmaq_f32(self.0.1, a.0.1, b.0.1);
            self.0.2 = vfmaq_f32(self.0.2, a.0.2, b.0.2);
            self.0.3 = vfmaq_f32(self.0.3, a.0.3, b.0.3);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfmadd_s(a.0, b.0, self.0);
            self.1 = lasx_xvfmadd_s(a.1, b.1, self.1);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..16 {
                self.0[i] = a.0[i].mul_add(b.0[i], self.0[i]);
            }
        }
    }
}

impl Add for f32x16 {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_add_ps(self.0, rhs.0), _mm256_add_ps(self.1, rhs.1)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 16] = std::array::from_fn(|i| lhs[i] + rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x4_t(
                vaddq_f32(self.0.0, rhs.0.0),
                vaddq_f32(self.0.1, rhs.0.1),
                vaddq_f32(self.0.2, rhs.0.2),
                vaddq_f32(self.0.3, rhs.0.3),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfadd_s(self.0, rhs.0), lasx_xvfadd_s(self.1, rhs.1))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] + rhs.0[i]))
        }
    }
}

impl AddAssign for f32x16 {
    #[inline]
    fn add_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe {
                self.0 = _mm256_add_ps(self.0, rhs.0);
                self.1 = _mm256_add_ps(self.1, rhs.1);
            }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 16] = std::array::from_fn(|i| lhs[i] + rhs[i]);
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vaddq_f32(self.0.0, rhs.0.0);
            self.0.1 = vaddq_f32(self.0.1, rhs.0.1);
            self.0.2 = vaddq_f32(self.0.2, rhs.0.2);
            self.0.3 = vaddq_f32(self.0.3, rhs.0.3);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfadd_s(self.0, rhs.0);
            self.1 = lasx_xvfadd_s(self.1, rhs.1);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..16 {
                self.0[i] += rhs.0[i];
            }
        }
    }
}

impl Mul for f32x16 {
    type Output = Self;

    #[inline]
    fn mul(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_mul_ps(self.0, rhs.0), _mm256_mul_ps(self.1, rhs.1)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 16] = std::array::from_fn(|i| lhs[i] * rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x4_t(
                vmulq_f32(self.0.0, rhs.0.0),
                vmulq_f32(self.0.1, rhs.0.1),
                vmulq_f32(self.0.2, rhs.0.2),
                vmulq_f32(self.0.3, rhs.0.3),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfmul_s(self.0, rhs.0), lasx_xvfmul_s(self.1, rhs.1))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] * rhs.0[i]))
        }
    }
}

impl Sub for f32x16 {
    type Output = Self;

    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_sub_ps(self.0, rhs.0), _mm256_sub_ps(self.1, rhs.1)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 16] = std::array::from_fn(|i| lhs[i] - rhs[i]);
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(float32x4x4_t(
                vsubq_f32(self.0.0, rhs.0.0),
                vsubq_f32(self.0.1, rhs.0.1),
                vsubq_f32(self.0.2, rhs.0.2),
                vsubq_f32(self.0.3, rhs.0.3),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvfsub_s(self.0, rhs.0), lasx_xvfsub_s(self.1, rhs.1))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i] - rhs.0[i]))
        }
    }
}

impl SubAssign for f32x16 {
    #[inline]
    fn sub_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx") {
            // SAFETY: The runtime check above proves AVX support, and all operands are initialized
            // SIMD registers.
            unsafe {
                self.0 = _mm256_sub_ps(self.0, rhs.0);
                self.1 = _mm256_sub_ps(self.1, rhs.1);
            }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [f32; 16] = std::array::from_fn(|i| lhs[i] - rhs[i]);
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vsubq_f32(self.0.0, rhs.0.0);
            self.0.1 = vsubq_f32(self.0.1, rhs.0.1);
            self.0.2 = vsubq_f32(self.0.2, rhs.0.2);
            self.0.3 = vsubq_f32(self.0.3, rhs.0.3);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvfsub_s(self.0, rhs.0);
            self.1 = lasx_xvfsub_s(self.1, rhs.1);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..16 {
                self.0[i] -= rhs.0[i];
            }
        }
    }
}

#[cfg(test)]
mod tests {

    use super::*;
    use rstest::rstest;

    #[test]
    fn test_slice_conversion_rejects_short_input() {
        assert!(std::panic::catch_unwind(|| f32x8::from(&[0.0; 7][..])).is_err());
        assert!(std::panic::catch_unwind(|| f32x16::from(&[0.0; 15][..])).is_err());
    }

    #[test]
    fn test_slice_conversion_uses_cpu_baseline() {
        let values8 = [1.0_f32, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0];
        let values16 = [
            1.0_f32, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0, 11.0, 12.0, 13.0, 14.0, 15.0,
            16.0,
        ];
        let vectors = (
            f32x8::from(&values8[..]),
            f32x8::from(&values8),
            f32x16::from(&values16[..]),
            f32x16::from(&values16),
        );

        assert_eq!(vectors.0.as_array(), values8);
        assert_eq!(vectors.1.as_array(), values8);
        assert_eq!(vectors.2.as_array(), values16);
        assert_eq!(vectors.3.as_array(), values16);

        #[repr(align(32))]
        struct Aligned<T>(T);

        let input8 = Aligned(values8);
        let mut output8 = Aligned([0.0; 8]);
        // SAFETY: `Aligned` provides 32-byte alignment, and the input and output arrays contain
        // exactly 8 elements for this load and store.
        unsafe {
            let vector = f32x8::load(input8.0.as_ptr());
            vector.store(output8.0.as_mut_ptr());
        }
        assert_eq!(output8.0, values8);

        let input16 = Aligned(values16);
        let mut output16 = Aligned([0.0; 16]);
        // SAFETY: `Aligned` provides 32-byte alignment, and the input and output arrays contain
        // exactly 16 elements for this load and store.
        unsafe {
            let vector = f32x16::load(input16.0.as_ptr());
            vector.store(output16.0.as_mut_ptr());
        }
        assert_eq!(output16.0, values16);
    }

    #[test]
    fn test_basic_ops() {
        // Exercise both the AVX+FMA path and the scalar fallback on legacy hosts.
        let a = (0..8).map(|f| f as f32).collect::<Vec<_>>();
        let b = (10..18).map(|f| f as f32).collect::<Vec<_>>();

        // SAFETY: Each input vector contains 8 elements, exactly matching this unaligned load.
        let mut simd_a = unsafe { f32x8::load_unaligned(a.as_ptr()) };
        // SAFETY: Each input vector contains 8 elements, exactly matching this unaligned load.
        let simd_b = unsafe { f32x8::load_unaligned(b.as_ptr()) };

        let simd_add = simd_a + simd_b;
        assert!(
            (0..8)
                .zip(simd_add.as_array().iter())
                .all(|(x, &y)| (x + x + 10) as f32 == y)
        );

        let simd_mul = simd_a * simd_b;
        assert!(
            (0..8)
                .zip(simd_mul.as_array().iter())
                .all(|(x, &y)| (x * (x + 10)) as f32 == y)
        );

        let mut assigned = f32x8::zeros();
        assigned += simd_a;
        assigned += simd_b;
        assert_eq!(assigned.as_array(), simd_add.as_array());

        let simd_sub = simd_b - simd_a;
        assert!(simd_sub.as_array().iter().all(|&v| v == 10.0));

        simd_a -= simd_b;
        assert_eq!(simd_a.reduce_sum(), -80.0);

        let mut simd_power = f32x8::splat(0.0);
        simd_power.multiply_add(simd_a, simd_a);

        assert_eq!(
            "f32x8([100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0, 100.0])",
            format!("{:?}", simd_power)
        );

        let a: [f32; 8] = std::array::from_fn(|i| 0.1 + i as f32 * 0.01);
        let b: [f32; 8] = std::array::from_fn(|i| 0.5 + i as f32 * 0.02);
        let initial: [f32; 8] = std::array::from_fn(|i| 0.01 + i as f32 * 0.001);
        let mut acc = f32x8::from(&initial);
        acc.multiply_add(f32x8::from(&a), f32x8::from(&b));
        let expected = std::array::from_fn(|i| a[i].mul_add(b[i], initial[i]));
        assert_eq!(acc.as_array().map(f32::to_bits), expected.map(f32::to_bits));
    }

    #[test]
    fn test_f32x8_cmp_ops() {
        // `min` / `reduce_min` are AVX intrinsics; `find` is a scalar scan.
        let a = [1.0_f32, 2.0, 5.0, 6.0, 7.0, 3.0, 2.0, 1.0];
        let b = [2.0_f32, 1.0, 4.0, 5.0, 9.0, 5.0, 6.0, 2.0];
        let c = [2.0_f32, 1.0, 4.0, 5.0, 7.0, 3.0, 2.0, 1.0];
        let simd_a: f32x8 = (&a).into();
        let simd_b: f32x8 = (&b).into();
        let simd_c: f32x8 = (&c).into();

        let min_simd = simd_a.min(&simd_b);
        assert_eq!(
            min_simd.as_array(),
            [1.0, 1.0, 4.0, 5.0, 7.0, 3.0, 2.0, 1.0]
        );
        let min_val = min_simd.reduce_min();
        assert_eq!(min_val, 1.0);
        let min_val = simd_c.reduce_min();
        assert_eq!(min_val, 1.0);

        assert_eq!(Some(2), simd_a.find(5.0));
        assert_eq!(Some(1), simd_a.find(2.0));
        assert_eq!(None, simd_a.find(-200.0));

        #[cfg(target_arch = "x86_64")]
        {
            let numeric = f32x8::splat(1.0);
            let nan = f32x8::splat(f32::NAN);
            assert!(numeric.min(&nan).as_array().iter().all(|v| v.is_nan()));
            assert_eq!(nan.min(&numeric).as_array(), [1.0; 8]);
            assert!(nan.reduce_min().is_nan());

            let positive_zero = f32x8::splat(0.0);
            let negative_zero = f32x8::splat(-0.0);
            assert!(positive_zero.min(&negative_zero).as_array()[0].is_sign_negative());
            assert!(negative_zero.min(&positive_zero).as_array()[0].is_sign_positive());

            for lane in 0..8 {
                let mut values = [1.0; 8];
                values[lane] = f32::NAN;
                values[(lane + 1) % 8] = 2.0;
                let got = f32x8::from(&values).reduce_min();
                assert_eq!(got.to_bits(), reduce_min_x8_x86(values).to_bits());
            }
        }
    }

    #[test]
    fn test_basic_f32x16_ops() {
        // `f32x16` is a pair of `__m256`; `multiply_add` needs FMA.
        let a = (0..16).map(|f| f as f32).collect::<Vec<_>>();
        let b = (10..26).map(|f| f as f32).collect::<Vec<_>>();

        // SAFETY: Each input vector contains 16 elements, exactly matching this unaligned load.
        let mut simd_a = unsafe { f32x16::load_unaligned(a.as_ptr()) };
        // SAFETY: Each input vector contains 16 elements, exactly matching this unaligned load.
        let simd_b = unsafe { f32x16::load_unaligned(b.as_ptr()) };

        let simd_add = simd_a + simd_b;
        assert!(
            (0..16)
                .zip(simd_add.as_array().iter())
                .all(|(x, &y)| (x + x + 10) as f32 == y)
        );

        let simd_mul = simd_a * simd_b;
        assert!(
            (0..16)
                .zip(simd_mul.as_array().iter())
                .all(|(x, &y)| (x * (x + 10)) as f32 == y)
        );

        let simd_sub = simd_b - simd_a;
        assert!(simd_sub.as_array().iter().all(|&v| v == 10.0));

        let mut assigned = f32x16::zeros();
        assigned += simd_a;
        assigned += simd_b;
        assert_eq!(assigned.as_array(), simd_add.as_array());

        simd_a -= simd_b;
        assert_eq!(simd_a.reduce_sum(), -160.0);

        let mut simd_power = f32x16::zeros();
        simd_power.multiply_add(simd_a, simd_a);

        assert_eq!(
            format!("f32x16({:?})", [100.0; 16]),
            format!("{:?}", simd_power)
        );

        let a: [f32; 16] = std::array::from_fn(|i| 0.1 + i as f32 * 0.01);
        let b: [f32; 16] = std::array::from_fn(|i| 0.5 + i as f32 * 0.02);
        let initial: [f32; 16] = std::array::from_fn(|i| 0.01 + i as f32 * 0.001);
        let mut acc = f32x16::from(&initial);
        acc.multiply_add(f32x16::from(&a), f32x16::from(&b));
        let expected = std::array::from_fn(|i| a[i].mul_add(b[i], initial[i]));
        assert_eq!(acc.as_array().map(f32::to_bits), expected.map(f32::to_bits));
    }

    #[test]
    fn test_f32x16_cmp_ops() {
        // `min` / `reduce_min` are AVX intrinsics; `find` is a scalar scan.
        let a = [
            1.0_f32, 2.0, 5.0, 6.0, 7.0, 3.0, 2.0, 1.0, -0.5, 5.0, 6.0, 7.0, 8.0, 9.0, 1.0, 2.0,
        ];
        let b = [
            2.0_f32, 1.0, 4.0, 5.0, 9.0, 5.0, 6.0, 2.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 2.0, 1.0,
        ];
        let c = [
            1.0_f32, 1.0, 4.0, 5.0, 7.0, 3.0, 2.0, 1.0, -0.5, 5.0, 6.0, 7.0, 8.0, 9.0, 1.0, -1.0,
        ];
        let simd_a: f32x16 = (&a).into();
        let simd_b: f32x16 = (&b).into();
        let simd_c: f32x16 = (&c).into();

        let min_simd = simd_a.min(&simd_b);
        assert_eq!(
            min_simd.as_array(),
            [
                1.0, 1.0, 4.0, 5.0, 7.0, 3.0, 2.0, 1.0, -0.5, 5.0, 6.0, 7.0, 8.0, 9.0, 1.0, 1.0
            ]
        );
        let min_val = min_simd.reduce_min();
        assert_eq!(min_val, -0.5);
        let min_val = simd_c.reduce_min();
        assert_eq!(min_val, -1.0);

        assert_eq!(Some(2), simd_a.find(5.0));
        assert_eq!(Some(1), simd_a.find(2.0));
        assert_eq!(Some(13), simd_a.find(9.0));
        assert_eq!(None, simd_a.find(-200.0));

        #[cfg(target_arch = "x86_64")]
        {
            let numeric = f32x16::splat(1.0);
            let nan = f32x16::splat(f32::NAN);
            assert!(numeric.min(&nan).as_array().iter().all(|v| v.is_nan()));
            assert_eq!(nan.min(&numeric).as_array(), [1.0; 16]);
            assert!(nan.reduce_min().is_nan());

            let positive_zero = f32x16::splat(0.0);
            let negative_zero = f32x16::splat(-0.0);
            assert!(positive_zero.min(&negative_zero).as_array()[0].is_sign_negative());
            assert!(negative_zero.min(&positive_zero).as_array()[0].is_sign_positive());

            for lane in 0..16 {
                let mut values = [1.0; 16];
                values[lane] = f32::NAN;
                values[(lane + 1) % 16] = 2.0;
                let got = f32x16::from(&values).reduce_min();
                assert_eq!(got.to_bits(), reduce_min_x16_x86(values).to_bits());
            }
        }
    }

    #[test]
    fn test_f32x8_gather() {
        // `f32x8::gather` and reading the result both have scalar fallbacks.
        let a = (0..256).map(|f| f as f32).collect::<Vec<_>>();
        let idx = [0_i32, 4, 8, 12, 16, 20, 24, 29];
        let v = f32x8::gather(&a, &idx);
        assert_eq!(v.reduce_sum(), 113.0);
    }

    /// Directly exercises `gather_scalar_x86`, the per-index scalar fallback
    /// `f32x8::gather` takes on x86_64 hosts without AVX2. Runtime AVX2 hosts
    /// route through `gather_avx2` instead, so the fallback is otherwise never
    /// hit under coverage.
    #[cfg(target_arch = "x86_64")]
    #[test]
    fn test_gather_scalar_x86() {
        let a = (0..256).map(|f| f as f32).collect::<Vec<_>>();
        let idx = [0_i32, 4, 8, 12, 16, 20, 24, 29];
        let v = gather_scalar_x86(&a, &idx);

        let expected = idx.map(|i| a[i as usize]);
        assert_eq!(v.as_array(), expected);
    }

    /// An index past the end of the slice panics rather than reading out of
    /// bounds. The bounds check fires before any AVX instruction, so this
    /// case runs on every x86_64 host.
    #[cfg(target_arch = "x86_64")]
    #[test]
    #[should_panic(expected = "index out of bounds")]
    fn test_gather_scalar_x86_rejects_out_of_range_index() {
        let a = (0..8).map(|f| f as f32).collect::<Vec<_>>();
        let idx = [0_i32, 1, 2, 3, 4, 5, 6, 99];
        let _ = gather_scalar_x86(&a, &idx);
    }

    /// `gather` validates before dispatching, so every backend - `vgatherdps`,
    /// the x86 scalar fallback, NEON and the portable array arm - rejects
    /// a bad index identically instead of reading out of bounds.
    #[rstest]
    #[case::past_end(99)]
    #[case::negative(-1)]
    #[should_panic(expected = "out of bounds")]
    fn test_gather_rejects_invalid_index(#[case] bad_index: i32) {
        let a = (0..8).map(|f| f as f32).collect::<Vec<_>>();
        let idx = [0_i32, 1, 2, 3, 4, 5, 6, bad_index];
        let _ = f32x8::gather(&a, &idx);
    }
}

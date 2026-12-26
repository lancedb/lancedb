// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::fmt::Formatter;
use std::ops::{Add, AddAssign, Mul, Sub, SubAssign};

#[cfg(target_arch = "aarch64")]
use std::arch::aarch64::*;
#[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
use std::arch::loongarch64::*;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;
#[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
use std::mem::transmute;

use super::SIMD;

/// 8 of 32-bit `i32` values. Use 256-bit SIMD if possible.
///
/// The x86_64 arm uses AVX2 when it is detected at runtime and portable scalar
/// operations otherwise.
#[allow(non_camel_case_types)]
#[cfg(target_arch = "x86_64")]
#[derive(Clone, Copy)]
pub struct i32x8(pub(crate) __m256i);

/// 8 of 32-bit `i32` values. Use 256-bit SIMD if possible.
#[allow(non_camel_case_types)]
#[cfg(target_arch = "aarch64")]
#[derive(Clone, Copy)]
pub struct i32x8(int32x4x2_t);

/// 8 of 32-bit `i32` values. Use 256-bit SIMD if possible.
#[allow(non_camel_case_types)]
#[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
#[derive(Clone, Copy)]
pub struct i32x8(v8i32);

#[allow(non_camel_case_types)]
#[cfg(simd_fallback)]
#[derive(Clone, Copy)]
pub struct i32x8([i32; 8]);

impl std::fmt::Debug for i32x8 {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut arr = [0; 8];
        // SAFETY: `arr` has 8 elements, exactly matching this store; the active backend satisfies
        // its own target-feature requirements.
        unsafe {
            self.store_unaligned(arr.as_mut_ptr());
        }
        write!(f, "i32x8({:?})", arr)
    }
}

impl From<&[i32]> for i32x8 {
    /// Loads the first 8 values from `value`.
    ///
    /// # Panics
    ///
    /// Panics if `value` contains fewer than 8 values.
    fn from(value: &[i32]) -> Self {
        assert!(
            value.len() >= 8,
            "i32x8 requires at least 8 values, got {}",
            value.len()
        );
        // SAFETY: The assertion above proves that `value` contains at least 8 elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl From<&[i32; 8]> for i32x8 {
    fn from(value: &[i32; 8]) -> Self {
        // SAFETY: `value` is an array of exactly 8 initialized elements.
        unsafe { Self::load_unaligned(value.as_ptr()) }
    }
}

impl SIMD<i32, 8> for i32x8 {
    #[inline]
    fn splat(val: i32) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            // SAFETY: The runtime check above proves AVX2 support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_set1_epi32(val)) }
        } else {
            Self::from(&[val; 8])
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(int32x4x2_t(vdupq_n_s32(val), vdupq_n_s32(val)))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvreplgr2vr_w(val))
        }
        #[cfg(simd_fallback)]
        {
            Self([val; 8])
        }
    }

    #[inline]
    fn zeros() -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            // SAFETY: The runtime check above proves AVX2 support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_setzero_si256()) }
        } else {
            Self::splat(0)
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self::splat(0)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            Self::splat(0)
        }
        #[cfg(simd_fallback)]
        {
            Self::splat(0)
        }
    }

    #[inline]
    unsafe fn load(ptr: *const i32) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees vector alignment and 8 readable elements at `ptr`; this
        // plain-data read requires no additional CPU features.
        unsafe {
            Self(ptr.cast::<__m256i>().read_unaligned())
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self(vld1q_s32_x2(ptr))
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
    unsafe fn load_unaligned(ptr: *const i32) -> Self {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 8 readable elements at `ptr`; this plain-data read permits
        // unaligned addresses.
        unsafe {
            // Treat the register as plain data so this load remains valid on
            // pre-AVX hosts. LLVM still lowers this to an AVX move when AVX is
            // enabled for the caller.
            Self(ptr.cast::<__m256i>().read_unaligned())
        }
        #[cfg(target_arch = "aarch64")]
        {
            Self(vld1q_s32_x2(ptr))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        {
            Self(transmute(lasx_xvld::<0>(transmute(ptr))))
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees that `ptr` is readable for 8 elements; `read_unaligned`
            // requires no alignment.
            unsafe { Self(std::ptr::read_unaligned(ptr as *const [i32; 8])) }
        }
    }

    #[inline]
    unsafe fn store(&self, ptr: *mut i32) {
        self.store_unaligned(ptr)
    }

    unsafe fn store_unaligned(&self, ptr: *mut i32) {
        #[cfg(target_arch = "x86_64")]
        // SAFETY: The caller guarantees 8 writable elements at `ptr`; this plain-data write permits
        // unaligned addresses.
        unsafe {
            ptr.cast::<__m256i>().write_unaligned(self.0);
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: The caller guarantees that `ptr` is writable for 8 elements; NEON stores permit
        // unaligned addresses.
        unsafe {
            vst1q_s32_x2(ptr, self.0)
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            lasx_xvst::<0>(transmute(self.0), transmute(ptr))
        }
        #[cfg(simd_fallback)]
        {
            // SAFETY: The caller guarantees that `ptr` is writable for 8 elements;
            // `write_unaligned` requires no alignment.
            unsafe { std::ptr::write_unaligned(ptr as *mut [i32; 8], self.0) }
        }
    }

    fn reduce_sum(&self) -> i32 {
        #[cfg(target_arch = "x86_64")]
        {
            self.as_array().iter().sum()
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            let sum = vaddq_s32(self.0.0, self.0.1);
            vaddvq_s32(sum)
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

    fn reduce_min(&self) -> i32 {
        todo!()
    }

    fn min(&self, rhs: &Self) -> Self {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            // SAFETY: The runtime check above proves AVX2 support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_min_epi32(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [i32; 8] = std::array::from_fn(|i| lhs[i].min(rhs[i]));
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(int32x4x2_t(
                vminq_s32(self.0.0, rhs.0.0),
                vminq_s32(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvmin_w(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i].min(rhs.0[i])))
        }
    }

    fn find(&self, val: i32) -> Option<i32> {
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
            let tgt = vdupq_n_s32(val);
            let mut arr = [0; 8];
            let mask1 = vceqq_s32(self.0.0, tgt);
            let mask2 = vceqq_s32(self.0.1, tgt);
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

impl Add for i32x8 {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            // SAFETY: The runtime check above proves AVX2 support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_add_epi32(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [i32; 8] = std::array::from_fn(|i| lhs[i].wrapping_add(rhs[i]));
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(int32x4x2_t(
                vaddq_s32(self.0.0, rhs.0.0),
                vaddq_s32(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvadd_w(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i].wrapping_add(rhs.0[i])))
        }
    }
}

impl AddAssign for i32x8 {
    #[inline]
    fn add_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            // SAFETY: The runtime check above proves AVX2 support, and all operands are initialized
            // SIMD registers.
            unsafe {
                self.0 = _mm256_add_epi32(self.0, rhs.0);
            }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [i32; 8] = std::array::from_fn(|i| lhs[i].wrapping_add(rhs[i]));
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vaddq_s32(self.0.0, rhs.0.0);
            self.0.1 = vaddq_s32(self.0.1, rhs.0.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvadd_w(self.0, rhs.0);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..8 {
                self.0[i] = self.0[i].wrapping_add(rhs.0[i]);
            }
        }
    }
}

impl Sub for i32x8 {
    type Output = Self;

    #[inline]
    fn sub(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            // SAFETY: The runtime check above proves AVX2 support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_sub_epi32(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [i32; 8] = std::array::from_fn(|i| lhs[i].wrapping_sub(rhs[i]));
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(int32x4x2_t(
                vsubq_s32(self.0.0, rhs.0.0),
                vsubq_s32(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvsub_w(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i].wrapping_sub(rhs.0[i])))
        }
    }
}

impl SubAssign for i32x8 {
    #[inline]
    fn sub_assign(&mut self, rhs: Self) {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            // SAFETY: The runtime check above proves AVX2 support, and all operands are initialized
            // SIMD registers.
            unsafe {
                self.0 = _mm256_sub_epi32(self.0, rhs.0);
            }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [i32; 8] = std::array::from_fn(|i| lhs[i].wrapping_sub(rhs[i]));
            *self = Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            self.0.0 = vsubq_s32(self.0.0, rhs.0.0);
            self.0.1 = vsubq_s32(self.0.1, rhs.0.1);
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            self.0 = lasx_xvsub_w(self.0, rhs.0);
        }
        #[cfg(simd_fallback)]
        {
            for i in 0..8 {
                self.0[i] = self.0[i].wrapping_sub(rhs.0[i]);
            }
        }
    }
}

impl Mul for i32x8 {
    type Output = Self;

    /// Lane-wise product, keeping the low 32 bits of each result.
    ///
    /// `mul` wraps on overflow rather than panicking the way scalar `i32 * i32`
    /// does in a debug build, and every arm agrees on that: `vpmulld`,
    /// `vmulq_s32`, `lasx_xvmul_w` and `wrapping_mul` each discard the high
    /// half. This is a statement about `mul` alone — `reduce_sum` sums in scalar
    /// `i32` outside aarch64 (so it panics on overflow in a debug build) but
    /// reduces in-register on aarch64, where it wraps.
    ///
    /// Picking a widening variant here is a silent wrong answer, not a compile
    /// error: `_mm256_mul_epi32` (`vpmuldq`) multiplies only the even 32-bit
    /// lanes and writes four 64-bit results, so `[1, 2, ..., 8]` squared came
    /// back as `[1, 0, 9, 0, 25, 0, 49, 0]`.
    #[inline]
    fn mul(self, rhs: Self) -> Self::Output {
        #[cfg(target_arch = "x86_64")]
        if is_x86_feature_detected!("avx2") {
            // SAFETY: The runtime check above proves AVX2 support, and all operands are initialized
            // SIMD registers.
            unsafe { Self(_mm256_mullo_epi32(self.0, rhs.0)) }
        } else {
            let lhs = self.as_array();
            let rhs = rhs.as_array();
            let values: [i32; 8] = std::array::from_fn(|i| lhs[i].wrapping_mul(rhs[i]));
            Self::from(&values)
        }
        #[cfg(target_arch = "aarch64")]
        // SAFETY: NEON is part of the aarch64 baseline, and all operands are initialized SIMD
        // register values.
        unsafe {
            Self(int32x4x2_t(
                vmulq_s32(self.0.0, rhs.0.0),
                vmulq_s32(self.0.1, rhs.0.1),
            ))
        }
        #[cfg(all(target_arch = "loongarch64", not(simd_fallback)))]
        unsafe {
            Self(lasx_xvmul_w(self.0, rhs.0))
        }
        #[cfg(simd_fallback)]
        {
            Self(std::array::from_fn(|i| self.0[i].wrapping_mul(rhs.0[i])))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[test]
    fn test_slice_conversion_rejects_short_input() {
        assert!(std::panic::catch_unwind(|| i32x8::from(&[0; 7][..])).is_err());
    }

    #[test]
    fn test_slice_conversion_uses_cpu_baseline() {
        let values = [1_i32, 2, 3, 4, 5, 6, 7, 8];
        let from_slice = i32x8::from(&values[..]);
        let from_array = i32x8::from(&values);

        assert_eq!(from_slice.as_array(), values);
        assert_eq!(from_array.as_array(), values);

        #[repr(align(32))]
        struct Aligned<T>(T);
        let input = Aligned(values);
        let mut output = Aligned([0; 8]);
        // SAFETY: `Aligned` provides 32-byte alignment, and the input and output arrays contain
        // exactly 8 elements for this load and store.
        unsafe {
            let vector = i32x8::load(input.0.as_ptr());
            vector.store(output.0.as_mut_ptr());
        }
        assert_eq!(output.0, values);
    }

    /// Lane-wise, low-32-bits multiplication is what every arm promises.
    ///
    /// Every case below has to produce a different answer under the widening
    /// `vpmuldq` this file used to call. All-zero *inputs* would not: `vpmuldq`
    /// returns zeros for those too.
    #[rstest]
    #[case::squares([1, 2, 3, 4, 5, 6, 7, 8], [1, 2, 3, 4, 5, 6, 7, 8], [1, 4, 9, 16, 25, 36, 49, 64])]
    #[case::mixed_signs([-3, 7, -3, 7, -3, 7, -3, 7], [7, -3, 7, -3, 7, -3, 7, -3], [-21; 8])]
    #[case::wraps_to_low_32_bits([65536; 8], [65536; 8], [0; 8])]
    fn mul_is_lane_wise(#[case] lhs: [i32; 8], #[case] rhs: [i32; 8], #[case] expected: [i32; 8]) {
        let product = i32x8::from(&lhs) * i32x8::from(&rhs);

        assert_eq!(product.as_array(), expected);

        let left = i32x8::from(&lhs);
        let right = i32x8::from(&rhs);
        let expected_sum = std::array::from_fn(|i| lhs[i].wrapping_add(rhs[i]));
        let expected_diff = std::array::from_fn(|i| lhs[i].wrapping_sub(rhs[i]));
        let expected_min = std::array::from_fn(|i| lhs[i].min(rhs[i]));
        assert_eq!((left + right).as_array(), expected_sum);
        assert_eq!((left - right).as_array(), expected_diff);
        assert_eq!(left.min(&right).as_array(), expected_min);

        let mut assigned = left;
        assigned += right;
        assert_eq!(assigned.as_array(), expected_sum);
        assigned = left;
        assigned -= right;
        assert_eq!(assigned.as_array(), expected_diff);

        let mut overflow = i32x8::splat(i32::MAX);
        overflow += i32x8::splat(1);
        assert_eq!(overflow.as_array(), [i32::MIN; 8]);
        let mut underflow = i32x8::splat(i32::MIN);
        underflow -= i32x8::splat(1);
        assert_eq!(underflow.as_array(), [i32::MAX; 8]);
        assert_eq!(i32x8::splat(lhs[0]).as_array(), [lhs[0]; 8]);
        assert_eq!(i32x8::zeros().as_array(), [0; 8]);
    }
}

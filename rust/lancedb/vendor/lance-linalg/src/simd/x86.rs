// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Reduction helpers shared by the x86_64 AVX kernels in [`crate::distance`].
//!
//! Each distance kernel accumulates into a 256-bit register and folds it down
//! to a scalar once, after the main loop. The fold is identical across
//! `cosine`, `dot`, `l2` and `norm_l2`, so it lives here instead of being
//! copied into each kernel's private `mod x86`.
//!
//! The module itself is `pub(crate)`, which is what keeps these helpers off the
//! public API; the items are `pub` rather than `pub(crate)` only because
//! `clippy::redundant_pub_crate` fires on the narrower visibility.

use std::arch::x86_64::*;

use half::{bf16, f16};

/// Horizontal sum of the eight `f32` lanes of an `__m256`.
///
/// Folds the upper 128-bit lane into the lower one, then reduces the
/// remaining four lanes pairwise. Uses `movehl`/`shuffle` plus scalar adds
/// rather than two `vhaddps`, which is one fewer uop on most cores.
///
/// # Safety
///
/// The host must support AVX. Callers are `#[target_feature]`-annotated
/// kernels that the runtime dispatcher only selects after checking.
#[inline]
#[target_feature(enable = "avx")]
pub unsafe fn hsum256_ps(v: __m256) -> f32 {
    let lo = _mm256_castps256_ps128(v);
    let hi = _mm256_extractf128_ps(v, 1);
    let sum128 = _mm_add_ps(lo, hi);
    let sum64 = _mm_add_ps(sum128, _mm_movehl_ps(sum128, sum128));
    // 0x55 broadcasts lane 1 into lane 0, so the scalar add below lands the
    // last of the four partial sums.
    let sum32 = _mm_add_ss(sum64, _mm_shuffle_ps(sum64, sum64, 0x55));
    _mm_cvtss_f32(sum32)
}

/// Horizontal sum of the four `f64` lanes of an `__m256d`.
///
/// Folds the upper 128-bit lane into the lower one, then adds the remaining
/// pair.
///
/// # Safety
///
/// The host must support AVX. Callers are `#[target_feature]`-annotated
/// kernels that the runtime dispatcher only selects after checking.
#[inline]
#[target_feature(enable = "avx")]
pub unsafe fn hsum256_pd(v: __m256d) -> f64 {
    let lo = _mm256_castpd256_pd128(v);
    let hi = _mm256_extractf128_pd(v, 1);
    let sum128 = _mm_add_pd(lo, hi);
    let sum64 = _mm_add_pd(sum128, _mm_unpackhi_pd(sum128, sum128));
    _mm_cvtsd_f64(sum64)
}

/// Loads 8 `f16` values from `ptr` and widens them to `f32` via F16C.
///
/// # Safety
/// Host must support AVX+F16C and `ptr` must be valid for 8 `f16` values.
#[inline]
#[target_feature(enable = "avx", enable = "f16c")]
pub unsafe fn load_f16x8(ptr: *const f16) -> __m256 {
    // SAFETY: Caller guarantees `ptr` is valid for 8 `f16` values (16 bytes).
    _mm256_cvtph_ps(unsafe { _mm_loadu_si128(ptr.cast()) })
}

/// Loads 8 `bf16` values from `ptr` and widens them to `f32` by shifting each
/// 16-bit lane left by 16 bits.
///
/// # Safety
/// Host must support AVX2 and `ptr` must be valid for 8 `bf16` values.
#[inline]
#[target_feature(enable = "avx2")]
pub unsafe fn load_bf16x8(ptr: *const bf16) -> __m256 {
    // SAFETY: Caller guarantees `ptr` is valid for 8 `bf16` values (16 bytes).
    let raw = unsafe { _mm_loadu_si128(ptr.cast()) };
    _mm256_castsi256_ps(_mm256_slli_epi32::<16>(_mm256_cvtepu16_epi32(raw)))
}

/// Packs horizontal sums of four `__m256` registers into one `__m128`,
/// matching four [`hsum256_ps`] calls bit for bit.
///
/// # Safety
/// Host must support AVX.
#[inline]
#[target_feature(enable = "avx")]
pub unsafe fn hsum4_256_ps(a0: __m256, a1: __m256, a2: __m256, a3: __m256) -> __m128 {
    let c0 = _mm_add_ps(_mm256_castps256_ps128(a0), _mm256_extractf128_ps::<1>(a0));
    let c1 = _mm_add_ps(_mm256_castps256_ps128(a1), _mm256_extractf128_ps::<1>(a1));
    let c2 = _mm_add_ps(_mm256_castps256_ps128(a2), _mm256_extractf128_ps::<1>(a2));
    let c3 = _mm_add_ps(_mm256_castps256_ps128(a3), _mm256_extractf128_ps::<1>(a3));
    let (t0, t1) = (_mm_unpacklo_ps(c0, c1), _mm_unpackhi_ps(c0, c1));
    let (t2, t3) = (_mm_unpacklo_ps(c2, c3), _mm_unpackhi_ps(c2, c3));
    let (r0, r1) = (_mm_movelh_ps(t0, t2), _mm_movehl_ps(t2, t0));
    let (r2, r3) = (_mm_movelh_ps(t1, t3), _mm_movehl_ps(t3, t1));
    // Pair `(r0 + r2) + (r1 + r3)` to match `hsum256_ps`'s `movehl` + `shuffle` order.
    _mm_add_ps(_mm_add_ps(r0, r2), _mm_add_ps(r1, r3))
}

/// Adds horizontal sums of `ROWS` `__m256` registers into `tot` in `f64`,
/// keeping every row bit-identical across tile widths.
///
/// # Safety
/// Host must support AVX.
#[inline]
#[target_feature(enable = "avx")]
pub unsafe fn hsum_add_f64<const ROWS: usize>(tot: &mut [f64; ROWS], v: &[__m256; ROWS]) {
    // SAFETY: AVX is enabled; when `ROWS == 4` both arrays hold 4 elements.
    unsafe {
        if ROWS == 4 {
            let p = v.as_ptr();
            let s = hsum4_256_ps(*p, *p.add(1), *p.add(2), *p.add(3));
            let sum = _mm256_add_pd(_mm256_loadu_pd(tot.as_ptr()), _mm256_cvtps_pd(s));
            _mm256_storeu_pd(tot.as_mut_ptr(), sum);
        } else {
            for r in 0..ROWS {
                tot[r] += hsum256_ps(v[r]) as f64;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rstest::rstest;

    #[rstest]
    #[case::ascending([1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0], 36.0)]
    #[case::negative_lanes([-1.5, 2.0, -3.0, 4.5, 0.0, -0.5, 1.0, 2.5], 5.0)]
    #[case::zeros([0.0; 8], 0.0)]
    #[case::cancelling([1.0, -1.0, 2.0, -2.0, 3.0, -3.0, 4.0, -4.0], 0.0)]
    fn hsum256_ps_sums_every_lane(#[case] lanes: [f32; 8], #[case] expected: f32) {
        if !std::is_x86_feature_detected!("avx") {
            return;
        }
        // SAFETY: AVX was detected above, and `lanes` has exactly eight floats
        // for the unaligned load and horizontal reduction.
        let sum = unsafe { hsum256_ps(_mm256_loadu_ps(lanes.as_ptr())) };
        assert_eq!(sum, expected);
    }

    #[rstest]
    #[case::ascending([1.0, 2.0, 3.0, 4.0], 10.0)]
    #[case::negative_lanes([-1.5, 2.0, -3.0, 4.5], 2.0)]
    #[case::zeros([0.0; 4], 0.0)]
    #[case::cancelling([1.0, -1.0, 2.0, -2.0], 0.0)]
    fn hsum256_pd_sums_every_lane(#[case] lanes: [f64; 4], #[case] expected: f64) {
        if !std::is_x86_feature_detected!("avx") {
            return;
        }
        // SAFETY: AVX was detected above, and `lanes` has exactly four `f64`
        // values for the unaligned load and horizontal reduction.
        let sum = unsafe { hsum256_pd(_mm256_loadu_pd(lanes.as_ptr())) };
        assert_eq!(sum, expected);
    }

    #[test]
    fn f16_load_and_hsum4_match_scalar() {
        if !(std::is_x86_feature_detected!("avx") && std::is_x86_feature_detected!("f16c")) {
            return;
        }
        let rows: [[f16; 8]; 4] = std::array::from_fn(|r| {
            std::array::from_fn(|i| f16::from_f32(((r * 8 + i) as f32 * 0.37).sin() * 2.5))
        });
        // SAFETY: AVX and F16C were detected above, and each row has 8 elements.
        unsafe {
            let v: [__m256; 4] = rows.each_ref().map(|r| load_f16x8(r.as_ptr()));
            let mut packed = [0.0f32; 4];
            _mm_storeu_ps(packed.as_mut_ptr(), hsum4_256_ps(v[0], v[1], v[2], v[3]));
            for i in 0..4 {
                assert_eq!(packed[i].to_bits(), hsum256_ps(v[i]).to_bits());
            }
        }
    }

    #[test]
    fn bf16_load_matches_scalar() {
        if !std::is_x86_feature_detected!("avx2") {
            return;
        }
        let row: [bf16; 8] = [
            bf16::from_f32(0.0),
            bf16::NEG_ZERO,
            bf16::from_f32(-1.5),
            bf16::from_f32(3.25),
            bf16::MIN_POSITIVE,
            bf16::MAX,
            bf16::INFINITY,
            bf16::NEG_INFINITY,
        ];
        let mut got = [0.0f32; 8];
        // SAFETY: AVX2 was detected above, and `row`/`got` have 8 elements.
        unsafe {
            _mm256_storeu_ps(got.as_mut_ptr(), load_bf16x8(row.as_ptr()));
        }
        for (g, b) in got.iter().zip(row.iter()) {
            assert_eq!(g.to_bits(), b.to_f32().to_bits());
        }
    }
}

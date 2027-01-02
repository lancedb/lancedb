// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
use std::arch::aarch64::*;
#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::*;
use std::mem::MaybeUninit;

pub const PERM0: [usize; 16] = [0, 8, 1, 9, 2, 10, 3, 11, 4, 12, 5, 13, 6, 14, 7, 15];
pub const PERM0_INVERSE: [usize; 16] = [0, 2, 4, 6, 8, 10, 12, 14, 1, 3, 5, 7, 9, 11, 13, 15];
pub const BATCH_SIZE: usize = 32;
/// A row sums `2 * code_len` table entries into a `u16`, so a full-range
/// (`0..=u8::MAX`) table fits only up to here: `2 * 128 * u8::MAX == 65280`.
/// Callers that cannot cap their table must use [`sum_4bit_dist_table_u32`].
pub const SAFE_U16_CODE_LEN: usize = 128;

/// Sums row-major 4-bit codes into `u16`s: `(codes, dist_table, code_len,
/// dists)` sums `dists.len()` rows, a multiple of [`BATCH_SIZE`], and
/// initializes every slot of `dists`.
type SumU16Fn = unsafe fn(&[u8], &[u8], usize, &mut [MaybeUninit<u16>]);

lance_core::dispatch! {
    static SUM_U16: Dispatch<SumU16Fn> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[SUM_U16_AVX512, SUM_U16_AVX2, SUM_U16_SCALAR]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[SUM_U16_NEON, SUM_U16_SCALAR]
        }
        #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_endian = "little"))))]
        {
            &[SUM_U16_SCALAR]
        }
    };
}

/// [`SumU16Fn`] widening into `u32`s for arbitrarily wide `code_len`.
type SumU32Fn = unsafe fn(&[u8], &[u8], usize, &mut [MaybeUninit<u32>]);

lance_core::dispatch! {
    static SUM_U32: Dispatch<SumU32Fn> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[SUM_U32_AVX512, SUM_U32_AVX2, SUM_U32_SCALAR]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[SUM_U32_NEON, SUM_U32_SCALAR]
        }
        #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_endian = "little"))))]
        {
            &[SUM_U32_SCALAR]
        }
    };
}

/// [`SumU16Fn`] for the high-accuracy table, which holds `64` bytes per code
/// byte and sums into `u32`s.
type SumHaccFn = unsafe fn(&[u8], &[u8], usize, &mut [MaybeUninit<u32>]);

lance_core::dispatch! {
    static SUM_HACC: Dispatch<SumHaccFn> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[SUM_HACC_AVX512, SUM_HACC_AVX2, SUM_HACC_SCALAR]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[SUM_HACC_NEON, SUM_HACC_SCALAR]
        }
        #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_endian = "little"))))]
        {
            &[SUM_HACC_SCALAR]
        }
    };
}

/// Checks the bounds the row-major kernels rely on to sum `n` rows. Products
/// are checked: a wrapped one would let short slices past the unchecked pointer
/// arithmetic of the SIMD kernels.
#[inline]
fn assert_row_major_bounds(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    table_bytes_per_code: usize,
) {
    assert!(
        n.is_multiple_of(BATCH_SIZE),
        "n = {n} is not a multiple of {BATCH_SIZE}"
    );
    assert!(
        n.checked_mul(code_len)
            .is_some_and(|needed| codes.len() >= needed),
        "codes has {} bytes, fewer than n * code_len = {n} * {code_len}",
        codes.len()
    );
    assert!(
        code_len
            .checked_mul(table_bytes_per_code)
            .is_some_and(|needed| dist_table.len() >= needed),
        "dist_table has {} bytes, fewer than {table_bytes_per_code} * code_len = \
         {table_bytes_per_code} * {code_len}",
        dist_table.len()
    );
}

// This function is used to sum the distance table for 4-bit codes.
// the distance table is a 2D array, that dist_table[i][j] is the distance between the i-th subvector and the code j,
// the distance table is stored as a flat array for better cache locality and SIMD instruction usage.
//
// The codes are organized in the order of PERM0:
// +----------+----+----+----+----+----+----+----+----+----+----+----+----+----+----+----+----+
// | address  |  0 |  1 |  2 |  3 |  4 |  5 |  6 |  7 |  8 |  9 | 10 | 11 | 12 | 13 | 14 | 15 |
// | (bytes)  |    |    |    |    |    |    |    |    |    |    |    |    |    |    |    |    |
// +----------+----+----+----+----+----+----+----+----+----+----+----+----+----+----+----+----+
// | bits 0..3|  0 |  8 |  1 |  9 |  2 | 10 |  3 | 11 |  4 | 12 |  5 | 13 |  6 | 14 |  7 | 15 |
// | bits 4..7| 16 | 24 | 17 | 25 | 18 | 26 | 19 | 27 | 20 | 28 | 21 | 29 | 22 | 30 | 23 | 31 |
// +----------+----+----+----+----+----+----+----+----+----+----+----+----+----+----+----+----+
// so that we can use SIMD instruction (especially _mm256_shuffle_epi8) to do the summation.
/// Sum a quantized 4-bit distance table over row-major codes into `u16`s.
///
/// Sums use wrapping `u16` arithmetic across all scalar and SIMD kernels.
/// Callers that cannot cap their table so every row sum fits in `u16::MAX`
/// (see [`SAFE_U16_CODE_LEN`]) must use [`sum_4bit_dist_table_u32`].
#[inline]
pub fn sum_4bit_dist_table(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [u16],
) {
    // SAFETY: A `u16` slice is also a valid `MaybeUninit<u16>` slice. The
    // dispatched kernels overwrite every slot in `dists[..n]`.
    let dists = unsafe {
        std::slice::from_raw_parts_mut(dists.as_mut_ptr().cast::<MaybeUninit<u16>>(), dists.len())
    };
    sum_4bit_dist_table_uninit(n, code_len, codes, dist_table, dists);
}

/// Sum a 4-bit distance table into potentially uninitialized output storage.
///
/// Every element in `dists[..n]` is initialized before this function returns.
/// Sums use wrapping `u16` arithmetic across all scalar and SIMD kernels;
/// callers with uncapped tables past [`SAFE_U16_CODE_LEN`] must use
/// [`sum_4bit_dist_table_u32_uninit`].
///
/// # Panics
///
/// Unless `n` is a multiple of [`BATCH_SIZE`], `codes` holds at least
/// `n * code_len` bytes, `dist_table` at least `BATCH_SIZE * code_len` bytes
/// and `dists` at least `n` slots.
#[inline]
pub fn sum_4bit_dist_table_uninit(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [MaybeUninit<u16>],
) {
    SUM_U16
        .get()
        .call(codes, dist_table, code_len, &mut dists[..n]);
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(SUM_U16_SCALAR: SumU16Fn)]
    fn sum_u16_scalar(
        codes: &[u8],
        dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u16>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, dist_table, BATCH_SIZE);
        dists.fill(MaybeUninit::new(0));
        // SAFETY: Every slot was initialized immediately above.
        let dists = unsafe { std::slice::from_raw_parts_mut(dists.as_mut_ptr().cast::<u16>(), n) };
        sum_4bit_dist_table_scalar(code_len, &codes[..n * code_len], dist_table, dists);
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx2")]
    #[candidate(SUM_U16_AVX2: SumU16Fn)]
    fn sum_u16_avx2(
        codes: &[u8],
        dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u16>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, dist_table, BATCH_SIZE);
        for i in (0..n).step_by(BATCH_SIZE) {
            // SAFETY: The bounds asserted above cover every load of the batch.
            unsafe {
                sum_dist_table_32bytes_batch_avx2(
                    &codes[i * code_len..(i + BATCH_SIZE) * code_len],
                    dist_table,
                    &mut dists[i..i + BATCH_SIZE],
                )
            }
        }
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx512f", "avx512bw")]
    #[candidate(SUM_U16_AVX512: SumU16Fn)]
    fn sum_u16_avx512(
        codes: &[u8],
        dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u16>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, dist_table, BATCH_SIZE);
        let mut i = 0;
        while i + 2 * BATCH_SIZE <= n {
            // SAFETY: The asserted input bounds cover both code batches and the table; `dists` has
            // 64 slots for the two unaligned 32-slot stores.
            unsafe {
                let (ret_a, ret_b) = sum_dist_table_chunk_pair_avx512(
                    &codes[i * code_len..(i + BATCH_SIZE) * code_len],
                    &codes[(i + BATCH_SIZE) * code_len..(i + 2 * BATCH_SIZE) * code_len],
                    dist_table,
                );
                let out = dists.as_mut_ptr().add(i) as *mut __m512i;
                _mm512_storeu_si512(out, ret_a);
                _mm512_storeu_si512(out.add(1), ret_b);
            }
            i += 2 * BATCH_SIZE;
        }
        if i < n {
            // SAFETY: The bounds asserted above cover every load of the batch.
            unsafe {
                sum_dist_table_32bytes_batch_avx512(
                    &codes[i * code_len..(i + BATCH_SIZE) * code_len],
                    dist_table,
                    &mut dists[i..i + BATCH_SIZE],
                )
            }
        }
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
lance_core::target_kernel! {
    #[target_features("neon")]
    #[candidate(SUM_U16_NEON: SumU16Fn)]
    fn sum_u16_neon(
        codes: &[u8],
        dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u16>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, dist_table, BATCH_SIZE);
        let mut i = 0;
        while i + 2 * BATCH_SIZE <= n {
            // SAFETY: The bounds asserted above cover every load and store of both batches.
            unsafe {
                let (sums_a, sums_b) = sum_dist_table_chunk_pair_neon(
                    &codes[i * code_len..(i + BATCH_SIZE) * code_len],
                    &codes[(i + BATCH_SIZE) * code_len..(i + 2 * BATCH_SIZE) * code_len],
                    dist_table,
                );
                let out_a = dists.as_mut_ptr().add(i).cast::<u16>();
                for (group, sum) in sums_a.into_iter().enumerate() {
                    vst1q_u16(out_a.add(group * 8), sum);
                }
                let out_b = dists.as_mut_ptr().add(i + BATCH_SIZE).cast::<u16>();
                for (group, sum) in sums_b.into_iter().enumerate() {
                    vst1q_u16(out_b.add(group * 8), sum);
                }
            }
            i += 2 * BATCH_SIZE;
        }
        if i < n {
            // SAFETY: The bounds asserted above cover every load and store of the batch.
            unsafe {
                sum_dist_table_32bytes_batch_neon(
                    &codes[i * code_len..(i + BATCH_SIZE) * code_len],
                    dist_table,
                    &mut dists[i..i + BATCH_SIZE],
                )
            }
        }
    }
}

/// Scalar fallback for [`sum_4bit_dist_table`].
///
/// Uses wrapping `u16` arithmetic to match the AVX2, AVX-512, and NEON kernels.
#[inline]
#[allow(unused)]
pub fn sum_4bit_dist_table_scalar(
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [u16],
) {
    if code_len == 0 {
        dists.fill(0);
        return;
    }

    let num_full_vectors = codes.len() / (BATCH_SIZE * code_len) * BATCH_SIZE;
    dists[..num_full_vectors].fill(0);

    for (vec_block_idx, blocks) in codes.chunks_exact(BATCH_SIZE * code_len).enumerate() {
        for (sub_vec_idx, block) in blocks.as_chunks::<BATCH_SIZE>().0.iter().enumerate() {
            let current_dist_table = &dist_table[sub_vec_idx * 2 * 16..(sub_vec_idx * 2 + 1) * 16];
            let next_dist_table =
                &dist_table[(sub_vec_idx * 2 + 1) * 16..(sub_vec_idx * 2 + 2) * 16];

            for j in 0..16 {
                let low_current_code = (block[j] & 0x0F) as usize;
                let high_current_code = (block[j] >> 4) as usize;
                let low_next_code = (block[j + 16] & 0x0F) as usize;
                let high_next_code = (block[j + 16] >> 4) as usize;

                let lower_id = vec_block_idx * BATCH_SIZE + PERM0[j];
                let higher_id = vec_block_idx * BATCH_SIZE + PERM0[j] + 16;
                dists[lower_id] = dists[lower_id]
                    .wrapping_add(current_dist_table[low_current_code] as u16)
                    .wrapping_add(next_dist_table[low_next_code] as u16);
                dists[higher_id] = dists[higher_id]
                    .wrapping_add(current_dist_table[high_current_code] as u16)
                    .wrapping_add(next_dist_table[high_next_code] as u16);
            }
        }
    }
}

/// [`sum_4bit_dist_table`] with an accumulator wide enough for any `code_len`:
/// the codes are summed in chunks of [`SAFE_U16_CODE_LEN`] through the same
/// `u16` kernels, and each chunk is widened into the output.
#[inline]
pub fn sum_4bit_dist_table_u32(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [u32],
) {
    // SAFETY: A `u32` slice is also a valid `MaybeUninit<u32>` slice. The
    // chunk loop overwrites every slot in `dists[..n]`.
    let dists = unsafe {
        std::slice::from_raw_parts_mut(dists.as_mut_ptr().cast::<MaybeUninit<u32>>(), dists.len())
    };
    sum_4bit_dist_table_u32_uninit(n, code_len, codes, dist_table, dists);
}

/// Sum a 4-bit distance table into potentially uninitialized `u32` output.
///
/// Every element in `dists[..n]` is initialized before this function returns.
///
/// # Panics
///
/// Unless `n` is a multiple of [`BATCH_SIZE`], `codes` holds at least
/// `n * code_len` bytes, `dist_table` at least `BATCH_SIZE * code_len` bytes
/// and `dists` at least `n` slots.
#[inline]
pub fn sum_4bit_dist_table_u32_uninit(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [MaybeUninit<u32>],
) {
    SUM_U32
        .get()
        .call(codes, dist_table, code_len, &mut dists[..n]);
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(SUM_U32_SCALAR: SumU32Fn)]
    fn sum_u32_scalar(
        codes: &[u8],
        dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u32>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, dist_table, BATCH_SIZE);
        if code_len == 0 {
            dists.fill(MaybeUninit::new(0));
            return;
        }
        let sum_u16 = SUM_U16.get();
        for i in (0..n).step_by(BATCH_SIZE) {
            let batch_codes = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            let mut sums = [0u32; BATCH_SIZE];
            for chunk_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let chunk_end = (chunk_start + SAFE_U16_CODE_LEN).min(code_len);
                let bytes = chunk_start * BATCH_SIZE..chunk_end * BATCH_SIZE;
                let mut chunk_dists = [MaybeUninit::<u16>::uninit(); BATCH_SIZE];
                sum_u16.call(
                    &batch_codes[bytes.clone()],
                    &dist_table[bytes],
                    chunk_end - chunk_start,
                    &mut chunk_dists,
                );
                // SAFETY: The `SUM_U16` kernel initializes every one of the `BATCH_SIZE` temporary
                // output slots before this view is created.
                let chunk_dists = unsafe {
                    std::slice::from_raw_parts(chunk_dists.as_ptr().cast::<u16>(), BATCH_SIZE)
                };
                sums.iter_mut()
                    .zip(chunk_dists.iter())
                    .for_each(|(sum, chunk_dist)| *sum = sum.wrapping_add(*chunk_dist as u32));
            }
            dists[i..i + BATCH_SIZE]
                .iter_mut()
                .zip(sums.iter())
                .for_each(|(dist, sum)| {
                    dist.write(*sum);
                });
        }
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx2")]
    #[candidate(SUM_U32_AVX2: SumU32Fn)]
    fn sum_u32_avx2(
        codes: &[u8],
        dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u32>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, dist_table, BATCH_SIZE);
        if code_len == 0 {
            dists.fill(MaybeUninit::new(0));
            return;
        }
        for i in (0..n).step_by(BATCH_SIZE) {
            let batch_codes = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            let mut sum0 = _mm256_setzero_si256();
            let mut sum1 = _mm256_setzero_si256();
            let mut sum2 = _mm256_setzero_si256();
            let mut sum3 = _mm256_setzero_si256();
            for chunk_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let chunk_end = (chunk_start + SAFE_U16_CODE_LEN).min(code_len);
                let bytes = chunk_start * BATCH_SIZE..chunk_end * BATCH_SIZE;
                let mut chunk_dists = [MaybeUninit::<u16>::uninit(); BATCH_SIZE];
                // SAFETY: the chunk slices satisfy the asserted kernel bounds;
                // the kernel initializes all 32 `u16` slots before the four loads.
                unsafe {
                    sum_dist_table_32bytes_batch_avx2(
                        &batch_codes[bytes.clone()],
                        &dist_table[bytes],
                        &mut chunk_dists,
                    );
                    let ptr = chunk_dists.as_ptr() as *const __m128i;
                    sum0 = _mm256_add_epi32(sum0, _mm256_cvtepu16_epi32(_mm_loadu_si128(ptr)));
                    sum1 = _mm256_add_epi32(sum1, _mm256_cvtepu16_epi32(_mm_loadu_si128(ptr.add(1))));
                    sum2 = _mm256_add_epi32(sum2, _mm256_cvtepu16_epi32(_mm_loadu_si128(ptr.add(2))));
                    sum3 = _mm256_add_epi32(sum3, _mm256_cvtepu16_epi32(_mm_loadu_si128(ptr.add(3))));
                }
            }
            // SAFETY: `i + BATCH_SIZE <= n`, so the four unaligned stores initialize exactly 32
            // `u32` output slots.
            unsafe {
                let out = dists.as_mut_ptr().add(i) as *mut __m256i;
                _mm256_storeu_si256(out, sum0);
                _mm256_storeu_si256(out.add(1), sum1);
                _mm256_storeu_si256(out.add(2), sum2);
                _mm256_storeu_si256(out.add(3), sum3);
            }
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn sum_dist_table_chunk_pair_avx512(
    codes_a: &[u8],
    codes_b: &[u8],
    dist_table: &[u8],
) -> (__m512i, __m512i) {
    let low_mask = _mm512_set1_epi8(0x0f);
    let mut a0 = _mm512_setzero_si512();
    let mut a1 = _mm512_setzero_si512();
    let mut a2 = _mm512_setzero_si512();
    let mut a3 = _mm512_setzero_si512();
    let mut b0 = _mm512_setzero_si512();
    let mut b1 = _mm512_setzero_si512();
    let mut b2 = _mm512_setzero_si512();
    let mut b3 = _mm512_setzero_si512();

    let len = codes_a.len();
    let full64 = len & !63;
    let mut i = 0;
    while i < full64 {
        let lut = _mm512_loadu_si512(dist_table.as_ptr().add(i) as *const __m512i);
        let ca = _mm512_loadu_si512(codes_a.as_ptr().add(i) as *const __m512i);
        let cb = _mm512_loadu_si512(codes_b.as_ptr().add(i) as *const __m512i);

        let loa = _mm512_and_si512(ca, low_mask);
        let hia = _mm512_and_si512(_mm512_srli_epi16::<4>(ca), low_mask);
        let lob = _mm512_and_si512(cb, low_mask);
        let hib = _mm512_and_si512(_mm512_srli_epi16::<4>(cb), low_mask);

        let r_loa = _mm512_shuffle_epi8(lut, loa);
        let r_hia = _mm512_shuffle_epi8(lut, hia);
        let r_lob = _mm512_shuffle_epi8(lut, lob);
        let r_hib = _mm512_shuffle_epi8(lut, hib);

        a0 = _mm512_add_epi16(a0, r_loa);
        a1 = _mm512_add_epi16(a1, _mm512_srli_epi16::<8>(r_loa));
        a2 = _mm512_add_epi16(a2, r_hia);
        a3 = _mm512_add_epi16(a3, _mm512_srli_epi16::<8>(r_hia));

        b0 = _mm512_add_epi16(b0, r_lob);
        b1 = _mm512_add_epi16(b1, _mm512_srli_epi16::<8>(r_lob));
        b2 = _mm512_add_epi16(b2, r_hib);
        b3 = _mm512_add_epi16(b3, _mm512_srli_epi16::<8>(r_hib));

        i += 64;
    }
    if i < len {
        let load_mask: __mmask64 = (1u64 << (len - i)) - 1;
        let lut = _mm512_maskz_loadu_epi8(load_mask, dist_table.as_ptr().add(i) as *const i8);
        let ca = _mm512_maskz_loadu_epi8(load_mask, codes_a.as_ptr().add(i) as *const i8);
        let cb = _mm512_maskz_loadu_epi8(load_mask, codes_b.as_ptr().add(i) as *const i8);

        let loa = _mm512_and_si512(ca, low_mask);
        let hia = _mm512_and_si512(_mm512_srli_epi16::<4>(ca), low_mask);
        let lob = _mm512_and_si512(cb, low_mask);
        let hib = _mm512_and_si512(_mm512_srli_epi16::<4>(cb), low_mask);

        let r_loa = _mm512_shuffle_epi8(lut, loa);
        let r_hia = _mm512_shuffle_epi8(lut, hia);
        let r_lob = _mm512_shuffle_epi8(lut, lob);
        let r_hib = _mm512_shuffle_epi8(lut, hib);

        a0 = _mm512_add_epi16(a0, r_loa);
        a1 = _mm512_add_epi16(a1, _mm512_srli_epi16::<8>(r_loa));
        a2 = _mm512_add_epi16(a2, r_hia);
        a3 = _mm512_add_epi16(a3, _mm512_srli_epi16::<8>(r_hia));

        b0 = _mm512_add_epi16(b0, r_lob);
        b1 = _mm512_add_epi16(b1, _mm512_srli_epi16::<8>(r_lob));
        b2 = _mm512_add_epi16(b2, r_hib);
        b3 = _mm512_add_epi16(b3, _mm512_srli_epi16::<8>(r_hib));
    }

    let fold = |x0: __m512i, x1: __m512i, x2: __m512i, x3: __m512i| -> __m512i {
        let x0 = _mm512_sub_epi16(x0, _mm512_slli_epi16::<8>(x1));
        let x2 = _mm512_sub_epi16(x2, _mm512_slli_epi16::<8>(x3));
        let r1 = _mm512_add_epi16(
            _mm512_mask_blend_epi64(0xF0, x0, x1),
            _mm512_shuffle_i64x2::<0x4E>(x0, x1),
        );
        let r2 = _mm512_add_epi16(
            _mm512_mask_blend_epi64(0xF0, x2, x3),
            _mm512_shuffle_i64x2::<0x4E>(x2, x3),
        );
        _mm512_add_epi16(
            _mm512_shuffle_i64x2::<0x88>(r1, r2),
            _mm512_shuffle_i64x2::<0xDD>(r1, r2),
        )
    };
    (fold(a0, a1, a2, a3), fold(b0, b1, b2, b3))
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx512f", "avx512bw")]
    #[candidate(SUM_U32_AVX512: SumU32Fn)]
    fn sum_u32_avx512(
        codes: &[u8],
        dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u32>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, dist_table, BATCH_SIZE);
        if code_len == 0 {
            dists.fill(MaybeUninit::new(0));
            return;
        }
        let mut i = 0;
        while i + 2 * BATCH_SIZE <= n {
            let batch_a = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            let batch_b = &codes[(i + BATCH_SIZE) * code_len..(i + 2 * BATCH_SIZE) * code_len];
            let mut sum_a_lo = _mm512_setzero_si512();
            let mut sum_a_hi = _mm512_setzero_si512();
            let mut sum_b_lo = _mm512_setzero_si512();
            let mut sum_b_hi = _mm512_setzero_si512();
            for chunk_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let chunk_end = (chunk_start + SAFE_U16_CODE_LEN).min(code_len);
                let bytes = chunk_start * BATCH_SIZE..chunk_end * BATCH_SIZE;
                // SAFETY: The chunk slices satisfy the kernel input bounds, and the dispatch
                // candidate provides its AVX-512 features.
                let (ret_a, ret_b) = unsafe {
                    sum_dist_table_chunk_pair_avx512(
                        &batch_a[bytes.clone()],
                        &batch_b[bytes.clone()],
                        &dist_table[bytes],
                    )
                };
                sum_a_lo = _mm512_add_epi32(
                    sum_a_lo,
                    _mm512_cvtepu16_epi32(_mm512_castsi512_si256(ret_a)),
                );
                sum_a_hi = _mm512_add_epi32(
                    sum_a_hi,
                    _mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64::<1>(ret_a)),
                );
                sum_b_lo = _mm512_add_epi32(
                    sum_b_lo,
                    _mm512_cvtepu16_epi32(_mm512_castsi512_si256(ret_b)),
                );
                sum_b_hi = _mm512_add_epi32(
                    sum_b_hi,
                    _mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64::<1>(ret_b)),
                );
            }
            // SAFETY: The batch loop bounds reserve all output slots written by these unaligned
            // AVX-512 stores.
            unsafe {
                let out = dists.as_mut_ptr().add(i) as *mut __m512i;
                _mm512_storeu_si512(out, sum_a_lo);
                _mm512_storeu_si512(out.add(1), sum_a_hi);
                _mm512_storeu_si512(out.add(2), sum_b_lo);
                _mm512_storeu_si512(out.add(3), sum_b_hi);
            }
            i += 2 * BATCH_SIZE;
        }
        if i < n {
            let batch_codes = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            let mut sum_lo = _mm512_setzero_si512();
            let mut sum_hi = _mm512_setzero_si512();
            for chunk_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let chunk_end = (chunk_start + SAFE_U16_CODE_LEN).min(code_len);
                let bytes = chunk_start * BATCH_SIZE..chunk_end * BATCH_SIZE;
                // SAFETY: The chunk slices satisfy the kernel input bounds, and the dispatch
                // candidate provides its AVX-512 features.
                let ret = unsafe {
                    sum_dist_table_chunk_avx512(&batch_codes[bytes.clone()], &dist_table[bytes])
                };
                let lo = _mm512_cvtepu16_epi32(_mm512_castsi512_si256(ret));
                let hi = _mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64::<1>(ret));
                sum_lo = _mm512_add_epi32(sum_lo, lo);
                sum_hi = _mm512_add_epi32(sum_hi, hi);
            }
            // SAFETY: The batch loop bounds reserve all output slots written by these unaligned
            // AVX-512 stores.
            unsafe {
                let out = dists.as_mut_ptr().add(i) as *mut __m512i;
                _mm512_storeu_si512(out, sum_lo);
                _mm512_storeu_si512(out.add(1), sum_hi);
            }
        }
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
lance_core::target_kernel! {
    #[target_features("neon")]
    #[candidate(SUM_U32_NEON: SumU32Fn)]
    fn sum_u32_neon(
        codes: &[u8],
        dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u32>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, dist_table, BATCH_SIZE);
        if code_len == 0 {
            dists.fill(MaybeUninit::new(0));
            return;
        }
        let mut i = 0;
        while i + 2 * BATCH_SIZE <= n {
            let batch_a = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            let batch_b = &codes[(i + BATCH_SIZE) * code_len..(i + 2 * BATCH_SIZE) * code_len];
            for chunk_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let chunk_end = (chunk_start + SAFE_U16_CODE_LEN).min(code_len);
                let bytes = chunk_start * BATCH_SIZE..chunk_end * BATCH_SIZE;
                // SAFETY: The bounds asserted above cover every load and store of both batches.
                unsafe {
                    let (chunk_a, chunk_b) = sum_dist_table_chunk_pair_neon(
                        &batch_a[bytes.clone()],
                        &batch_b[bytes.clone()],
                        &dist_table[bytes],
                    );
                    if chunk_start == 0 {
                        write_u16_chunk_as_u32_neon::<false>(chunk_a, &mut dists[i..i + BATCH_SIZE]);
                        write_u16_chunk_as_u32_neon::<false>(
                            chunk_b,
                            &mut dists[i + BATCH_SIZE..i + 2 * BATCH_SIZE],
                        );
                    } else {
                        write_u16_chunk_as_u32_neon::<true>(chunk_a, &mut dists[i..i + BATCH_SIZE]);
                        write_u16_chunk_as_u32_neon::<true>(
                            chunk_b,
                            &mut dists[i + BATCH_SIZE..i + 2 * BATCH_SIZE],
                        );
                    }
                }
            }
            i += 2 * BATCH_SIZE;
        }
        if i < n {
            let batch_codes = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            for chunk_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let chunk_end = (chunk_start + SAFE_U16_CODE_LEN).min(code_len);
                let bytes = chunk_start * BATCH_SIZE..chunk_end * BATCH_SIZE;
                // SAFETY: The bounds asserted above cover every load and store of the batch.
                unsafe {
                    let chunk = sum_dist_table_chunk_neon(
                        &batch_codes[bytes.clone()],
                        &dist_table[bytes],
                    );
                    if chunk_start == 0 {
                        write_u16_chunk_as_u32_neon::<false>(chunk, &mut dists[i..i + BATCH_SIZE]);
                    } else {
                        write_u16_chunk_as_u32_neon::<true>(chunk, &mut dists[i..i + BATCH_SIZE]);
                    }
                }
            }
        }
    }
}

#[inline]
#[allow(unused)]
pub fn sum_4bit_dist_table_u16(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u16],
    dists: &mut [u32],
) {
    debug_assert!(n.is_multiple_of(BATCH_SIZE));
    debug_assert!(dists.len() >= n);
    debug_assert!(codes.len() >= n * code_len);
    sum_4bit_dist_table_u16_scalar(
        code_len,
        &codes[..n * code_len],
        dist_table,
        &mut dists[..n],
    );
}

#[inline]
pub fn transfer_4bit_dist_table_u16(dist_table: &[u16], hacc_dist_table: &mut Vec<u8>) {
    debug_assert!(dist_table.len().is_multiple_of(32));

    let num_tables = dist_table.len() / 16;
    hacc_dist_table.clear();
    hacc_dist_table.resize(dist_table.len() * 2, 0);

    for table_idx in 0..num_tables {
        let table = &dist_table[table_idx * 16..(table_idx + 1) * 16];
        let low_offset = (table_idx / 2) * 64 + (table_idx % 2) * 16;
        let high_offset = low_offset + 32;
        for (code, value) in table.iter().enumerate() {
            hacc_dist_table[low_offset + code] = *value as u8;
            hacc_dist_table[high_offset + code] = (value >> 8) as u8;
        }
    }
}

#[inline]
pub fn sum_4bit_hacc_dist_table(
    n: usize,
    code_len: usize,
    codes: &[u8],
    hacc_dist_table: &[u8],
    dists: &mut [u32],
) {
    // SAFETY: A `u32` slice is also a valid `MaybeUninit<u32>` slice. The
    // dispatched kernels overwrite every slot in `dists[..n]`.
    let dists = unsafe {
        std::slice::from_raw_parts_mut(dists.as_mut_ptr().cast::<MaybeUninit<u32>>(), dists.len())
    };
    sum_4bit_hacc_dist_table_uninit(n, code_len, codes, hacc_dist_table, dists);
}

/// Sum a high-accuracy 4-bit distance table into uninitialized output storage.
///
/// Every element in `dists[..n]` is initialized before this function returns.
///
/// # Panics
///
/// Unless `n` is a multiple of [`BATCH_SIZE`], `codes` holds at least
/// `n * code_len` bytes, `hacc_dist_table` at least `code_len * 64` bytes and
/// `dists` at least `n` slots.
#[inline]
pub fn sum_4bit_hacc_dist_table_uninit(
    n: usize,
    code_len: usize,
    codes: &[u8],
    hacc_dist_table: &[u8],
    dists: &mut [MaybeUninit<u32>],
) {
    SUM_HACC
        .get()
        .call(codes, hacc_dist_table, code_len, &mut dists[..n]);
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(SUM_HACC_SCALAR: SumHaccFn)]
    fn sum_hacc_scalar(
        codes: &[u8],
        hacc_dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u32>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, hacc_dist_table, 64);
        dists.fill(MaybeUninit::new(0));
        // SAFETY: Every slot was initialized immediately above.
        let dists = unsafe { std::slice::from_raw_parts_mut(dists.as_mut_ptr().cast::<u32>(), n) };
        sum_4bit_hacc_dist_table_scalar(code_len, &codes[..n * code_len], hacc_dist_table, dists);
    }
}

#[inline]
#[allow(unused)]
pub fn sum_4bit_hacc_dist_table_scalar(
    code_len: usize,
    codes: &[u8],
    hacc_dist_table: &[u8],
    dists: &mut [u32],
) {
    if code_len == 0 {
        dists.fill(0);
        return;
    }

    let num_full_vectors = codes.len() / (BATCH_SIZE * code_len) * BATCH_SIZE;
    dists[..num_full_vectors].fill(0);

    for (vec_block_idx, blocks) in codes.chunks_exact(BATCH_SIZE * code_len).enumerate() {
        for (sub_vec_idx, block) in blocks.as_chunks::<BATCH_SIZE>().0.iter().enumerate() {
            let table_offset = sub_vec_idx * 64;
            let current_low = &hacc_dist_table[table_offset..table_offset + 16];
            let next_low = &hacc_dist_table[table_offset + 16..table_offset + 32];
            let current_high = &hacc_dist_table[table_offset + 32..table_offset + 48];
            let next_high = &hacc_dist_table[table_offset + 48..table_offset + 64];

            for j in 0..16 {
                let low_current_code = (block[j] & 0x0F) as usize;
                let high_current_code = (block[j] >> 4) as usize;
                let low_next_code = (block[j + 16] & 0x0F) as usize;
                let high_next_code = (block[j + 16] >> 4) as usize;

                let lower_id = vec_block_idx * BATCH_SIZE + PERM0[j];
                let higher_id = lower_id + 16;
                dists[lower_id] = dists[lower_id].wrapping_add(
                    ((current_high[low_current_code] as u32) << 8)
                        + current_low[low_current_code] as u32
                        + ((next_high[low_next_code] as u32) << 8)
                        + next_low[low_next_code] as u32,
                );
                dists[higher_id] = dists[higher_id].wrapping_add(
                    ((current_high[high_current_code] as u32) << 8)
                        + current_low[high_current_code] as u32
                        + ((next_high[high_next_code] as u32) << 8)
                        + next_low[high_next_code] as u32,
                );
            }
        }
    }
}

#[inline]
#[allow(unused)]
pub fn sum_4bit_dist_table_u16_scalar(
    code_len: usize,
    codes: &[u8],
    dist_table: &[u16],
    dists: &mut [u32],
) {
    if code_len == 0 {
        dists.fill(0);
        return;
    }

    let num_full_vectors = codes.len() / (BATCH_SIZE * code_len) * BATCH_SIZE;
    dists[..num_full_vectors].fill(0);

    for (vec_block_idx, blocks) in codes.chunks_exact(BATCH_SIZE * code_len).enumerate() {
        for (sub_vec_idx, block) in blocks.as_chunks::<BATCH_SIZE>().0.iter().enumerate() {
            let current_dist_table = &dist_table[sub_vec_idx * 2 * 16..(sub_vec_idx * 2 + 1) * 16];
            let next_dist_table =
                &dist_table[(sub_vec_idx * 2 + 1) * 16..(sub_vec_idx * 2 + 2) * 16];

            for j in 0..16 {
                let low_current_code = (block[j] & 0x0F) as usize;
                let high_current_code = (block[j] >> 4) as usize;
                let low_next_code = (block[j + 16] & 0x0F) as usize;
                let high_next_code = (block[j + 16] >> 4) as usize;

                let lower_id = vec_block_idx * BATCH_SIZE + PERM0[j];
                let higher_id = lower_id + 16;
                dists[lower_id] = dists[lower_id]
                    .wrapping_add(current_dist_table[low_current_code] as u32)
                    .wrapping_add(next_dist_table[low_next_code] as u32);
                dists[higher_id] = dists[higher_id]
                    .wrapping_add(current_dist_table[high_current_code] as u32)
                    .wrapping_add(next_dist_table[high_next_code] as u32);
            }
        }
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx512f", "avx512bw")]
    #[candidate(SUM_HACC_AVX512: SumHaccFn)]
    fn sum_hacc_avx512(
        codes: &[u8],
        hacc_dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u32>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, hacc_dist_table, 64);
        if code_len == 0 {
            dists.fill(MaybeUninit::new(0));
            return;
        }
        let low_mask = _mm512_set1_epi8(0x0f);
        for i in (0..n).step_by(BATCH_SIZE) {
            let batch_codes = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            let mut sum_lo = _mm512_setzero_si512();
            let mut sum_hi = _mm512_setzero_si512();
            for code_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let code_end = (code_start + SAFE_U16_CODE_LEN).min(code_len);
                let mut low_accu0 = _mm512_setzero_si512();
                let mut low_accu1 = _mm512_setzero_si512();
                let mut low_accu2 = _mm512_setzero_si512();
                let mut low_accu3 = _mm512_setzero_si512();
                let mut high_accu0 = _mm512_setzero_si512();
                let mut high_accu1 = _mm512_setzero_si512();
                let mut high_accu2 = _mm512_setzero_si512();
                let mut high_accu3 = _mm512_setzero_si512();

                let mut c_idx = code_start;
                while c_idx + 2 <= code_end {
                    // SAFETY: The two-column loop and asserted bounds cover the 64-byte code load
                    // and both 64-byte table loads.
                    unsafe {
                        let c = _mm512_loadu_si512(batch_codes.as_ptr().add(c_idx * 32) as *const __m512i);
                        let lo = _mm512_and_si512(c, low_mask);
                        let hi = _mm512_and_si512(_mm512_srli_epi16::<4>(c), low_mask);
                        // Table for c_idx has [lo0(32B), hi0(32B)]; c_idx+1 has [lo1(32B), hi1(32B)].
                        let t0 = _mm512_loadu_si512(hacc_dist_table.as_ptr().add(c_idx * 64) as *const __m512i);
                        let t1 = _mm512_loadu_si512(hacc_dist_table.as_ptr().add((c_idx + 1) * 64) as *const __m512i);
                        let lut_low = _mm512_inserti64x4::<1>(t0, _mm512_castsi512_si256(t1));
                        let lut_high = _mm512_inserti64x4::<0>(t1, _mm512_extracti64x4_epi64::<1>(t0));

                        let r_lo_low = _mm512_shuffle_epi8(lut_low, lo);
                        let r_hi_low = _mm512_shuffle_epi8(lut_low, hi);
                        low_accu0 = _mm512_add_epi16(low_accu0, r_lo_low);
                        low_accu1 = _mm512_add_epi16(low_accu1, _mm512_srli_epi16::<8>(r_lo_low));
                        low_accu2 = _mm512_add_epi16(low_accu2, r_hi_low);
                        low_accu3 = _mm512_add_epi16(low_accu3, _mm512_srli_epi16::<8>(r_hi_low));

                        let r_lo_high = _mm512_shuffle_epi8(lut_high, lo);
                        let r_hi_high = _mm512_shuffle_epi8(lut_high, hi);
                        high_accu0 = _mm512_add_epi16(high_accu0, r_lo_high);
                        high_accu1 = _mm512_add_epi16(high_accu1, _mm512_srli_epi16::<8>(r_lo_high));
                        high_accu2 = _mm512_add_epi16(high_accu2, r_hi_high);
                        high_accu3 = _mm512_add_epi16(high_accu3, _mm512_srli_epi16::<8>(r_hi_high));
                    }
                    c_idx += 2;
                }
                if c_idx < code_end {
                    // SAFETY: One code column remains, and each masked load reads exactly its
                    // 32-byte code or table half.
                    unsafe {
                        let mask32: __mmask64 = 0x0000_0000_FFFF_FFFF;
                        let c = _mm512_maskz_loadu_epi8(mask32, batch_codes.as_ptr().add(c_idx * 32) as *const i8);
                        let lo = _mm512_and_si512(c, low_mask);
                        let hi = _mm512_and_si512(_mm512_srli_epi16::<4>(c), low_mask);
                        let lut_low = _mm512_maskz_loadu_epi8(mask32, hacc_dist_table.as_ptr().add(c_idx * 64) as *const i8);
                        let lut_high = _mm512_maskz_loadu_epi8(mask32, hacc_dist_table.as_ptr().add(c_idx * 64 + 32) as *const i8);

                        let r_lo_low = _mm512_shuffle_epi8(lut_low, lo);
                        let r_hi_low = _mm512_shuffle_epi8(lut_low, hi);
                        low_accu0 = _mm512_add_epi16(low_accu0, r_lo_low);
                        low_accu1 = _mm512_add_epi16(low_accu1, _mm512_srli_epi16::<8>(r_lo_low));
                        low_accu2 = _mm512_add_epi16(low_accu2, r_hi_low);
                        low_accu3 = _mm512_add_epi16(low_accu3, _mm512_srli_epi16::<8>(r_hi_low));

                        let r_lo_high = _mm512_shuffle_epi8(lut_high, lo);
                        let r_hi_high = _mm512_shuffle_epi8(lut_high, hi);
                        high_accu0 = _mm512_add_epi16(high_accu0, r_lo_high);
                        high_accu1 = _mm512_add_epi16(high_accu1, _mm512_srli_epi16::<8>(r_lo_high));
                        high_accu2 = _mm512_add_epi16(high_accu2, r_hi_high);
                        high_accu3 = _mm512_add_epi16(high_accu3, _mm512_srli_epi16::<8>(r_hi_high));
                    }
                }

                let fold = |a0: __m512i, a1: __m512i, a2: __m512i, a3: __m512i| -> __m512i {
                    let a0 = _mm512_sub_epi16(a0, _mm512_slli_epi16::<8>(a1));
                    let a2 = _mm512_sub_epi16(a2, _mm512_slli_epi16::<8>(a3));
                    let r1 = _mm512_add_epi16(
                        _mm512_mask_blend_epi64(0xF0, a0, a1),
                        _mm512_shuffle_i64x2::<0x4E>(a0, a1),
                    );
                    let r2 = _mm512_add_epi16(
                        _mm512_mask_blend_epi64(0xF0, a2, a3),
                        _mm512_shuffle_i64x2::<0x4E>(a2, a3),
                    );
                    _mm512_add_epi16(
                        _mm512_shuffle_i64x2::<0x88>(r1, r2),
                        _mm512_shuffle_i64x2::<0xDD>(r1, r2),
                    )
                };
                let low_u16 = fold(low_accu0, low_accu1, low_accu2, low_accu3);
                let high_u16 = fold(high_accu0, high_accu1, high_accu2, high_accu3);

                let low_lo = _mm512_cvtepu16_epi32(_mm512_castsi512_si256(low_u16));
                let low_hi = _mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64::<1>(low_u16));
                let high_lo = _mm512_slli_epi32::<8>(_mm512_cvtepu16_epi32(_mm512_castsi512_si256(high_u16)));
                let high_hi = _mm512_slli_epi32::<8>(_mm512_cvtepu16_epi32(_mm512_extracti64x4_epi64::<1>(high_u16)));
                sum_lo = _mm512_add_epi32(sum_lo, _mm512_add_epi32(low_lo, high_lo));
                sum_hi = _mm512_add_epi32(sum_hi, _mm512_add_epi32(low_hi, high_hi));
            }
            // SAFETY: `i + BATCH_SIZE <= n`, so the two unaligned stores
            // initialize exactly 32 `u32` output slots; AVX-512 is enabled.
            unsafe {
                let out = dists.as_mut_ptr().add(i) as *mut __m512i;
                _mm512_storeu_si512(out, sum_lo);
                _mm512_storeu_si512(out.add(1), sum_hi);
            }
        }
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx2")]
    #[candidate(SUM_HACC_AVX2: SumHaccFn)]
    fn sum_hacc_avx2(
        codes: &[u8],
        hacc_dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u32>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, hacc_dist_table, 64);
        for i in (0..n).step_by(BATCH_SIZE) {
            let batch_codes = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            let batch_dists = &mut dists[i..i + BATCH_SIZE];

            if code_len == 0 {
                batch_dists.fill(MaybeUninit::new(0));
                continue;
            }

            for code_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let code_end = (code_start + SAFE_U16_CODE_LEN).min(code_len);
                let code_range = code_start * BATCH_SIZE..code_end * BATCH_SIZE;
                let table_range = code_start * 64..code_end * 64;
                if code_start == 0 {
                    // SAFETY: The bounds asserted above cover every load of the chunk.
                    unsafe {
                        sum_hacc_dist_table_32bytes_batch_avx2(
                            &batch_codes[code_range],
                            &hacc_dist_table[table_range],
                            batch_dists,
                        );
                    }
                } else {
                    let mut chunk_dists = [MaybeUninit::<u32>::uninit(); BATCH_SIZE];
                    // SAFETY: The chunk slices satisfy the asserted kernel bounds, and the kernel
                    // initializes all 32 temporary output slots.
                    unsafe {
                        sum_hacc_dist_table_32bytes_batch_avx2(
                            &batch_codes[code_range],
                            &hacc_dist_table[table_range],
                            &mut chunk_dists,
                        );
                    }
                    // SAFETY: The kernel above initializes every temporary output slot.
                    let chunk_dists = unsafe {
                        std::slice::from_raw_parts(chunk_dists.as_ptr().cast::<u32>(), BATCH_SIZE)
                    };
                    // SAFETY: The first code chunk initialized every output slot.
                    let batch_dists = unsafe {
                        std::slice::from_raw_parts_mut(
                            batch_dists.as_mut_ptr().cast::<u32>(),
                            BATCH_SIZE,
                        )
                    };
                    batch_dists
                        .iter_mut()
                        .zip(chunk_dists.iter())
                        .for_each(|(dist, chunk_dist)| *dist = dist.wrapping_add(*chunk_dist));
                }
            }
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
#[allow(unused)]
unsafe fn sum_hacc_dist_table_32bytes_batch_avx2(
    codes: &[u8],
    hacc_dist_table: &[u8],
    dists: &mut [MaybeUninit<u32>],
) {
    let low_mask = _mm256_set1_epi8(0x0f);
    let mut low_accu0 = _mm256_setzero_si256();
    let mut low_accu1 = _mm256_setzero_si256();
    let mut low_accu2 = _mm256_setzero_si256();
    let mut low_accu3 = _mm256_setzero_si256();
    let mut high_accu0 = _mm256_setzero_si256();
    let mut high_accu1 = _mm256_setzero_si256();
    let mut high_accu2 = _mm256_setzero_si256();
    let mut high_accu3 = _mm256_setzero_si256();

    for code_offset in (0..codes.len()).step_by(BATCH_SIZE) {
        let table_offset = code_offset * 2;
        let c = _mm256_loadu_si256(codes.as_ptr().add(code_offset) as *const __m256i);
        let lo = _mm256_and_si256(c, low_mask);
        let hi = _mm256_and_si256(_mm256_srli_epi16(c, 4), low_mask);

        let low_lut =
            _mm256_loadu_si256(hacc_dist_table.as_ptr().add(table_offset) as *const __m256i);
        let low_res_lo = _mm256_shuffle_epi8(low_lut, lo);
        let low_res_hi = _mm256_shuffle_epi8(low_lut, hi);
        low_accu0 = _mm256_add_epi16(low_accu0, low_res_lo);
        low_accu1 = _mm256_add_epi16(low_accu1, _mm256_srli_epi16(low_res_lo, 8));
        low_accu2 = _mm256_add_epi16(low_accu2, low_res_hi);
        low_accu3 = _mm256_add_epi16(low_accu3, _mm256_srli_epi16(low_res_hi, 8));

        let high_lut =
            _mm256_loadu_si256(hacc_dist_table.as_ptr().add(table_offset + 32) as *const __m256i);
        let high_res_lo = _mm256_shuffle_epi8(high_lut, lo);
        let high_res_hi = _mm256_shuffle_epi8(high_lut, hi);
        high_accu0 = _mm256_add_epi16(high_accu0, high_res_lo);
        high_accu1 = _mm256_add_epi16(high_accu1, _mm256_srli_epi16(high_res_lo, 8));
        high_accu2 = _mm256_add_epi16(high_accu2, high_res_hi);
        high_accu3 = _mm256_add_epi16(high_accu3, _mm256_srli_epi16(high_res_hi, 8));
    }

    low_accu0 = _mm256_sub_epi16(low_accu0, _mm256_slli_epi16(low_accu1, 8));
    let low_dis0 = _mm256_add_epi16(
        _mm256_permute2f128_si256(low_accu0, low_accu1, 0x21),
        _mm256_blend_epi32(low_accu0, low_accu1, 0xF0),
    );
    low_accu2 = _mm256_sub_epi16(low_accu2, _mm256_slli_epi16(low_accu3, 8));
    let low_dis1 = _mm256_add_epi16(
        _mm256_permute2f128_si256(low_accu2, low_accu3, 0x21),
        _mm256_blend_epi32(low_accu2, low_accu3, 0xF0),
    );

    high_accu0 = _mm256_sub_epi16(high_accu0, _mm256_slli_epi16(high_accu1, 8));
    let high_dis0 = _mm256_add_epi16(
        _mm256_permute2f128_si256(high_accu0, high_accu1, 0x21),
        _mm256_blend_epi32(high_accu0, high_accu1, 0xF0),
    );
    high_accu2 = _mm256_sub_epi16(high_accu2, _mm256_slli_epi16(high_accu3, 8));
    let high_dis1 = _mm256_add_epi16(
        _mm256_permute2f128_si256(high_accu2, high_accu3, 0x21),
        _mm256_blend_epi32(high_accu2, high_accu3, 0xF0),
    );

    let low0 = _mm256_cvtepu16_epi32(_mm256_castsi256_si128(low_dis0));
    let low1 = _mm256_cvtepu16_epi32(_mm256_extracti128_si256(low_dis0, 1));
    let high0 = _mm256_cvtepu16_epi32(_mm256_castsi256_si128(high_dis0));
    let high1 = _mm256_cvtepu16_epi32(_mm256_extracti128_si256(high_dis0, 1));
    let res0 = _mm256_add_epi32(low0, _mm256_slli_epi32(high0, 8));
    let res1 = _mm256_add_epi32(low1, _mm256_slli_epi32(high1, 8));
    _mm256_storeu_si256(dists.as_mut_ptr() as *mut __m256i, res0);
    _mm256_storeu_si256(dists.as_mut_ptr().add(8) as *mut __m256i, res1);

    let low2 = _mm256_cvtepu16_epi32(_mm256_castsi256_si128(low_dis1));
    let low3 = _mm256_cvtepu16_epi32(_mm256_extracti128_si256(low_dis1, 1));
    let high2 = _mm256_cvtepu16_epi32(_mm256_castsi256_si128(high_dis1));
    let high3 = _mm256_cvtepu16_epi32(_mm256_extracti128_si256(high_dis1, 1));
    let res2 = _mm256_add_epi32(low2, _mm256_slli_epi32(high2, 8));
    let res3 = _mm256_add_epi32(low3, _mm256_slli_epi32(high3, 8));
    _mm256_storeu_si256(dists.as_mut_ptr().add(16) as *mut __m256i, res2);
    _mm256_storeu_si256(dists.as_mut_ptr().add(24) as *mut __m256i, res3);
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
lance_core::target_kernel! {
    #[target_features("neon")]
    #[candidate(SUM_HACC_NEON: SumHaccFn)]
    fn sum_hacc_neon(
        codes: &[u8],
        hacc_dist_table: &[u8],
        code_len: usize,
        dists: &mut [MaybeUninit<u32>],
    ) {
        let n = dists.len();
        assert_row_major_bounds(n, code_len, codes, hacc_dist_table, 64);
        if code_len == 0 {
            dists.fill(MaybeUninit::new(0));
            return;
        }
        let mut i = 0;
        while i + 2 * BATCH_SIZE <= n {
            let batch_a = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            let batch_b = &codes[(i + BATCH_SIZE) * code_len..(i + 2 * BATCH_SIZE) * code_len];
            for chunk_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let chunk_end = (chunk_start + SAFE_U16_CODE_LEN).min(code_len);
                let code_range = chunk_start * BATCH_SIZE..chunk_end * BATCH_SIZE;
                let table_range = chunk_start * 64..chunk_end * 64;
                // SAFETY: The bounds asserted above cover every load and store of both batches.
                unsafe {
                    let ((low_a, high_a), (low_b, high_b)) = sum_hacc_chunk_pair_neon(
                        &batch_a[code_range.clone()],
                        &batch_b[code_range],
                        &hacc_dist_table[table_range],
                    );
                    if chunk_start == 0 {
                        write_hacc_chunk_neon::<false>(low_a, high_a, &mut dists[i..i + BATCH_SIZE]);
                        write_hacc_chunk_neon::<false>(
                            low_b,
                            high_b,
                            &mut dists[i + BATCH_SIZE..i + 2 * BATCH_SIZE],
                        );
                    } else {
                        write_hacc_chunk_neon::<true>(low_a, high_a, &mut dists[i..i + BATCH_SIZE]);
                        write_hacc_chunk_neon::<true>(
                            low_b,
                            high_b,
                            &mut dists[i + BATCH_SIZE..i + 2 * BATCH_SIZE],
                        );
                    }
                }
            }
            i += 2 * BATCH_SIZE;
        }
        if i < n {
            let batch_codes = &codes[i * code_len..(i + BATCH_SIZE) * code_len];
            for chunk_start in (0..code_len).step_by(SAFE_U16_CODE_LEN) {
                let chunk_end = (chunk_start + SAFE_U16_CODE_LEN).min(code_len);
                let code_range = chunk_start * BATCH_SIZE..chunk_end * BATCH_SIZE;
                let table_range = chunk_start * 64..chunk_end * 64;
                // SAFETY: The bounds asserted above cover every load and store of the batch.
                unsafe {
                    let (low, high) = sum_hacc_chunk_neon(
                        &batch_codes[code_range],
                        &hacc_dist_table[table_range],
                    );
                    if chunk_start == 0 {
                        write_hacc_chunk_neon::<false>(low, high, &mut dists[i..i + BATCH_SIZE]);
                    } else {
                        write_hacc_chunk_neon::<true>(low, high, &mut dists[i..i + BATCH_SIZE]);
                    }
                }
            }
        }
    }
}

/// # Safety
///
/// The host must support `avx2`. `codes.len()` must be a multiple of 32,
/// `dist_table.len() >= codes.len()` and `dists.len() >= 32`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
#[allow(unused)]
unsafe fn sum_dist_table_32bytes_batch_avx2(
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [MaybeUninit<u16>],
) {
    let mut c = _mm256_undefined_si256();
    let mut lo = _mm256_undefined_si256();
    let mut hi = _mm256_undefined_si256();
    let mut lut_vec = _mm256_undefined_si256();
    let mut res_lo = _mm256_undefined_si256();
    let mut res_hi = _mm256_undefined_si256();

    let mut accu0 = _mm256_setzero_si256();
    let mut accu1 = _mm256_setzero_si256();
    let mut accu2 = _mm256_setzero_si256();
    let mut accu3 = _mm256_setzero_si256();
    let low_mask = _mm256_set1_epi8(0x0f);

    for i in (0..codes.len()).step_by(64) {
        // load 32 * 2 codes (we pack 2 codes into 1 byte)
        c = _mm256_loadu_si256(codes.as_ptr().add(i) as *const __m256i);
        lut_vec = _mm256_loadu_si256(dist_table.as_ptr().add(i) as *const __m256i);

        // split the first 4 bits and the second 4 bits
        lo = _mm256_and_si256(c, low_mask);
        hi = _mm256_and_si256(_mm256_srli_epi16(c, 4), low_mask);

        // lookup the lut
        res_lo = _mm256_shuffle_epi8(lut_vec, lo);
        res_hi = _mm256_shuffle_epi8(lut_vec, hi);

        accu0 = _mm256_add_epi16(accu0, res_lo);
        accu1 = _mm256_add_epi16(accu1, _mm256_srli_epi16(res_lo, 8));
        accu2 = _mm256_add_epi16(accu2, res_hi);
        accu3 = _mm256_add_epi16(accu3, _mm256_srli_epi16(res_hi, 8));

        if i + 32 >= codes.len() {
            continue;
        }

        // load the left 32 bytes of codes and lut
        c = _mm256_loadu_si256(codes.as_ptr().add(i + 32) as *const __m256i);
        lut_vec = _mm256_loadu_si256(dist_table.as_ptr().add(i + 32) as *const __m256i);

        lo = _mm256_and_si256(c, low_mask);
        hi = _mm256_and_si256(_mm256_srli_epi16(c, 4), low_mask);

        res_lo = _mm256_shuffle_epi8(lut_vec, lo);
        res_hi = _mm256_shuffle_epi8(lut_vec, hi);

        accu0 = _mm256_add_epi16(accu0, res_lo);
        accu1 = _mm256_add_epi16(accu1, _mm256_srli_epi16(res_lo, 8));
        accu2 = _mm256_add_epi16(accu2, res_hi);
        accu3 = _mm256_add_epi16(accu3, _mm256_srli_epi16(res_hi, 8));
    }

    // merge the low 4 bits
    accu0 = _mm256_sub_epi16(accu0, _mm256_slli_epi16(accu1, 8));
    let dis0 = _mm256_add_epi16(
        _mm256_permute2f128_si256(accu0, accu1, 0x21),
        _mm256_blend_epi32(accu0, accu1, 0xF0),
    );
    _mm256_storeu_si256(dists.as_mut_ptr() as *mut __m256i, dis0);

    // merge the high 4 bits
    accu2 = _mm256_sub_epi16(accu2, _mm256_slli_epi16(accu3, 8));
    let dis1 = _mm256_add_epi16(
        _mm256_permute2f128_si256(accu2, accu3, 0x21),
        _mm256_blend_epi32(accu2, accu3, 0xF0),
    );

    _mm256_storeu_si256(dists.as_mut_ptr().add(16) as *mut __m256i, dis1);
}

/// As [`sum_dist_table_32bytes_batch_avx2`], one 64-byte step per iteration,
/// masking the loads of a final step shorter than 64 bytes.
///
/// # Safety
///
/// The host must support `avx512f` and `avx512bw`. `codes.len()` must be a
/// multiple of 32 and `dist_table.len() >= codes.len()`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn sum_dist_table_chunk_avx512(codes: &[u8], dist_table: &[u8]) -> __m512i {
    let low_mask = _mm512_set1_epi8(0x0f);
    let mut accu0 = _mm512_setzero_si512();
    let mut accu1 = _mm512_setzero_si512();
    let mut accu2 = _mm512_setzero_si512();
    let mut accu3 = _mm512_setzero_si512();

    let len = codes.len();
    let full128 = len & !127;
    let mut i = 0;
    while i < full128 {
        let c0 = _mm512_loadu_si512(codes.as_ptr().add(i) as *const __m512i);
        let lut0 = _mm512_loadu_si512(dist_table.as_ptr().add(i) as *const __m512i);
        let c1 = _mm512_loadu_si512(codes.as_ptr().add(i + 64) as *const __m512i);
        let lut1 = _mm512_loadu_si512(dist_table.as_ptr().add(i + 64) as *const __m512i);

        let lo0 = _mm512_and_si512(c0, low_mask);
        let hi0 = _mm512_and_si512(_mm512_srli_epi16::<4>(c0), low_mask);
        let lo1 = _mm512_and_si512(c1, low_mask);
        let hi1 = _mm512_and_si512(_mm512_srli_epi16::<4>(c1), low_mask);

        let res_lo0 = _mm512_shuffle_epi8(lut0, lo0);
        let res_hi0 = _mm512_shuffle_epi8(lut0, hi0);
        let res_lo1 = _mm512_shuffle_epi8(lut1, lo1);
        let res_hi1 = _mm512_shuffle_epi8(lut1, hi1);

        accu0 = _mm512_add_epi16(accu0, res_lo0);
        accu1 = _mm512_add_epi16(accu1, _mm512_srli_epi16::<8>(res_lo0));
        accu2 = _mm512_add_epi16(accu2, res_hi0);
        accu3 = _mm512_add_epi16(accu3, _mm512_srli_epi16::<8>(res_hi0));

        accu0 = _mm512_add_epi16(accu0, res_lo1);
        accu1 = _mm512_add_epi16(accu1, _mm512_srli_epi16::<8>(res_lo1));
        accu2 = _mm512_add_epi16(accu2, res_hi1);
        accu3 = _mm512_add_epi16(accu3, _mm512_srli_epi16::<8>(res_hi1));

        i += 128;
    }
    if i + 64 <= len {
        let c = _mm512_loadu_si512(codes.as_ptr().add(i) as *const __m512i);
        let lut_vec = _mm512_loadu_si512(dist_table.as_ptr().add(i) as *const __m512i);
        let lo = _mm512_and_si512(c, low_mask);
        let hi = _mm512_and_si512(_mm512_srli_epi16::<4>(c), low_mask);
        let res_lo = _mm512_shuffle_epi8(lut_vec, lo);
        let res_hi = _mm512_shuffle_epi8(lut_vec, hi);
        accu0 = _mm512_add_epi16(accu0, res_lo);
        accu1 = _mm512_add_epi16(accu1, _mm512_srli_epi16::<8>(res_lo));
        accu2 = _mm512_add_epi16(accu2, res_hi);
        accu3 = _mm512_add_epi16(accu3, _mm512_srli_epi16::<8>(res_hi));
        i += 64;
    }
    if i < len {
        // Only an odd `code_len` reaches here, leaving 32 bytes.
        let load_mask: __mmask64 = (1u64 << (len - i)) - 1;
        let c = _mm512_maskz_loadu_epi8(load_mask, codes.as_ptr().add(i) as *const i8);
        let lut_vec = _mm512_maskz_loadu_epi8(load_mask, dist_table.as_ptr().add(i) as *const i8);
        let lo = _mm512_and_si512(c, low_mask);
        let hi = _mm512_and_si512(_mm512_srli_epi16::<4>(c), low_mask);
        let res_lo = _mm512_shuffle_epi8(lut_vec, lo);
        let res_hi = _mm512_shuffle_epi8(lut_vec, hi);
        accu0 = _mm512_add_epi16(accu0, res_lo);
        accu1 = _mm512_add_epi16(accu1, _mm512_srli_epi16::<8>(res_lo));
        accu2 = _mm512_add_epi16(accu2, res_hi);
        accu3 = _mm512_add_epi16(accu3, _mm512_srli_epi16::<8>(res_hi));
    }

    // merge the low 4 bits
    accu0 = _mm512_sub_epi16(accu0, _mm512_slli_epi16::<8>(accu1));
    // merge the high 4 bits
    accu2 = _mm512_sub_epi16(accu2, _mm512_slli_epi16::<8>(accu3));

    // Fold the four 128-bit lanes, each summing a 16-byte column of the batch,
    // into the 32 outputs: low nibbles in the low half, high in the high half.
    let ret1 = _mm512_add_epi16(
        _mm512_mask_blend_epi64(0xF0, accu0, accu1),
        _mm512_shuffle_i64x2::<0x4E>(accu0, accu1),
    );
    let ret2 = _mm512_add_epi16(
        _mm512_mask_blend_epi64(0xF0, accu2, accu3),
        _mm512_shuffle_i64x2::<0x4E>(accu2, accu3),
    );
    _mm512_add_epi16(
        _mm512_shuffle_i64x2::<0x88>(ret1, ret2),
        _mm512_shuffle_i64x2::<0xDD>(ret1, ret2),
    )
}

/// # Safety
///
/// The host must support `avx512f` and `avx512bw`. `codes.len()` must be a
/// multiple of 32, `dist_table.len() >= codes.len()` and `dists.len() >= 32`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn sum_dist_table_32bytes_batch_avx512(
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [MaybeUninit<u16>],
) {
    let ret = sum_dist_table_chunk_avx512(codes, dist_table);
    _mm512_storeu_si512(dists.as_mut_ptr() as *mut __m512i, ret);
}

/// Sums one 32-vector batch of 4-bit codes into four `uint16x8_t` vectors in
/// natural vector order (`[0..8, 8..16, 16..24, 24..32]`).
///
/// Within each 32-byte block, bytes `0..16` and `16..32` share `PERM0`, so
/// widening paired lookup results (`vaddl_u8` / `vaddl_high_u8`) accumulates
/// directly into four `u16` vectors without odd-byte bleed, and `vuzp1q_u16` /
/// `vuzp2q_u16` undoes `PERM0` once after the loop.
///
/// # Safety
///
/// `codes.len()` must be a multiple of `BATCH_SIZE` (`32`) and
/// `dist_table.len() >= codes.len()`.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
unsafe fn sum_dist_table_chunk_neon(codes: &[u8], dist_table: &[u8]) -> [uint16x8_t; 4] {
    let low_mask = vdupq_n_u8(0x0f);
    let mut low_first = vdupq_n_u16(0);
    let mut low_second = vdupq_n_u16(0);
    let mut high_first = vdupq_n_u16(0);
    let mut high_second = vdupq_n_u16(0);

    let codes_ptr = codes.as_ptr();
    let table_ptr = dist_table.as_ptr();
    for i in (0..codes.len()).step_by(BATCH_SIZE) {
        let left_codes = vld1q_u8(codes_ptr.add(i));
        let right_codes = vld1q_u8(codes_ptr.add(i + 16));
        let left_table = vld1q_u8(table_ptr.add(i));
        let right_table = vld1q_u8(table_ptr.add(i + 16));

        let left_low = vqtbl1q_u8(left_table, vandq_u8(left_codes, low_mask));
        let right_low = vqtbl1q_u8(right_table, vandq_u8(right_codes, low_mask));
        low_first = vaddq_u16(
            low_first,
            vaddl_u8(vget_low_u8(left_low), vget_low_u8(right_low)),
        );
        low_second = vaddq_u16(low_second, vaddl_high_u8(left_low, right_low));

        let left_high = vqtbl1q_u8(left_table, vshrq_n_u8::<4>(left_codes));
        let right_high = vqtbl1q_u8(right_table, vshrq_n_u8::<4>(right_codes));
        high_first = vaddq_u16(
            high_first,
            vaddl_u8(vget_low_u8(left_high), vget_low_u8(right_high)),
        );
        high_second = vaddq_u16(high_second, vaddl_high_u8(left_high, right_high));
    }

    [
        vuzp1q_u16(low_first, low_second),
        vuzp2q_u16(low_first, low_second),
        vuzp1q_u16(high_first, high_second),
        vuzp2q_u16(high_first, high_second),
    ]
}

/// As [`sum_dist_table_chunk_neon`], processing two 32-vector batches together
/// so each 32-byte LUT block is loaded once per 64 vectors.
///
/// # Safety
///
/// `codes_a.len() == codes_b.len()`, must be a multiple of `BATCH_SIZE` (`32`),
/// and `dist_table.len() >= codes_a.len()`.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
unsafe fn sum_dist_table_chunk_pair_neon(
    codes_a: &[u8],
    codes_b: &[u8],
    dist_table: &[u8],
) -> ([uint16x8_t; 4], [uint16x8_t; 4]) {
    let low_mask = vdupq_n_u8(0x0f);
    let mut a_low_first = vdupq_n_u16(0);
    let mut a_low_second = vdupq_n_u16(0);
    let mut a_high_first = vdupq_n_u16(0);
    let mut a_high_second = vdupq_n_u16(0);
    let mut b_low_first = vdupq_n_u16(0);
    let mut b_low_second = vdupq_n_u16(0);
    let mut b_high_first = vdupq_n_u16(0);
    let mut b_high_second = vdupq_n_u16(0);

    let a_ptr = codes_a.as_ptr();
    let b_ptr = codes_b.as_ptr();
    let table_ptr = dist_table.as_ptr();
    for i in (0..codes_a.len()).step_by(BATCH_SIZE) {
        let left_table = vld1q_u8(table_ptr.add(i));
        let right_table = vld1q_u8(table_ptr.add(i + 16));

        let a_left = vld1q_u8(a_ptr.add(i));
        let a_right = vld1q_u8(a_ptr.add(i + 16));
        let a_ll = vqtbl1q_u8(left_table, vandq_u8(a_left, low_mask));
        let a_rl = vqtbl1q_u8(right_table, vandq_u8(a_right, low_mask));
        a_low_first = vaddq_u16(a_low_first, vaddl_u8(vget_low_u8(a_ll), vget_low_u8(a_rl)));
        a_low_second = vaddq_u16(a_low_second, vaddl_high_u8(a_ll, a_rl));
        let a_lh = vqtbl1q_u8(left_table, vshrq_n_u8::<4>(a_left));
        let a_rh = vqtbl1q_u8(right_table, vshrq_n_u8::<4>(a_right));
        a_high_first = vaddq_u16(a_high_first, vaddl_u8(vget_low_u8(a_lh), vget_low_u8(a_rh)));
        a_high_second = vaddq_u16(a_high_second, vaddl_high_u8(a_lh, a_rh));

        let b_left = vld1q_u8(b_ptr.add(i));
        let b_right = vld1q_u8(b_ptr.add(i + 16));
        let b_ll = vqtbl1q_u8(left_table, vandq_u8(b_left, low_mask));
        let b_rl = vqtbl1q_u8(right_table, vandq_u8(b_right, low_mask));
        b_low_first = vaddq_u16(b_low_first, vaddl_u8(vget_low_u8(b_ll), vget_low_u8(b_rl)));
        b_low_second = vaddq_u16(b_low_second, vaddl_high_u8(b_ll, b_rl));
        let b_lh = vqtbl1q_u8(left_table, vshrq_n_u8::<4>(b_left));
        let b_rh = vqtbl1q_u8(right_table, vshrq_n_u8::<4>(b_right));
        b_high_first = vaddq_u16(b_high_first, vaddl_u8(vget_low_u8(b_lh), vget_low_u8(b_rh)));
        b_high_second = vaddq_u16(b_high_second, vaddl_high_u8(b_lh, b_rh));
    }

    (
        [
            vuzp1q_u16(a_low_first, a_low_second),
            vuzp2q_u16(a_low_first, a_low_second),
            vuzp1q_u16(a_high_first, a_high_second),
            vuzp2q_u16(a_high_first, a_high_second),
        ],
        [
            vuzp1q_u16(b_low_first, b_low_second),
            vuzp2q_u16(b_low_first, b_low_second),
            vuzp1q_u16(b_high_first, b_high_second),
            vuzp2q_u16(b_high_first, b_high_second),
        ],
    )
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
unsafe fn sum_dist_table_32bytes_batch_neon(
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [MaybeUninit<u16>],
) {
    let sums = sum_dist_table_chunk_neon(codes, dist_table);
    let out = dists.as_mut_ptr().cast::<u16>();
    for (group, sum) in sums.into_iter().enumerate() {
        vst1q_u16(out.add(group * 8), sum);
    }
}

/// Widens one batch's `u16` chunk sums into `u32`, either initializing `dists`
/// (`ACCUMULATE == false`) or adding into already-initialized `dists`
/// (`ACCUMULATE == true`).
///
/// # Safety
///
/// `dists.len() >= BATCH_SIZE`. When `ACCUMULATE` is `true`, the first
/// `BATCH_SIZE` elements of `dists` must already be initialized.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
unsafe fn write_u16_chunk_as_u32_neon<const ACCUMULATE: bool>(
    chunk: [uint16x8_t; 4],
    dists: &mut [MaybeUninit<u32>],
) {
    let out = dists.as_mut_ptr().cast::<u32>();
    for (group, sums) in chunk.into_iter().enumerate() {
        let base = group * 8;
        let lo = vmovl_u16(vget_low_u16(sums));
        let hi = vmovl_high_u16(sums);
        if ACCUMULATE {
            let prev_lo = vld1q_u32(out.add(base));
            let prev_hi = vld1q_u32(out.add(base + 4));
            vst1q_u32(out.add(base), vaddq_u32(prev_lo, lo));
            vst1q_u32(out.add(base + 4), vaddq_u32(prev_hi, hi));
        } else {
            vst1q_u32(out.add(base), lo);
            vst1q_u32(out.add(base + 4), hi);
        }
    }
}

/// Sums one `<= SAFE_U16_CODE_LEN` chunk of a single 32-vector batch against a
/// high-accuracy 4-bit distance table (`64` bytes per code byte), returning
/// `(low_byte_sums, high_byte_sums)` in natural vector order.
///
/// # Safety
///
/// `codes.len()` must be a multiple of `BATCH_SIZE` (`32`), at most
/// `SAFE_U16_CODE_LEN * BATCH_SIZE`, and `hacc_dist_table.len() >= codes.len() * 2`.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
unsafe fn sum_hacc_chunk_neon(
    codes: &[u8],
    hacc_dist_table: &[u8],
) -> ([uint16x8_t; 4], [uint16x8_t; 4]) {
    let low_mask = vdupq_n_u8(0x0f);
    let mut low0_first = vdupq_n_u16(0);
    let mut low0_second = vdupq_n_u16(0);
    let mut low1_first = vdupq_n_u16(0);
    let mut low1_second = vdupq_n_u16(0);
    let mut high0_first = vdupq_n_u16(0);
    let mut high0_second = vdupq_n_u16(0);
    let mut high1_first = vdupq_n_u16(0);
    let mut high1_second = vdupq_n_u16(0);

    let codes_ptr = codes.as_ptr();
    let table_ptr = hacc_dist_table.as_ptr();
    for code_offset in (0..codes.len()).step_by(BATCH_SIZE) {
        let table_offset = code_offset * 2;
        let left_codes = vld1q_u8(codes_ptr.add(code_offset));
        let right_codes = vld1q_u8(codes_ptr.add(code_offset + 16));

        let left_lo = vandq_u8(left_codes, low_mask);
        let right_lo = vandq_u8(right_codes, low_mask);
        let left_hi = vshrq_n_u8::<4>(left_codes);
        let right_hi = vshrq_n_u8::<4>(right_codes);

        let current_low = vld1q_u8(table_ptr.add(table_offset));
        let next_low = vld1q_u8(table_ptr.add(table_offset + 16));

        let ll_lo = vqtbl1q_u8(current_low, left_lo);
        let rl_lo = vqtbl1q_u8(next_low, right_lo);
        low0_first = vaddq_u16(low0_first, vaddl_u8(vget_low_u8(ll_lo), vget_low_u8(rl_lo)));
        low0_second = vaddq_u16(low0_second, vaddl_high_u8(ll_lo, rl_lo));

        let ll_hi = vqtbl1q_u8(current_low, left_hi);
        let rl_hi = vqtbl1q_u8(next_low, right_hi);
        low1_first = vaddq_u16(low1_first, vaddl_u8(vget_low_u8(ll_hi), vget_low_u8(rl_hi)));
        low1_second = vaddq_u16(low1_second, vaddl_high_u8(ll_hi, rl_hi));

        let current_high = vld1q_u8(table_ptr.add(table_offset + 32));
        let next_high = vld1q_u8(table_ptr.add(table_offset + 48));

        let lh_lo = vqtbl1q_u8(current_high, left_lo);
        let rh_lo = vqtbl1q_u8(next_high, right_lo);
        high0_first = vaddq_u16(
            high0_first,
            vaddl_u8(vget_low_u8(lh_lo), vget_low_u8(rh_lo)),
        );
        high0_second = vaddq_u16(high0_second, vaddl_high_u8(lh_lo, rh_lo));

        let lh_hi = vqtbl1q_u8(current_high, left_hi);
        let rh_hi = vqtbl1q_u8(next_high, right_hi);
        high1_first = vaddq_u16(
            high1_first,
            vaddl_u8(vget_low_u8(lh_hi), vget_low_u8(rh_hi)),
        );
        high1_second = vaddq_u16(high1_second, vaddl_high_u8(lh_hi, rh_hi));
    }

    (
        [
            vuzp1q_u16(low0_first, low0_second),
            vuzp2q_u16(low0_first, low0_second),
            vuzp1q_u16(low1_first, low1_second),
            vuzp2q_u16(low1_first, low1_second),
        ],
        [
            vuzp1q_u16(high0_first, high0_second),
            vuzp2q_u16(high0_first, high0_second),
            vuzp1q_u16(high1_first, high1_second),
            vuzp2q_u16(high1_first, high1_second),
        ],
    )
}

/// As [`sum_hacc_chunk_neon`], processing two 32-vector batches together so
/// each 64-byte high-accuracy LUT block is loaded once per 64 vectors.
///
/// # Safety
///
/// `codes_a.len() == codes_b.len()`, must be a multiple of `BATCH_SIZE` (`32`),
/// at most `SAFE_U16_CODE_LEN * BATCH_SIZE`, and
/// `hacc_dist_table.len() >= codes_a.len() * 2`.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
#[allow(clippy::type_complexity)]
unsafe fn sum_hacc_chunk_pair_neon(
    codes_a: &[u8],
    codes_b: &[u8],
    hacc_dist_table: &[u8],
) -> (
    ([uint16x8_t; 4], [uint16x8_t; 4]),
    ([uint16x8_t; 4], [uint16x8_t; 4]),
) {
    let low_mask = vdupq_n_u8(0x0f);
    let mut a_low0_first = vdupq_n_u16(0);
    let mut a_low0_second = vdupq_n_u16(0);
    let mut a_low1_first = vdupq_n_u16(0);
    let mut a_low1_second = vdupq_n_u16(0);
    let mut a_high0_first = vdupq_n_u16(0);
    let mut a_high0_second = vdupq_n_u16(0);
    let mut a_high1_first = vdupq_n_u16(0);
    let mut a_high1_second = vdupq_n_u16(0);

    let mut b_low0_first = vdupq_n_u16(0);
    let mut b_low0_second = vdupq_n_u16(0);
    let mut b_low1_first = vdupq_n_u16(0);
    let mut b_low1_second = vdupq_n_u16(0);
    let mut b_high0_first = vdupq_n_u16(0);
    let mut b_high0_second = vdupq_n_u16(0);
    let mut b_high1_first = vdupq_n_u16(0);
    let mut b_high1_second = vdupq_n_u16(0);

    let a_ptr = codes_a.as_ptr();
    let b_ptr = codes_b.as_ptr();
    let table_ptr = hacc_dist_table.as_ptr();
    for code_offset in (0..codes_a.len()).step_by(BATCH_SIZE) {
        let table_offset = code_offset * 2;
        let current_low = vld1q_u8(table_ptr.add(table_offset));
        let next_low = vld1q_u8(table_ptr.add(table_offset + 16));
        let current_high = vld1q_u8(table_ptr.add(table_offset + 32));
        let next_high = vld1q_u8(table_ptr.add(table_offset + 48));

        // Batch A
        let a_left = vld1q_u8(a_ptr.add(code_offset));
        let a_right = vld1q_u8(a_ptr.add(code_offset + 16));
        let a_left_lo = vandq_u8(a_left, low_mask);
        let a_right_lo = vandq_u8(a_right, low_mask);
        let a_left_hi = vshrq_n_u8::<4>(a_left);
        let a_right_hi = vshrq_n_u8::<4>(a_right);

        let a_ll_lo = vqtbl1q_u8(current_low, a_left_lo);
        let a_rl_lo = vqtbl1q_u8(next_low, a_right_lo);
        a_low0_first = vaddq_u16(
            a_low0_first,
            vaddl_u8(vget_low_u8(a_ll_lo), vget_low_u8(a_rl_lo)),
        );
        a_low0_second = vaddq_u16(a_low0_second, vaddl_high_u8(a_ll_lo, a_rl_lo));

        let a_ll_hi = vqtbl1q_u8(current_low, a_left_hi);
        let a_rl_hi = vqtbl1q_u8(next_low, a_right_hi);
        a_low1_first = vaddq_u16(
            a_low1_first,
            vaddl_u8(vget_low_u8(a_ll_hi), vget_low_u8(a_rl_hi)),
        );
        a_low1_second = vaddq_u16(a_low1_second, vaddl_high_u8(a_ll_hi, a_rl_hi));

        let a_lh_lo = vqtbl1q_u8(current_high, a_left_lo);
        let a_rh_lo = vqtbl1q_u8(next_high, a_right_lo);
        a_high0_first = vaddq_u16(
            a_high0_first,
            vaddl_u8(vget_low_u8(a_lh_lo), vget_low_u8(a_rh_lo)),
        );
        a_high0_second = vaddq_u16(a_high0_second, vaddl_high_u8(a_lh_lo, a_rh_lo));

        let a_lh_hi = vqtbl1q_u8(current_high, a_left_hi);
        let a_rh_hi = vqtbl1q_u8(next_high, a_right_hi);
        a_high1_first = vaddq_u16(
            a_high1_first,
            vaddl_u8(vget_low_u8(a_lh_hi), vget_low_u8(a_rh_hi)),
        );
        a_high1_second = vaddq_u16(a_high1_second, vaddl_high_u8(a_lh_hi, a_rh_hi));

        // Batch B
        let b_left = vld1q_u8(b_ptr.add(code_offset));
        let b_right = vld1q_u8(b_ptr.add(code_offset + 16));
        let b_left_lo = vandq_u8(b_left, low_mask);
        let b_right_lo = vandq_u8(b_right, low_mask);
        let b_left_hi = vshrq_n_u8::<4>(b_left);
        let b_right_hi = vshrq_n_u8::<4>(b_right);

        let b_ll_lo = vqtbl1q_u8(current_low, b_left_lo);
        let b_rl_lo = vqtbl1q_u8(next_low, b_right_lo);
        b_low0_first = vaddq_u16(
            b_low0_first,
            vaddl_u8(vget_low_u8(b_ll_lo), vget_low_u8(b_rl_lo)),
        );
        b_low0_second = vaddq_u16(b_low0_second, vaddl_high_u8(b_ll_lo, b_rl_lo));

        let b_ll_hi = vqtbl1q_u8(current_low, b_left_hi);
        let b_rl_hi = vqtbl1q_u8(next_low, b_right_hi);
        b_low1_first = vaddq_u16(
            b_low1_first,
            vaddl_u8(vget_low_u8(b_ll_hi), vget_low_u8(b_rl_hi)),
        );
        b_low1_second = vaddq_u16(b_low1_second, vaddl_high_u8(b_ll_hi, b_rl_hi));

        let b_lh_lo = vqtbl1q_u8(current_high, b_left_lo);
        let b_rh_lo = vqtbl1q_u8(next_high, b_right_lo);
        b_high0_first = vaddq_u16(
            b_high0_first,
            vaddl_u8(vget_low_u8(b_lh_lo), vget_low_u8(b_rh_lo)),
        );
        b_high0_second = vaddq_u16(b_high0_second, vaddl_high_u8(b_lh_lo, b_rh_lo));

        let b_lh_hi = vqtbl1q_u8(current_high, b_left_hi);
        let b_rh_hi = vqtbl1q_u8(next_high, b_right_hi);
        b_high1_first = vaddq_u16(
            b_high1_first,
            vaddl_u8(vget_low_u8(b_lh_hi), vget_low_u8(b_rh_hi)),
        );
        b_high1_second = vaddq_u16(b_high1_second, vaddl_high_u8(b_lh_hi, b_rh_hi));
    }

    (
        (
            [
                vuzp1q_u16(a_low0_first, a_low0_second),
                vuzp2q_u16(a_low0_first, a_low0_second),
                vuzp1q_u16(a_low1_first, a_low1_second),
                vuzp2q_u16(a_low1_first, a_low1_second),
            ],
            [
                vuzp1q_u16(a_high0_first, a_high0_second),
                vuzp2q_u16(a_high0_first, a_high0_second),
                vuzp1q_u16(a_high1_first, a_high1_second),
                vuzp2q_u16(a_high1_first, a_high1_second),
            ],
        ),
        (
            [
                vuzp1q_u16(b_low0_first, b_low0_second),
                vuzp2q_u16(b_low0_first, b_low0_second),
                vuzp1q_u16(b_low1_first, b_low1_second),
                vuzp2q_u16(b_low1_first, b_low1_second),
            ],
            [
                vuzp1q_u16(b_high0_first, b_high0_second),
                vuzp2q_u16(b_high0_first, b_high0_second),
                vuzp1q_u16(b_high1_first, b_high1_second),
                vuzp2q_u16(b_high1_first, b_high1_second),
            ],
        ),
    )
}

/// Widens one batch's `(low_u16, high_u16)` chunk sums into `u32`
/// (`low + (high << 8)`), either initializing `dists` (`ACCUMULATE == false`)
/// or adding into already-initialized `dists` (`ACCUMULATE == true`).
///
/// # Safety
///
/// `dists.len() >= BATCH_SIZE`. When `ACCUMULATE` is `true`, the first
/// `BATCH_SIZE` elements of `dists` must already be initialized.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
unsafe fn write_hacc_chunk_neon<const ACCUMULATE: bool>(
    low: [uint16x8_t; 4],
    high: [uint16x8_t; 4],
    dists: &mut [MaybeUninit<u32>],
) {
    let out = dists.as_mut_ptr().cast::<u32>();
    for (group, (l, h)) in low.into_iter().zip(high).enumerate() {
        let base = group * 8;
        let lo = vaddq_u32(
            vmovl_u16(vget_low_u16(l)),
            vshll_n_u16::<8>(vget_low_u16(h)),
        );
        let hi = vaddq_u32(vmovl_high_u16(l), vshll_high_n_u16::<8>(h));
        if ACCUMULATE {
            let prev_lo = vld1q_u32(out.add(base));
            let prev_hi = vld1q_u32(out.add(base + 4));
            vst1q_u32(out.add(base), vaddq_u32(prev_lo, lo));
            vst1q_u32(out.add(base + 4), vaddq_u32(prev_hi, hi));
        } else {
            vst1q_u32(out.add(base), lo);
            vst1q_u32(out.add(base + 4), hi);
        }
    }
}

/// Sum a quantized 4-bit PQ distance table over column-major codes.
///
/// `codes` holds `code_len` columns of `n` bytes: `codes[c * n + row]` packs
/// the codes of table `2 * c` (low nibble) and table `2 * c + 1` (high nibble)
/// for `row`, which is the layout PQ storage keeps its 4-bit codes in.
/// `dist_table` holds the `2 * code_len` tables of 16 entries each.
///
/// Sums use wrapping `u16` arithmetic, so the caller must scale the table such
/// that no row's sum exceeds `u16::MAX`.
pub fn sum_4bit_dist_table_transposed(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [u16],
) {
    let dist_table = column_tables(dist_table, code_len);
    SUM_TRANSPOSED.get().call(codes, dist_table, n, dists);
}

/// Sums `n` rows of column-major 4-bit codes into `u16`s: `(codes,
/// dist_table, n, dists)`, with one column per 32 entries of `dist_table`.
type SumTransposedFn = unsafe fn(&[u8], &[u8], usize, &mut [u16]);

lance_core::dispatch! {
    static SUM_TRANSPOSED: Dispatch<SumTransposedFn> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[SUM_TRANSPOSED_AVX512, SUM_TRANSPOSED_AVX2, SUM_TRANSPOSED_SCALAR]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[SUM_TRANSPOSED_NEON, SUM_TRANSPOSED_SCALAR]
        }
        #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_endian = "little"))))]
        {
            &[SUM_TRANSPOSED_SCALAR]
        }
    };
}

/// The first `32 * code_len` entries of `dist_table`: one low and one high
/// table of 16 entries per code column.
///
/// # Panics
///
/// If `dist_table` has fewer entries.
#[inline]
fn column_tables<T>(dist_table: &[T], code_len: usize) -> &[T] {
    let table_len = code_len.checked_mul(32);
    assert!(
        table_len.is_some_and(|needed| dist_table.len() >= needed),
        "dist_table has {} entries, fewer than 32 * code_len = 32 * {code_len}",
        dist_table.len()
    );
    &dist_table[..32 * code_len]
}

/// The number of code columns `dist_table` has tables for, after checking
/// that `codes` holds `n` rows of each. The product is checked: a wrapped one
/// would let short slices past the unchecked pointer arithmetic of the SIMD
/// kernels.
#[inline]
fn transposed_code_len<T>(n: usize, codes: &[u8], dist_table: &[T]) -> usize {
    let code_len = dist_table.len() / 32;
    assert!(
        n.checked_mul(code_len)
            .is_some_and(|needed| codes.len() >= needed),
        "codes has {} bytes, fewer than n * code_len = {n} * {code_len}",
        codes.len()
    );
    code_len
}

/// The `n` slots of `dists` the transposed kernels store to. The SIMD kernels
/// store through raw pointers, so this check is what keeps them in bounds.
#[inline]
fn transposed_dists<T>(dists: &mut [T], n: usize) -> &mut [T] {
    assert!(
        dists.len() >= n,
        "dists has {} slots, fewer than n = {n}",
        dists.len()
    );
    &mut dists[..n]
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(SUM_TRANSPOSED_SCALAR: SumTransposedFn)]
    fn sum_transposed_scalar(codes: &[u8], dist_table: &[u8], n: usize, dists: &mut [u16]) {
        let code_len = transposed_code_len(n, codes, dist_table);
        let dists = transposed_dists(dists, n);
        sum_4bit_dist_table_transposed_scalar(0, n, code_len, codes, dist_table, dists);
    }
}

// The SIMD kernels offset the code pointer by the first row before the column
// loop, which with no columns would point past empty `codes`, so they leave
// that case to scalar code.

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx512f", "avx512bw")]
    #[candidate(SUM_TRANSPOSED_AVX512: SumTransposedFn)]
    fn sum_transposed_avx512(codes: &[u8], dist_table: &[u8], n: usize, dists: &mut [u16]) {
        let code_len = transposed_code_len(n, codes, dist_table);
        let dists = transposed_dists(dists, n);
        if code_len == 0 {
            dists.fill(0);
            return;
        }
        // SAFETY: The checks above bound every full-width access; the tail is masked.
        unsafe { sum_transposed_all_avx512(n, code_len, codes, dist_table, dists) };
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx2")]
    #[candidate(SUM_TRANSPOSED_AVX2: SumTransposedFn)]
    fn sum_transposed_avx2(codes: &[u8], dist_table: &[u8], n: usize, dists: &mut [u16]) {
        let code_len = transposed_code_len(n, codes, dist_table);
        let dists = transposed_dists(dists, n);
        let simd_len = if code_len == 0 {
            0
        } else {
            sum_transposed_in_batches(n, |start| {
                // SAFETY: The checks above bound every load and store of the batch.
                unsafe { sum_transposed_batch_avx2(start, n, code_len, codes, dist_table, dists) }
            })
        };
        sum_4bit_dist_table_transposed_scalar(simd_len, n, code_len, codes, dist_table, dists);
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
lance_core::target_kernel! {
    #[target_features("neon")]
    #[candidate(SUM_TRANSPOSED_NEON: SumTransposedFn)]
    fn sum_transposed_neon(codes: &[u8], dist_table: &[u8], n: usize, dists: &mut [u16]) {
        let code_len = transposed_code_len(n, codes, dist_table);
        let dists = transposed_dists(dists, n);
        let simd_len = if code_len == 0 {
            0
        } else {
            sum_transposed_in_batches(n, |start| {
                // SAFETY: The checks above bound every load and store of the batch.
                unsafe { sum_transposed_batch_neon(start, n, code_len, codes, dist_table, dists) }
            })
        };
        sum_4bit_dist_table_transposed_scalar(simd_len, n, code_len, codes, dist_table, dists);
    }
}

/// Rows summed per SIMD batch by [`sum_4bit_dist_table_transposed`], and rows
/// per batch reported by [`filter_4bit_dist_table_transposed`].
pub const TRANSPOSED_BATCH_SIZE: usize = 64;

/// Calls `batch(start)` on 64-row windows that cover all `n` rows and returns
/// how many leading rows they cover: `n`, or 0 when `n < 64`.
///
/// When `n` is not a multiple of 64 the last window starts at `n - 64`. It
/// overlaps rows an earlier window already stored, but a batch stores sums that
/// depend only on the codes, so it rewrites them with identical values. That is
/// cheaper than summing up to 63 rows in scalar code.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_endian = "little")
))]
fn sum_transposed_in_batches(n: usize, mut batch: impl FnMut(usize)) -> usize {
    if n < TRANSPOSED_BATCH_SIZE {
        return 0;
    }
    let aligned_len = n - n % TRANSPOSED_BATCH_SIZE;
    for start in (0..aligned_len).step_by(TRANSPOSED_BATCH_SIZE) {
        batch(start);
    }
    if aligned_len < n {
        batch(n - TRANSPOSED_BATCH_SIZE);
    }
    n
}

/// Scalar [`sum_4bit_dist_table_transposed`] for rows `start..n`.
fn sum_4bit_dist_table_transposed_scalar(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [u16],
) {
    let dists = &mut dists[start..n];
    dists.fill(0);
    for (column, tables) in dist_table
        .as_chunks::<32>()
        .0
        .iter()
        .take(code_len)
        .enumerate()
    {
        let (low_table, high_table) = tables.split_at(16);
        let column = &codes[column * n + start..column * n + n];
        for (dist, &code) in dists.iter_mut().zip(column) {
            *dist = dist
                .wrapping_add(low_table[(code & 0x0f) as usize] as u16)
                .wrapping_add(high_table[(code >> 4) as usize] as u16);
        }
    }
}

/// Finds the rows of [`sum_4bit_dist_table_transposed`] whose sum is at most a
/// threshold, without storing every sum.
///
/// Rows are visited in batches of 64 in ascending order. For each batch with at
/// least one such row, `on_batch(start, mask, sums)` is called: bit `i` of
/// `mask` is set when row `start + i` has a sum at most the threshold, and
/// `sums[i]` holds that sum. Other entries of `sums` are unspecified. Every row
/// is reported at most once and no bit is set for a row at or past `n`, though
/// the last batch may start before a multiple of 64. The value `on_batch`
/// returns is the threshold for the batches after it, so a caller can tighten
/// it as candidates arrive.
///
/// ```
/// use lance_linalg::simd::dist_table::filter_4bit_dist_table_transposed;
///
/// // One column: row 0 selects low entry 1 (sum 1), row 1 high entry 1 (sum 5).
/// let codes = [0x01, 0x10];
/// let mut dist_table = [0u8; 32];
/// dist_table[1] = 1;
/// dist_table[16 + 1] = 5;
/// let mut rows = Vec::new();
/// filter_4bit_dist_table_transposed(2, 1, &codes, &dist_table, 3, |start, mut mask, sums| {
///     while mask != 0 {
///         let i = mask.trailing_zeros() as usize;
///         rows.push((start + i, sums[i]));
///         mask &= mask - 1;
///     }
///     3
/// });
/// assert_eq!(rows, [(0, 1)]);
/// ```
///
/// # Panics
///
/// If `codes` holds fewer than `n * code_len` bytes or `dist_table` fewer than
/// `32 * code_len` entries.
pub fn filter_4bit_dist_table_transposed(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    threshold: u16,
    mut on_batch: impl FnMut(usize, u64, &[u16; TRANSPOSED_BATCH_SIZE]) -> u16,
) {
    let dist_table = column_tables(dist_table, code_len);
    // `call` cannot take `&mut OnBatch<'_>`: the trait object's lifetime is
    // its own, so no `Kernel::call` signature matches it.
    let kernel = FILTER_TRANSPOSED.get().as_fn();
    // SAFETY: `get` returns only a kernel the host supports, and every
    // `FILTER_TRANSPOSED` candidate is a safe `target_kernel!` function that
    // checks its own bounds, so the target features are its only precondition.
    unsafe { kernel(codes, dist_table, n, threshold, &mut on_batch) };
}

/// The callback of [`filter_4bit_dist_table_transposed`].
type OnBatch<'a> = dyn FnMut(usize, u64, &[u16; TRANSPOSED_BATCH_SIZE]) -> u16 + 'a;

/// [`filter_4bit_dist_table_transposed`] over `n` rows: `(codes, dist_table, n,
/// threshold, on_batch)`, with one column per 32 entries of `dist_table`. The
/// callback is a trait object because a candidate is a function pointer.
type FilterTransposedFn = unsafe fn(&[u8], &[u8], usize, u16, &mut OnBatch<'_>);

lance_core::dispatch! {
    static FILTER_TRANSPOSED: Dispatch<FilterTransposedFn> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[FILTER_TRANSPOSED_AVX512, FILTER_TRANSPOSED_AVX2, FILTER_TRANSPOSED_SCALAR]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[FILTER_TRANSPOSED_NEON, FILTER_TRANSPOSED_SCALAR]
        }
        #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_endian = "little"))))]
        {
            &[FILTER_TRANSPOSED_SCALAR]
        }
    };
}

// As in the sum kernels, the SIMD paths leave `code_len == 0` to scalar code,
// which reports every row with its sum of 0.

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(FILTER_TRANSPOSED_SCALAR: FilterTransposedFn)]
    fn filter_transposed_scalar(
        codes: &[u8],
        dist_table: &[u8],
        n: usize,
        threshold: u16,
        on_batch: &mut OnBatch<'_>,
    ) {
        let code_len = transposed_code_len(n, codes, dist_table);
        filter_transposed_rows_scalar(n, code_len, codes, dist_table, threshold, on_batch);
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx512f", "avx512bw")]
    #[candidate(FILTER_TRANSPOSED_AVX512: FilterTransposedFn)]
    fn filter_transposed_avx512(
        codes: &[u8],
        dist_table: &[u8],
        n: usize,
        threshold: u16,
        on_batch: &mut OnBatch<'_>,
    ) {
        let code_len = transposed_code_len(n, codes, dist_table);
        if code_len == 0 {
            filter_transposed_rows_scalar(n, code_len, codes, dist_table, threshold, on_batch);
            return;
        }
        // SAFETY: The check above bounds every full-width access; the tail is masked.
        unsafe {
            filter_transposed_all_avx512(n, code_len, codes, dist_table, threshold, on_batch)
        };
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx2")]
    #[candidate(FILTER_TRANSPOSED_AVX2: FilterTransposedFn)]
    fn filter_transposed_avx2(
        codes: &[u8],
        dist_table: &[u8],
        n: usize,
        threshold: u16,
        on_batch: &mut OnBatch<'_>,
    ) {
        let code_len = transposed_code_len(n, codes, dist_table);
        if code_len == 0 || n < TRANSPOSED_BATCH_SIZE {
            filter_transposed_rows_scalar(n, code_len, codes, dist_table, threshold, on_batch);
            return;
        }
        filter_transposed_in_batches(n, threshold, on_batch, |start, threshold, sums| {
            // SAFETY: The check above bounds every load of a batch within `0..n`.
            unsafe {
                filter_transposed_batch_avx2(start, n, code_len, codes, dist_table, threshold, sums)
            }
        })
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
lance_core::target_kernel! {
    #[target_features("neon")]
    #[candidate(FILTER_TRANSPOSED_NEON: FilterTransposedFn)]
    fn filter_transposed_neon(
        codes: &[u8],
        dist_table: &[u8],
        n: usize,
        threshold: u16,
        on_batch: &mut OnBatch<'_>,
    ) {
        let code_len = transposed_code_len(n, codes, dist_table);
        if code_len == 0 || n < TRANSPOSED_BATCH_SIZE {
            filter_transposed_rows_scalar(n, code_len, codes, dist_table, threshold, on_batch);
            return;
        }
        filter_transposed_in_batches(n, threshold, on_batch, |start, threshold, sums| {
            // SAFETY: The check above bounds every load of a batch within `0..n`.
            unsafe {
                filter_transposed_batch_neon(start, n, code_len, codes, dist_table, threshold, sums)
            }
        })
    }
}

/// Drives `batch(start, threshold, sums)` over 64-row windows covering all `n`
/// rows, `n >= 64`, as [`sum_transposed_in_batches`] does. The last window
/// overlaps rows an earlier one already reported, so their bits are cleared
/// before `on_batch` sees them.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_endian = "little")
))]
fn filter_transposed_in_batches(
    n: usize,
    mut threshold: u16,
    on_batch: &mut OnBatch<'_>,
    mut batch: impl FnMut(usize, u16, &mut [u16; TRANSPOSED_BATCH_SIZE]) -> u64,
) {
    debug_assert!(n >= TRANSPOSED_BATCH_SIZE);
    let mut sums = [0u16; TRANSPOSED_BATCH_SIZE];
    let aligned_len = n - n % TRANSPOSED_BATCH_SIZE;
    for start in (0..aligned_len).step_by(TRANSPOSED_BATCH_SIZE) {
        let mask = batch(start, threshold, &mut sums);
        if mask != 0 {
            threshold = on_batch(start, mask, &sums);
        }
    }
    if aligned_len < n {
        let start = n - TRANSPOSED_BATCH_SIZE;
        let mask = batch(start, threshold, &mut sums) & (u64::MAX << (aligned_len - start));
        if mask != 0 {
            on_batch(start, mask, &sums);
        }
    }
}

/// Scalar [`filter_4bit_dist_table_transposed`].
fn filter_transposed_rows_scalar(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    mut threshold: u16,
    on_batch: &mut OnBatch<'_>,
) {
    let mut sums = [0u16; TRANSPOSED_BATCH_SIZE];
    for start in (0..n).step_by(TRANSPOSED_BATCH_SIZE) {
        let mask = filter_transposed_batch_scalar(
            start, n, code_len, codes, dist_table, threshold, &mut sums,
        );
        if mask != 0 {
            threshold = on_batch(start, mask, &sums);
        }
    }
}

/// Sums rows `start..min(start + 64, n)` into `sums` and returns the mask of
/// those at most `threshold`.
fn filter_transposed_batch_scalar(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    threshold: u16,
    sums: &mut [u16; TRANSPOSED_BATCH_SIZE],
) -> u64 {
    let end = n.min(start + TRANSPOSED_BATCH_SIZE);
    let sums = &mut sums[..end - start];
    sums.fill(0);
    for (column, tables) in dist_table
        .as_chunks::<32>()
        .0
        .iter()
        .take(code_len)
        .enumerate()
    {
        let (low_table, high_table) = tables.split_at(16);
        let column = &codes[column * n + start..column * n + end];
        for (sum, &code) in sums.iter_mut().zip(column) {
            *sum = sum
                .wrapping_add(low_table[(code & 0x0f) as usize] as u16)
                .wrapping_add(high_table[(code >> 4) as usize] as u16);
        }
    }
    sums.iter().enumerate().fold(0, |mask, (i, &sum)| {
        mask | (u64::from(sum <= threshold) << i)
    })
}

/// Stores the sums of rows `start..start + 64` to `dists`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sum_transposed_batch_avx2(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [u16],
) {
    let rows = transposed_batch_sums_avx2(start, n, code_len, codes, dist_table);
    let out = dists.as_mut_ptr().add(start) as *mut __m256i;
    for (i, row) in rows.into_iter().enumerate() {
        _mm256_storeu_si256(out.add(i), row);
    }
}

/// Sums rows `start..start + 64` into four vectors of 16 rows each, in row
/// order. Each `u16` lane first accumulates a pair of adjacent byte lookups
/// (`even + 256 * odd`) plus a separate `odd` sum; the even sum is recovered at
/// the end, as in faiss' fast-scan kernels.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
unsafe fn transposed_batch_sums_avx2(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
) -> [__m256i; 4] {
    let low_mask = _mm256_set1_epi8(0x0f);
    let mut pairs = [_mm256_setzero_si256(); 2];
    let mut odds = [_mm256_setzero_si256(); 2];
    let codes = codes.as_ptr().add(start);
    for column in 0..code_len {
        let tables = dist_table.as_ptr().add(column * 32);
        let low_table = _mm256_broadcastsi128_si256(_mm_loadu_si128(tables as *const __m128i));
        let high_table =
            _mm256_broadcastsi128_si256(_mm_loadu_si128(tables.add(16) as *const __m128i));
        let column = codes.add(column * n);
        for half in 0..2 {
            let code = _mm256_loadu_si256(column.add(half * 32) as *const __m256i);
            let low = _mm256_shuffle_epi8(low_table, _mm256_and_si256(code, low_mask));
            let high = _mm256_shuffle_epi8(
                high_table,
                _mm256_and_si256(_mm256_srli_epi16(code, 4), low_mask),
            );
            // A carry out of the even byte of `low + high` is exact `u16`
            // arithmetic, so subtracting `256 * odds` still recovers the even sum.
            pairs[half] = _mm256_add_epi16(pairs[half], _mm256_add_epi16(low, high));
            odds[half] = _mm256_add_epi16(
                odds[half],
                _mm256_add_epi16(_mm256_srli_epi16(low, 8), _mm256_srli_epi16(high, 8)),
            );
        }
    }
    let mut rows = [_mm256_setzero_si256(); 4];
    for half in 0..2 {
        let evens = _mm256_sub_epi16(pairs[half], _mm256_slli_epi16(odds[half], 8));
        // Within each 128-bit lane, even rows are in `evens` and odd rows in
        // `odds`; interleave them back into row order.
        let first = _mm256_unpacklo_epi16(evens, odds[half]);
        let second = _mm256_unpackhi_epi16(evens, odds[half]);
        rows[2 * half] = _mm256_permute2x128_si256(first, second, 0x20);
        rows[2 * half + 1] = _mm256_permute2x128_si256(first, second, 0x31);
    }
    rows
}

/// Sums rows `start..start + 64` and returns the mask of those at most
/// `threshold`, writing their sums to `sums` only when the mask is non-zero.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn filter_transposed_batch_avx2(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    threshold: u16,
    sums: &mut [u16; TRANSPOSED_BATCH_SIZE],
) -> u64 {
    let rows = transposed_batch_sums_avx2(start, n, code_len, codes, dist_table);
    let limit = _mm256_set1_epi16(threshold as i16);
    let mut at_most = [_mm256_setzero_si256(); 4];
    for (flags, &row) in at_most.iter_mut().zip(rows.iter()) {
        // AVX2 has no unsigned `u16` compare, but `min(row, limit) == row`
        // holds exactly when `row <= limit`.
        *flags = _mm256_cmpeq_epi16(_mm256_min_epu16(row, limit), row);
    }
    // Packing the all-ones or zero flags to bytes is exact, but it works per
    // 128-bit lane and leaves the quadwords in row order 0, 2, 1, 3.
    let low = _mm256_permute4x64_epi64(_mm256_packs_epi16(at_most[0], at_most[1]), 0xD8);
    let high = _mm256_permute4x64_epi64(_mm256_packs_epi16(at_most[2], at_most[3]), 0xD8);
    let mask = u64::from(_mm256_movemask_epi8(low) as u32)
        | (u64::from(_mm256_movemask_epi8(high) as u32) << 32);
    if mask != 0 {
        let out = sums.as_mut_ptr() as *mut __m256i;
        for (i, row) in rows.into_iter().enumerate() {
            _mm256_storeu_si256(out.add(i), row);
        }
    }
    mask
}

/// Sums all `n` rows of [`sum_4bit_dist_table_transposed`]. The last partial
/// window uses masked loads and stores, so no row is left for scalar code.
///
/// # Safety
///
/// The host must support `avx512f` and `avx512bw`.
/// `codes` and `dist_table` must hold the `n * code_len` bytes and
/// `32 * code_len` entries [`transposed_code_len`] checks, and `dists` at
/// least the `n` slots [`transposed_dists`] checks.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
unsafe fn sum_transposed_all_avx512(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [u16],
) {
    let mut start = 0;
    while start + 2 * TRANSPOSED_BATCH_SIZE <= n {
        sum_transposed_block_avx512::<2, false>(start, n, code_len, codes, dist_table, dists, 0);
        start += 2 * TRANSPOSED_BATCH_SIZE;
    }
    if start + TRANSPOSED_BATCH_SIZE <= n {
        sum_transposed_block_avx512::<1, false>(start, n, code_len, codes, dist_table, dists, 0);
        start += TRANSPOSED_BATCH_SIZE;
    }
    if start < n {
        let row_mask = (1u64 << (n - start)) - 1;
        sum_transposed_block_avx512::<1, true>(
            start, n, code_len, codes, dist_table, dists, row_mask,
        );
    }
}

/// Stores the sums of rows `start..start + 64 * REGS`, or only of the rows set
/// in `row_mask` when `MASKED`, to `dists`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
#[allow(clippy::too_many_arguments)]
unsafe fn sum_transposed_block_avx512<const REGS: usize, const MASKED: bool>(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [u16],
    row_mask: u64,
) {
    let rows = transposed_block_sums_avx512::<REGS, MASKED>(
        start, n, code_len, codes, dist_table, row_mask,
    );
    for (reg, [first, second]) in rows.into_iter().enumerate() {
        let out = dists.as_mut_ptr().add(start + reg * 64);
        if MASKED {
            _mm512_mask_storeu_epi16(out.cast(), row_mask as u32, first);
            // With 32 or fewer tail rows `out + 32` can point past `dists`, and
            // forming that pointer is UB even when the store mask is empty.
            let high_mask = (row_mask >> 32) as u32;
            if high_mask != 0 {
                _mm512_mask_storeu_epi16(out.add(32).cast(), high_mask, second);
            }
        } else {
            _mm512_storeu_si512(out.cast(), first);
            _mm512_storeu_si512(out.add(32).cast(), second);
        }
    }
}

/// Sums rows `start..start + 64 * REGS`, or only the rows set in `row_mask`
/// when `MASKED`, into two vectors of 32 rows each per 64 rows, in row order;
/// masked-off rows sum as if their codes were zero. The even/odd `u16` split is
/// the one [`transposed_batch_sums_avx2`] uses, on 64 rows per register.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn transposed_block_sums_avx512<const REGS: usize, const MASKED: bool>(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    row_mask: u64,
) -> [[__m512i; 2]; REGS] {
    const { assert!(!MASKED || REGS == 1) };
    let low_mask = _mm512_set1_epi8(0x0f);
    let mut pairs = [_mm512_setzero_si512(); REGS];
    let mut odds = [_mm512_setzero_si512(); REGS];
    let codes = codes.as_ptr().add(start);
    for column in 0..code_len {
        let tables = dist_table.as_ptr().add(column * 32);
        let low_table = _mm512_broadcast_i32x4(_mm_loadu_si128(tables.cast()));
        let high_table = _mm512_broadcast_i32x4(_mm_loadu_si128(tables.add(16).cast()));
        let column = codes.add(column * n);
        for reg in 0..REGS {
            // A zeroing masked load costs an extra uop on Intel, so only the
            // tail pays for it. Masked-off bytes are never read.
            let code = if MASKED {
                _mm512_maskz_loadu_epi8(row_mask, column.cast())
            } else {
                _mm512_loadu_si512(column.add(reg * 64).cast())
            };
            let low = _mm512_shuffle_epi8(low_table, _mm512_and_si512(code, low_mask));
            let high = _mm512_shuffle_epi8(
                high_table,
                _mm512_and_si512(_mm512_srli_epi16::<4>(code), low_mask),
            );
            // A carry out of the even byte of `low + high` is exact `u16`
            // arithmetic, so subtracting `256 * odds` still recovers the even sum.
            pairs[reg] = _mm512_add_epi16(pairs[reg], _mm512_add_epi16(low, high));
            odds[reg] = _mm512_add_epi16(
                odds[reg],
                _mm512_add_epi16(_mm512_srli_epi16::<8>(low), _mm512_srli_epi16::<8>(high)),
            );
        }
    }
    // Unpacking works within 128-bit lanes: lane `l` of `lo` holds rows
    // `16l..16l + 8` and lane `l` of `hi` rows `16l + 8..16l + 16`. These qword
    // indices (8 and up pick from `hi`) gather lanes 0-1 into `first` and lanes
    // 2-3 into `second`, both in row order.
    let first_half = _mm512_set_epi64(11, 10, 3, 2, 9, 8, 1, 0);
    let second_half = _mm512_set_epi64(15, 14, 7, 6, 13, 12, 5, 4);
    let mut rows = [[_mm512_setzero_si512(); 2]; REGS];
    for (reg, rows) in rows.iter_mut().enumerate() {
        let evens = _mm512_sub_epi16(pairs[reg], _mm512_slli_epi16::<8>(odds[reg]));
        let lo = _mm512_unpacklo_epi16(evens, odds[reg]);
        let hi = _mm512_unpackhi_epi16(evens, odds[reg]);
        *rows = [
            _mm512_permutex2var_epi64(lo, first_half, hi),
            _mm512_permutex2var_epi64(lo, second_half, hi),
        ];
    }
    rows
}

/// [`filter_4bit_dist_table_transposed`] over all `n` rows, two 64-row batches
/// per pass; the last partial batch is masked, so no row is left for scalar
/// code.
///
/// # Safety
///
/// The host must support `avx512f` and `avx512bw`, and the slices must satisfy
/// the bounds [`transposed_code_len`] checks.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
unsafe fn filter_transposed_all_avx512(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    mut threshold: u16,
    on_batch: &mut OnBatch<'_>,
) {
    let mut sums = [0u16; TRANSPOSED_BATCH_SIZE];
    let mut start = 0;
    while start + 2 * TRANSPOSED_BATCH_SIZE <= n {
        let rows =
            transposed_block_sums_avx512::<2, false>(start, n, code_len, codes, dist_table, 0);
        for (reg, [first, second]) in rows.into_iter().enumerate() {
            // The second batch is compared only after the first one's callback,
            // against the threshold that callback returned.
            threshold = emit_rows_at_most_avx512(
                start + reg * TRANSPOSED_BATCH_SIZE,
                first,
                second,
                u64::MAX,
                threshold,
                &mut sums,
                on_batch,
            );
        }
        start += 2 * TRANSPOSED_BATCH_SIZE;
    }
    if start + TRANSPOSED_BATCH_SIZE <= n {
        let [[first, second]] =
            transposed_block_sums_avx512::<1, false>(start, n, code_len, codes, dist_table, 0);
        threshold = emit_rows_at_most_avx512(
            start,
            first,
            second,
            u64::MAX,
            threshold,
            &mut sums,
            on_batch,
        );
        start += TRANSPOSED_BATCH_SIZE;
    }
    if start < n {
        let row_mask = (1u64 << (n - start)) - 1;
        let [[first, second]] = transposed_block_sums_avx512::<1, true>(
            start, n, code_len, codes, dist_table, row_mask,
        );
        emit_rows_at_most_avx512(
            start, first, second, row_mask, threshold, &mut sums, on_batch,
        );
    }
}

/// Calls `on_batch` for the rows of the batch at `start` that are in
/// `row_mask` and at most `threshold`, if any, and returns the threshold for
/// the next batch.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f,avx512bw")]
#[inline]
unsafe fn emit_rows_at_most_avx512(
    start: usize,
    first: __m512i,
    second: __m512i,
    row_mask: u64,
    threshold: u16,
    sums: &mut [u16; TRANSPOSED_BATCH_SIZE],
    on_batch: &mut OnBatch<'_>,
) -> u16 {
    let limit = _mm512_set1_epi16(threshold as i16);
    let mask = (u64::from(_mm512_cmple_epu16_mask(first, limit))
        | (u64::from(_mm512_cmple_epu16_mask(second, limit)) << 32))
        & row_mask;
    if mask == 0 {
        return threshold;
    }
    _mm512_storeu_si512(sums.as_mut_ptr().cast(), first);
    _mm512_storeu_si512(sums.as_mut_ptr().add(32).cast(), second);
    on_batch(start, mask, sums)
}

/// Stores the sums of rows `start..start + 64` to `dists`.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[inline]
unsafe fn sum_transposed_batch_neon(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    dists: &mut [u16],
) {
    let rows = transposed_batch_sums_neon(start, n, code_len, codes, dist_table);
    let out = dists.as_mut_ptr().add(start);
    for (i, row) in rows.into_iter().enumerate() {
        vst1q_u16(out.add(i * 8), row);
    }
}

/// Sums rows `start..start + 64` with widening adds into eight vectors of 8
/// rows each, in row order.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[inline]
unsafe fn transposed_batch_sums_neon(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
) -> [uint16x8_t; 8] {
    let low_mask = vdupq_n_u8(0x0f);
    let mut sums = [vdupq_n_u16(0); 8];
    let codes = codes.as_ptr().add(start);
    for column in 0..code_len {
        let tables = dist_table.as_ptr().add(column * 32);
        let low_table = vld1q_u8(tables);
        let high_table = vld1q_u8(tables.add(16));
        let column = codes.add(column * n);
        for quarter in 0..4 {
            let code = vld1q_u8(column.add(quarter * 16));
            let low = vqtbl1q_u8(low_table, vandq_u8(code, low_mask));
            let high = vqtbl1q_u8(high_table, vshrq_n_u8::<4>(code));
            let first = &mut sums[quarter * 2];
            *first = vaddw_u8(*first, vget_low_u8(low));
            *first = vaddw_u8(*first, vget_low_u8(high));
            let second = &mut sums[quarter * 2 + 1];
            *second = vaddw_high_u8(*second, low);
            *second = vaddw_high_u8(*second, high);
        }
    }
    sums
}

/// Sums rows `start..start + 64` and returns the mask of those at most
/// `threshold`, writing their sums to `sums` only when the mask is non-zero.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
unsafe fn filter_transposed_batch_neon(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[u8],
    threshold: u16,
    sums: &mut [u16; TRANSPOSED_BATCH_SIZE],
) -> u64 {
    let rows = transposed_batch_sums_neon(start, n, code_len, codes, dist_table);
    let limit = vdupq_n_u16(threshold);
    let mut at_most = [vdupq_n_u16(0); 8];
    let mut any = vdupq_n_u16(0);
    for (flags, &row) in at_most.iter_mut().zip(rows.iter()) {
        *flags = vcleq_u16(row, limit);
        any = vorrq_u16(any, *flags);
    }
    // Most batches have no row at or below the threshold once it is tight, so
    // they skip building the mask.
    if vmaxvq_u16(any) == 0 {
        return 0;
    }
    let bits = [1u8, 2, 4, 8, 16, 32, 64, 128];
    let bits = vld1_u8(bits.as_ptr());
    let mut mask = 0u64;
    for (i, (&flags, &row)) in at_most.iter().zip(rows.iter()).enumerate() {
        vst1q_u16(sums.as_mut_ptr().add(i * 8), row);
        let byte = vaddv_u8(vand_u8(vmovn_u16(flags), bits));
        mask |= u64::from(byte) << (i * 8);
    }
    mask
}

/// Exact `f32` sum of one row of a 4-bit PQ distance table over column-major
/// codes: the reference every exact `f32` kernel below reproduces.
///
/// `codes` and `dist_table` have the layout [`sum_4bit_dist_table_transposed`]
/// describes, with `f32` entries. Starting from `-0.0`, each column adds the
/// pair `low + high` its code byte selects, as one value and in column order:
/// `(0..code_len).fold(-0.0, |acc, c| acc + (low(c) + high(c)))`. Rust never
/// contracts or reassociates these adds.
///
/// ```
/// use lance_linalg::simd::dist_table::sum_4bit_dist_table_f32_row;
///
/// // One column: row 0 selects low entry 1, row 1 selects high entry 2.
/// let codes = [0x01, 0x20];
/// let mut dist_table = [0.0f32; 32];
/// dist_table[1] = 1.5;
/// dist_table[16 + 2] = 2.5;
/// assert_eq!(sum_4bit_dist_table_f32_row(2, 1, &codes, &dist_table, 1), 2.5);
/// ```
///
/// # Panics
///
/// If `row >= n`, `codes` holds fewer than `n * code_len` bytes or
/// `dist_table` fewer than `32 * code_len` entries.
// Inlined into per-row callers such as `PQDistCalculator::distance`, which the
// workspace builds without LTO.
#[inline]
pub fn sum_4bit_dist_table_f32_row(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    row: usize,
) -> f32 {
    assert!(row < n, "row {row} is out of range for {n} rows");
    let dist_table = column_tables(dist_table, code_len);
    transposed_code_len(n, codes, dist_table);
    f32_row_sum(n, codes, f32_tables(dist_table), row)
}

/// Exact `f32` sums of all `n` rows of a 4-bit PQ distance table over
/// column-major codes, writing row `r` to `dists[r]`.
///
/// Every backend performs, per row, the two IEEE-754 additions per column of
/// [`sum_4bit_dist_table_f32_row`] in the same order, from the same `-0.0`
/// start, so each sum is bit-identical to it. SIMD lanes each hold one row,
/// table lookups are bit copies and vector adds (`vaddps`, NEON `fadd`) round
/// like scalar ones (`addss`, `fadd`) under the same MXCSR or FPCR. The one
/// exception is NaN, which only non-finite tables produce: both paths then
/// return NaN, but not necessarily with the same sign or payload.
///
/// ```
/// use lance_linalg::simd::dist_table::sum_4bit_dist_table_f32_transposed;
///
/// // One column: row 0 selects low entry 1, row 1 selects high entry 2.
/// let codes = [0x01, 0x20];
/// let mut dist_table = [0.0f32; 32];
/// dist_table[1] = 1.5;
/// dist_table[16 + 2] = 2.5;
/// let mut dists = [0.0f32; 2];
/// sum_4bit_dist_table_f32_transposed(2, 1, &codes, &dist_table, &mut dists);
/// assert_eq!(dists, [1.5, 2.5]);
/// ```
///
/// # Panics
///
/// If `codes` holds fewer than `n * code_len` bytes, `dist_table` fewer than
/// `32 * code_len` entries or `dists` fewer than `n` slots.
pub fn sum_4bit_dist_table_f32_transposed(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    dists: &mut [f32],
) {
    let dist_table = column_tables(dist_table, code_len);
    SUM_F32_TRANSPOSED.get().call(codes, dist_table, n, dists);
}

/// Exact `f32` sums of the selected `rows`, writing the sum of `rows[i]` to
/// `dists[i]`; rows may repeat and come in any order.
///
/// Sums are bit-identical to [`sum_4bit_dist_table_f32_row`], for the reasons
/// [`sum_4bit_dist_table_f32_transposed`] gives. The SIMD backends score 16
/// rows at a time, so a caller rescoring candidates in order loses little by
/// passing 16 per call.
///
/// ```
/// use lance_linalg::simd::dist_table::sum_4bit_dist_table_f32_rows;
///
/// let codes = [0x01, 0x20];
/// let mut dist_table = [0.0f32; 32];
/// dist_table[1] = 1.5;
/// dist_table[16 + 2] = 2.5;
/// let mut dists = [0.0f32; 3];
/// sum_4bit_dist_table_f32_rows(2, 1, &codes, &dist_table, &[1, 0, 1], &mut dists);
/// assert_eq!(dists, [2.5, 1.5, 2.5]);
/// ```
///
/// # Panics
///
/// If any row is `>= n`, `codes` holds fewer than `n * code_len` bytes,
/// `dist_table` fewer than `32 * code_len` entries or `dists` fewer than
/// `rows.len()` slots.
pub fn sum_4bit_dist_table_f32_rows(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    rows: &[u32],
    dists: &mut [f32],
) {
    let dist_table = column_tables(dist_table, code_len);
    SUM_F32_ROWS.get().call(codes, dist_table, n, rows, dists);
}

/// Exact `f32` sums of all `n` rows: `(codes, dist_table, n, dists)`, with one
/// column per 32 entries of `dist_table`.
type SumF32TransposedFn = unsafe fn(&[u8], &[f32], usize, &mut [f32]);

lance_core::dispatch! {
    static SUM_F32_TRANSPOSED: Dispatch<SumF32TransposedFn> = {
        #[cfg(target_arch = "x86_64")]
        {
            &[SUM_F32_TRANSPOSED_AVX512, SUM_F32_TRANSPOSED_AVX2, SUM_F32_TRANSPOSED_SCALAR]
        }
        #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
        {
            &[SUM_F32_TRANSPOSED_NEON, SUM_F32_TRANSPOSED_SCALAR]
        }
        #[cfg(not(any(target_arch = "x86_64", all(target_arch = "aarch64", target_endian = "little"))))]
        {
            &[SUM_F32_TRANSPOSED_SCALAR]
        }
    };
}

/// Exact `f32` sums of selected rows: `(codes, dist_table, n, rows, dists)`.
type SumF32RowsFn = unsafe fn(&[u8], &[f32], usize, &[u32], &mut [f32]);

lance_core::dispatch! {
    static SUM_F32_ROWS: Dispatch<SumF32RowsFn> = {
        // A NEON kernel measured no faster than scalar on Graviton3: per 16
        // rows it gathers the code bytes and deinterleaves every column's
        // tables, which costs more than its lookups save.
        #[cfg(target_arch = "x86_64")]
        {
            &[SUM_F32_ROWS_AVX512, SUM_F32_ROWS_AVX2, SUM_F32_ROWS_SCALAR]
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            &[SUM_F32_ROWS_SCALAR]
        }
    };
}

/// Rows per `f32` lane group: one `zmm` register on AVX-512, two `ymm` on AVX2,
/// four `q` registers on NEON.
#[cfg(any(
    target_arch = "x86_64",
    all(target_arch = "aarch64", target_endian = "little")
))]
const F32_GROUP_ROWS: usize = 16;
/// Rows per block of the scalar pair-table path, and the fewest rows it takes:
/// building the 256 pairs of a column costs about as much as summing 256 rows.
const F32_PAIR_TABLE_BLOCK_ROWS: usize = 256;

/// One 32-entry table per code column: 16 entries for the low nibble, then 16
/// for the high one.
#[inline]
fn f32_tables(dist_table: &[f32]) -> &[[f32; 32]] {
    dist_table.as_chunks::<32>().0
}

#[inline]
fn f32_row_sum(n: usize, codes: &[u8], tables: &[[f32; 32]], row: usize) -> f32 {
    // An explicit fold rather than `Iterator::sum` pins the `-0.0` start.
    tables
        .iter()
        .enumerate()
        .fold(-0.0f32, |acc, (column, table)| {
            let code = codes[column * n + row];
            acc + (table[(code & 0x0f) as usize] + table[16 + (code >> 4) as usize])
        })
}

// The SIMD kernels offset the code pointer by the first row before the column
// loop, which with no columns would point past empty `codes`, so they leave
// that case, where every sum is `-0.0`, to scalar code. They also need at
// least one full lane group.

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(SUM_F32_TRANSPOSED_SCALAR: SumF32TransposedFn)]
    fn sum_f32_transposed_scalar(codes: &[u8], dist_table: &[f32], n: usize, dists: &mut [f32]) {
        transposed_code_len(n, codes, dist_table);
        let dists = transposed_dists(dists, n);
        sum_f32_transposed_rows_scalar(n, codes, f32_tables(dist_table), dists);
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx512f")]
    #[candidate(SUM_F32_TRANSPOSED_AVX512: SumF32TransposedFn)]
    fn sum_f32_transposed_avx512(codes: &[u8], dist_table: &[f32], n: usize, dists: &mut [f32]) {
        let code_len = transposed_code_len(n, codes, dist_table);
        let dists = transposed_dists(dists, n);
        if code_len == 0 || n < F32_GROUP_ROWS {
            sum_f32_transposed_rows_scalar(n, codes, f32_tables(dist_table), dists);
            return;
        }
        // SAFETY: The checks above bound every load and store of the kernel.
        unsafe { sum_f32_transposed_all_avx512(n, code_len, codes, dist_table, dists) };
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx2")]
    #[candidate(SUM_F32_TRANSPOSED_AVX2: SumF32TransposedFn)]
    fn sum_f32_transposed_avx2(codes: &[u8], dist_table: &[f32], n: usize, dists: &mut [f32]) {
        let code_len = transposed_code_len(n, codes, dist_table);
        let dists = transposed_dists(dists, n);
        if code_len == 0 || n < F32_GROUP_ROWS / 2 {
            sum_f32_transposed_rows_scalar(n, codes, f32_tables(dist_table), dists);
            return;
        }
        // SAFETY: The checks above bound every load and store of the kernel.
        unsafe { sum_f32_transposed_all_avx2(n, code_len, codes, dist_table, dists) };
    }
}

#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
lance_core::target_kernel! {
    #[target_features("neon")]
    #[candidate(SUM_F32_TRANSPOSED_NEON: SumF32TransposedFn)]
    fn sum_f32_transposed_neon(codes: &[u8], dist_table: &[f32], n: usize, dists: &mut [f32]) {
        let code_len = transposed_code_len(n, codes, dist_table);
        let dists = transposed_dists(dists, n);
        if code_len == 0 || n < F32_GROUP_ROWS {
            sum_f32_transposed_rows_scalar(n, codes, f32_tables(dist_table), dists);
            return;
        }
        // SAFETY: The checks above bound every load and store of the kernel.
        unsafe { sum_f32_transposed_all_neon(n, code_len, codes, dist_table, dists) };
    }
}

/// Checks the bounds of [`SumF32RowsFn`] and returns the code column count and
/// the `dists` slots of `rows`. Together these keep every gathered code byte,
/// table load and store in bounds.
#[inline]
fn f32_rows_bounds<'a>(
    codes: &[u8],
    dist_table: &[f32],
    n: usize,
    rows: &[u32],
    dists: &'a mut [f32],
) -> (usize, &'a mut [f32]) {
    let code_len = transposed_code_len(n, codes, dist_table);
    assert!(
        dists.len() >= rows.len(),
        "dists has {} slots, fewer than the {} rows",
        dists.len(),
        rows.len()
    );
    let max_row = rows.iter().max();
    assert!(
        max_row.is_none_or(|&row| (row as usize) < n),
        "row {max_row:?} is out of range for {n} rows"
    );
    (code_len, &mut dists[..rows.len()])
}

lance_core::target_kernel! {
    #[target_features()]
    #[candidate(SUM_F32_ROWS_SCALAR: SumF32RowsFn)]
    fn sum_f32_rows_scalar(
        codes: &[u8],
        dist_table: &[f32],
        n: usize,
        rows: &[u32],
        dists: &mut [f32],
    ) {
        let (_, dists) = f32_rows_bounds(codes, dist_table, n, rows, dists);
        sum_f32_selected_rows_scalar(n, codes, f32_tables(dist_table), rows, dists);
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx512f")]
    #[candidate(SUM_F32_ROWS_AVX512: SumF32RowsFn)]
    fn sum_f32_rows_avx512(
        codes: &[u8],
        dist_table: &[f32],
        n: usize,
        rows: &[u32],
        dists: &mut [f32],
    ) {
        let (code_len, dists) = f32_rows_bounds(codes, dist_table, n, rows, dists);
        // SAFETY: The checks above bound every access of the kernel.
        unsafe { sum_f32_selected_rows_avx512(n, code_len, codes, dist_table, rows, dists) };
    }
}

#[cfg(target_arch = "x86_64")]
lance_core::target_kernel! {
    #[target_features("avx2")]
    #[candidate(SUM_F32_ROWS_AVX2: SumF32RowsFn)]
    fn sum_f32_rows_avx2(
        codes: &[u8],
        dist_table: &[f32],
        n: usize,
        rows: &[u32],
        dists: &mut [f32],
    ) {
        let (code_len, dists) = f32_rows_bounds(codes, dist_table, n, rows, dists);
        // SAFETY: The checks above bound every access of the kernel.
        unsafe { sum_f32_selected_rows_avx2(n, code_len, codes, dist_table, rows, dists) };
    }
}

/// Scalar [`sum_4bit_dist_table_f32_transposed`].
fn sum_f32_transposed_rows_scalar(n: usize, codes: &[u8], tables: &[[f32; 32]], dists: &mut [f32]) {
    let dists = &mut dists[..n];
    if n < F32_PAIR_TABLE_BLOCK_ROWS {
        for (row, dist) in dists.iter_mut().enumerate() {
            *dist = f32_row_sum(n, codes, tables, row);
        }
        return;
    }
    // Every byte of a column selects one of 256 pair sums `low + high`. The
    // precomputed pair is the very value the per-row sum adds, so sums stay
    // bit-identical while each row needs one lookup per byte instead of two.
    let pair_tables = tables
        .iter()
        .map(|table| {
            std::array::from_fn::<f32, 256, _>(|byte| table[byte & 0x0f] + table[16 + (byte >> 4)])
        })
        .collect::<Vec<_>>();
    dists.fill(-0.0);
    for block_start in (0..n).step_by(F32_PAIR_TABLE_BLOCK_ROWS) {
        let block_end = (block_start + F32_PAIR_TABLE_BLOCK_ROWS).min(n);
        // A block's sums stay in L1 while every code column is added to them.
        let block = &mut dists[block_start..block_end];
        for (column, pair_table) in pair_tables.iter().enumerate() {
            let codes = &codes[column * n + block_start..column * n + block_end];
            for (dist, &code) in block.iter_mut().zip(codes) {
                *dist += pair_table[code as usize];
            }
        }
    }
}

/// Scalar [`sum_4bit_dist_table_f32_rows`]. Eight rows at a time overlap their
/// otherwise serial add chains.
fn sum_f32_selected_rows_scalar(
    n: usize,
    codes: &[u8],
    tables: &[[f32; 32]],
    rows: &[u32],
    dists: &mut [f32],
) {
    const LANES: usize = 8;
    let score = |rows: &[u32], dists: &mut [f32]| {
        let mut acc = [-0.0f32; LANES];
        for (column, table) in tables.iter().enumerate() {
            let codes = &codes[column * n..(column + 1) * n];
            for (acc, &row) in acc.iter_mut().zip(rows) {
                let code = codes[row as usize];
                *acc += table[(code & 0x0f) as usize] + table[16 + (code >> 4) as usize];
            }
        }
        for (dist, acc) in dists.iter_mut().zip(acc) {
            *dist = acc;
        }
    };
    let (row_groups, row_tail) = rows.as_chunks::<LANES>();
    let (dist_groups, dist_tail) = dists.as_chunks_mut::<LANES>();
    for (rows, dists) in row_groups.iter().zip(dist_groups) {
        score(rows, dists);
    }
    if !row_tail.is_empty() {
        score(row_tail, dist_tail);
    }
}

/// The code bytes of `rows` in the column starting at `column`, row `i` in
/// byte `i`. Packing them in general-purpose registers avoids the failed
/// store-to-load forwarding of 16 byte stores read back as one vector.
///
/// # Safety
///
/// `column.add(row)` must be readable for every row.
#[cfg(target_arch = "x86_64")]
#[inline]
unsafe fn gather_code_bytes(column: *const u8, rows: &[usize; F32_GROUP_ROWS]) -> __m128i {
    let pack = |rows: &[usize]| {
        rows.iter()
            .rev()
            .fold(0u64, |word, &row| (word << 8) | *column.add(row) as u64)
    };
    _mm_set_epi64x(pack(&rows[8..]) as i64, pack(&rows[..8]) as i64)
}

/// `rows` as offsets into a column, padded to a full group with `rows[0]`, a
/// valid row whose extra sums are discarded.
#[cfg(target_arch = "x86_64")]
fn padded_group_rows(rows: &[u32]) -> [usize; F32_GROUP_ROWS] {
    let mut group = [rows[0] as usize; F32_GROUP_ROWS];
    for (slot, &row) in group.iter_mut().zip(rows) {
        *slot = row as usize;
    }
    group
}

/// `low[code & 15] + high[code >> 4]` per lane of 32-bit codes below 256.
/// `vpermps` reads only index bits 3:0, so the low nibble needs no mask and
/// the shifted code is exactly the high nibble.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
#[inline]
fn lookup_pair_avx512(code: __m512i, low_table: __m512, high_table: __m512) -> __m512 {
    _mm512_add_ps(
        _mm512_permutexvar_ps(code, low_table),
        _mm512_permutexvar_ps(_mm512_srli_epi32::<4>(code), high_table),
    )
}

/// Sums all `n` rows in 256-row blocks, then 16-row groups. A last partial
/// group is summed as the 16 rows ending at `n`, rewriting some sums of the
/// previous group with the same values.
///
/// # Safety
///
/// The host must support `avx512f` and `n >= 16`.
/// `codes` and `dist_table` must hold the `n * code_len` bytes and
/// `32 * code_len` entries [`transposed_code_len`] checks, and `dists` at
/// least the `n` slots [`transposed_dists`] checks.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
unsafe fn sum_f32_transposed_all_avx512(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    dists: &mut [f32],
) {
    const BLOCK_GROUPS: usize = 16;
    debug_assert!(n >= F32_GROUP_ROWS);
    let mut start = 0;
    while start + BLOCK_GROUPS * F32_GROUP_ROWS <= n {
        sum_f32_transposed_block_avx512::<BLOCK_GROUPS>(
            start, n, code_len, codes, dist_table, dists,
        );
        start += BLOCK_GROUPS * F32_GROUP_ROWS;
    }
    while start + F32_GROUP_ROWS <= n {
        sum_f32_transposed_block_avx512::<1>(start, n, code_len, codes, dist_table, dists);
        start += F32_GROUP_ROWS;
    }
    if start < n {
        sum_f32_transposed_block_avx512::<1>(
            n - F32_GROUP_ROWS,
            n,
            code_len,
            codes,
            dist_table,
            dists,
        );
    }
}

/// Sums rows `start..start + 16 * GROUPS`, one register of 16 rows per group,
/// each an independent add chain.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
#[inline]
unsafe fn sum_f32_transposed_block_avx512<const GROUPS: usize>(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    dists: &mut [f32],
) {
    let mut acc = [_mm512_set1_ps(-0.0); GROUPS];
    let codes = codes.as_ptr().add(start);
    for column in 0..code_len {
        let tables = dist_table.as_ptr().add(column * 32);
        let low_table = _mm512_loadu_ps(tables);
        let high_table = _mm512_loadu_ps(tables.add(16));
        let column = codes.add(column * n);
        for (group, acc) in acc.iter_mut().enumerate() {
            let code =
                _mm512_cvtepu8_epi32(_mm_loadu_si128(column.add(group * F32_GROUP_ROWS).cast()));
            *acc = _mm512_add_ps(*acc, lookup_pair_avx512(code, low_table, high_table));
        }
    }
    let out = dists.as_mut_ptr().add(start);
    for (group, acc) in acc.iter().enumerate() {
        _mm512_storeu_ps(out.add(group * F32_GROUP_ROWS), *acc);
    }
}

/// Sums `rows` 16 at a time, gathering each column's code bytes first.
///
/// # Safety
///
/// The host must support `avx512f`, and the slices must satisfy the bounds
/// [`f32_rows_bounds`] checks, with `dists.len() == rows.len()`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx512f")]
unsafe fn sum_f32_selected_rows_avx512(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    rows: &[u32],
    dists: &mut [f32],
) {
    for (rows, dists) in rows
        .chunks(F32_GROUP_ROWS)
        .zip(dists.chunks_mut(F32_GROUP_ROWS))
    {
        let rows = padded_group_rows(rows);
        let mut acc = _mm512_set1_ps(-0.0);
        for column in 0..code_len {
            let tables = dist_table.as_ptr().add(column * 32);
            let code =
                _mm512_cvtepu8_epi32(gather_code_bytes(codes.as_ptr().add(column * n), &rows));
            acc = _mm512_add_ps(
                acc,
                lookup_pair_avx512(
                    code,
                    _mm512_loadu_ps(tables),
                    _mm512_loadu_ps(tables.add(16)),
                ),
            );
        }
        let mut sums = [0.0f32; F32_GROUP_ROWS];
        _mm512_storeu_ps(sums.as_mut_ptr(), acc);
        dists.copy_from_slice(&sums[..dists.len()]);
    }
}

/// `low[code & 15] + high[code >> 4]` per lane of 32-bit codes below 256,
/// with each 16-entry table split into two registers. `vpermps` reads index
/// bits 2:0 and `blendv` picks the upper half by the sign bit, so bit 3 of the
/// code (bit 7 for the high nibble) is shifted into it.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
fn lookup_pair_avx2(code: __m256i, low_table: [__m256; 2], high_table: [__m256; 2]) -> __m256 {
    let low = _mm256_blendv_ps(
        _mm256_permutevar8x32_ps(low_table[0], code),
        _mm256_permutevar8x32_ps(low_table[1], code),
        _mm256_castsi256_ps(_mm256_slli_epi32::<28>(code)),
    );
    let high_code = _mm256_srli_epi32::<4>(code);
    let high = _mm256_blendv_ps(
        _mm256_permutevar8x32_ps(high_table[0], high_code),
        _mm256_permutevar8x32_ps(high_table[1], high_code),
        _mm256_castsi256_ps(_mm256_slli_epi32::<24>(code)),
    );
    _mm256_add_ps(low, high)
}

/// The two halves of each 16-entry table of `column`, low table first.
///
/// # Safety
///
/// `dist_table.add(32 * column)` must be readable for 32 entries.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
unsafe fn load_tables_avx2(dist_table: *const f32, column: usize) -> ([__m256; 2], [__m256; 2]) {
    let tables = dist_table.add(column * 32);
    (
        [_mm256_loadu_ps(tables), _mm256_loadu_ps(tables.add(8))],
        [
            _mm256_loadu_ps(tables.add(16)),
            _mm256_loadu_ps(tables.add(24)),
        ],
    )
}

/// Sums all `n` rows in 32-row blocks, then 8-row groups, ending with the 8
/// rows that end at `n` like [`sum_f32_transposed_all_avx512`].
///
/// # Safety
///
/// The host must support `avx2` and `n >= 8`.
/// `codes` and `dist_table` must hold the `n * code_len` bytes and
/// `32 * code_len` entries [`transposed_code_len`] checks, and `dists` at
/// least the `n` slots [`transposed_dists`] checks.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sum_f32_transposed_all_avx2(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    dists: &mut [f32],
) {
    const BLOCK_GROUPS: usize = 4;
    const GROUP_ROWS: usize = F32_GROUP_ROWS / 2;
    debug_assert!(n >= GROUP_ROWS);
    let mut start = 0;
    while start + BLOCK_GROUPS * GROUP_ROWS <= n {
        sum_f32_transposed_block_avx2::<BLOCK_GROUPS>(start, n, code_len, codes, dist_table, dists);
        start += BLOCK_GROUPS * GROUP_ROWS;
    }
    while start + GROUP_ROWS <= n {
        sum_f32_transposed_block_avx2::<1>(start, n, code_len, codes, dist_table, dists);
        start += GROUP_ROWS;
    }
    if start < n {
        sum_f32_transposed_block_avx2::<1>(n - GROUP_ROWS, n, code_len, codes, dist_table, dists);
    }
}

/// Sums rows `start..start + 8 * GROUPS`, one register of 8 rows per group.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[inline]
unsafe fn sum_f32_transposed_block_avx2<const GROUPS: usize>(
    start: usize,
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    dists: &mut [f32],
) {
    const GROUP_ROWS: usize = F32_GROUP_ROWS / 2;
    let mut acc = [_mm256_set1_ps(-0.0); GROUPS];
    let codes = codes.as_ptr().add(start);
    for column in 0..code_len {
        let (low_table, high_table) = load_tables_avx2(dist_table.as_ptr(), column);
        let column = codes.add(column * n);
        for (group, acc) in acc.iter_mut().enumerate() {
            let code = _mm256_cvtepu8_epi32(_mm_loadl_epi64(column.add(group * GROUP_ROWS).cast()));
            *acc = _mm256_add_ps(*acc, lookup_pair_avx2(code, low_table, high_table));
        }
    }
    let out = dists.as_mut_ptr().add(start);
    for (group, acc) in acc.iter().enumerate() {
        _mm256_storeu_ps(out.add(group * GROUP_ROWS), *acc);
    }
}

/// Sums `rows` 16 at a time in two 8-row registers, gathering each column's
/// code bytes first.
///
/// # Safety
///
/// As for [`sum_f32_selected_rows_avx512`], with `avx2` in place of `avx512f`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sum_f32_selected_rows_avx2(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    rows: &[u32],
    dists: &mut [f32],
) {
    for (rows, dists) in rows
        .chunks(F32_GROUP_ROWS)
        .zip(dists.chunks_mut(F32_GROUP_ROWS))
    {
        let rows = padded_group_rows(rows);
        let mut acc = [_mm256_set1_ps(-0.0); 2];
        for column in 0..code_len {
            let (low_table, high_table) = load_tables_avx2(dist_table.as_ptr(), column);
            let code = gather_code_bytes(codes.as_ptr().add(column * n), &rows);
            let codes = [
                _mm256_cvtepu8_epi32(code),
                _mm256_cvtepu8_epi32(_mm_unpackhi_epi64(code, code)),
            ];
            for (acc, code) in acc.iter_mut().zip(codes) {
                *acc = _mm256_add_ps(*acc, lookup_pair_avx2(code, low_table, high_table));
            }
        }
        let mut sums = [0.0f32; F32_GROUP_ROWS];
        _mm256_storeu_ps(sums.as_mut_ptr(), acc[0]);
        _mm256_storeu_ps(sums.as_mut_ptr().add(F32_GROUP_ROWS / 2), acc[1]);
        dists.copy_from_slice(&sums[..dists.len()]);
    }
}

/// The entries of a 16-entry table that 16 nibbles select, as four vectors of
/// 4 rows in row order. `planes` is the table as `vld4q_u8` loads it: plane `b`
/// holds byte `b` of every little-endian entry, so one `tbl` per plane looks up
/// that byte for all 16 nibbles, and two rounds of zips reassemble the four
/// bytes of each row into one lane, bit for bit.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
fn lookup_neon(planes: uint8x16x4_t, nibbles: uint8x16_t) -> [float32x4_t; 4] {
    let byte0 = vqtbl1q_u8(planes.0, nibbles);
    let byte1 = vqtbl1q_u8(planes.1, nibbles);
    let byte2 = vqtbl1q_u8(planes.2, nibbles);
    let byte3 = vqtbl1q_u8(planes.3, nibbles);
    // Bytes 0 and 1, then 2 and 3, of rows 0..8 and 8..16 as `u16` lanes.
    let low_halves = [
        vreinterpretq_u16_u8(vzip1q_u8(byte0, byte1)),
        vreinterpretq_u16_u8(vzip2q_u8(byte0, byte1)),
    ];
    let high_halves = [
        vreinterpretq_u16_u8(vzip1q_u8(byte2, byte3)),
        vreinterpretq_u16_u8(vzip2q_u8(byte2, byte3)),
    ];
    [
        vreinterpretq_f32_u16(vzip1q_u16(low_halves[0], high_halves[0])),
        vreinterpretq_f32_u16(vzip2q_u16(low_halves[0], high_halves[0])),
        vreinterpretq_f32_u16(vzip1q_u16(low_halves[1], high_halves[1])),
        vreinterpretq_f32_u16(vzip2q_u16(low_halves[1], high_halves[1])),
    ]
}

/// `low[code & 15] + high[code >> 4]` for 16 code bytes, as four vectors of 4
/// rows in row order.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
fn lookup_pair_neon(
    code: uint8x16_t,
    low_table: uint8x16x4_t,
    high_table: uint8x16x4_t,
) -> [float32x4_t; 4] {
    let low = lookup_neon(low_table, vandq_u8(code, vdupq_n_u8(0x0f)));
    let high = lookup_neon(high_table, vshrq_n_u8::<4>(code));
    [
        vaddq_f32(low[0], high[0]),
        vaddq_f32(low[1], high[1]),
        vaddq_f32(low[2], high[2]),
        vaddq_f32(low[3], high[3]),
    ]
}

/// Sums all `n` rows in 32-row blocks, then 16-row groups, ending with the 16
/// rows that end at `n` like the x86 kernels.
///
/// # Safety
///
/// `n >= 16`.
/// `codes` and `dist_table` must hold the `n * code_len` bytes and
/// `32 * code_len` entries [`transposed_code_len`] checks, and `dists` at
/// least the `n` slots [`transposed_dists`] checks.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
unsafe fn sum_f32_transposed_all_neon(
    n: usize,
    code_len: usize,
    codes: &[u8],
    dist_table: &[f32],
    dists: &mut [f32],
) {
    // Two groups hold 8 accumulators next to the 8 table planes and the
    // lookup temporaries, within the 32 vector registers.
    const BLOCK_GROUPS: usize = 2;
    debug_assert!(n >= F32_GROUP_ROWS);
    // Deinterleaving once here rather than per block and column: on Graviton3
    // a `vld4q_u8` costs about as much as the lookups of a 16-row group.
    let planes: Vec<[uint8x16x4_t; 2]> = (0..code_len)
        .map(|column| {
            let tables = dist_table.as_ptr().add(column * 32);
            [vld4q_u8(tables.cast()), vld4q_u8(tables.add(16).cast())]
        })
        .collect();
    let mut start = 0;
    while start + BLOCK_GROUPS * F32_GROUP_ROWS <= n {
        sum_f32_transposed_block_neon::<BLOCK_GROUPS>(start, n, codes, &planes, dists);
        start += BLOCK_GROUPS * F32_GROUP_ROWS;
    }
    while start + F32_GROUP_ROWS <= n {
        sum_f32_transposed_block_neon::<1>(start, n, codes, &planes, dists);
        start += F32_GROUP_ROWS;
    }
    if start < n {
        sum_f32_transposed_block_neon::<1>(n - F32_GROUP_ROWS, n, codes, &planes, dists);
    }
}

/// Sums rows `start..start + 16 * GROUPS` over the columns whose low and high
/// table `planes` hold, four registers of 4 rows per group, each an
/// independent add chain.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[target_feature(enable = "neon")]
#[inline]
unsafe fn sum_f32_transposed_block_neon<const GROUPS: usize>(
    start: usize,
    n: usize,
    codes: &[u8],
    planes: &[[uint8x16x4_t; 2]],
    dists: &mut [f32],
) {
    let mut acc = [[vdupq_n_f32(-0.0); 4]; GROUPS];
    let codes = codes.as_ptr().add(start);
    for (column, &[low_table, high_table]) in planes.iter().enumerate() {
        let column = codes.add(column * n);
        for (group, acc) in acc.iter_mut().enumerate() {
            let code = vld1q_u8(column.add(group * F32_GROUP_ROWS));
            let pairs = lookup_pair_neon(code, low_table, high_table);
            for (acc, pair) in acc.iter_mut().zip(pairs) {
                *acc = vaddq_f32(*acc, pair);
            }
        }
    }
    let out = dists.as_mut_ptr().add(start);
    for (group, acc) in acc.iter().enumerate() {
        for (quarter, acc) in acc.iter().enumerate() {
            vst1q_f32(out.add(group * F32_GROUP_ROWS + quarter * 4), *acc);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_perm0_inverse_matches_perm0() {
        for (idx, &value) in PERM0.iter().enumerate() {
            assert_eq!(PERM0_INVERSE[value], idx);
        }
    }

    #[test]
    fn test_sum_4bit_dist_table_basic() {
        // we have 32 vectors
        let n = 32;

        // each code is 2 bytes (16 dim), so code_len = 2
        let code_len = 2;

        let codes = [
            0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, // codes[0..8]
            0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, // codes[8..16]
            0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, // codes[16..24]
            0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, // codes[24..32]
        ];
        let codes = codes.repeat(n * code_len / codes.len());

        let mut dist_table = vec![0u8; 16 * 4];
        for (i, dist) in dist_table.iter_mut().enumerate() {
            *dist = (i % 16 + 1) as u8;
        }

        // Test the function
        let mut dists = vec![0u16; n];
        sum_4bit_dist_table(n, code_len, &codes, &dist_table, &mut dists);

        // Compare with reference implementation
        let mut expected_dists = vec![0u16; n];
        sum_4bit_dist_table_scalar(code_len, &codes, &dist_table, &mut expected_dists);

        assert_eq!(dists, expected_dists);
        // the vector 1's code is the low 4bits of codes[PERM0_INVERSE[1]] = codes[2],
        // the first 4 bits are the low 4 bits of codes[2], so it's 0x6,
        // the second 4 bits are the low 4 bits of codes[2 + 16], so it's 0xb,
        // the third 4 bits are the same as the first 4 bits, so it's 0x6,
        // the fourth 4 bits are the same as the second 4 bits, so it's 0xb,

        // so the distance is 2 * (dist_table[0x6] + dist_table[0xb + 16]) = 2*(7 + 12) = 38
        assert_eq!(dists[1], 38);
    }

    #[test]
    fn test_sum_4bit_dist_table_overwrites_output() {
        let n = BATCH_SIZE;
        let code_len = 16;
        let codes = vec![0x12; n * code_len];
        let dist_table = vec![1u8; BATCH_SIZE * code_len];

        let mut expected = vec![u16::MAX; n];
        sum_4bit_dist_table_scalar(code_len, &codes, &dist_table, &mut expected);

        let mut actual = vec![u16::MAX; n];
        sum_4bit_dist_table(n, code_len, &codes, &dist_table, &mut actual);

        assert_eq!(actual, expected);
        assert!(actual.iter().all(|dist| *dist != u16::MAX));
    }

    #[test]
    fn test_sum_4bit_dist_table_u16_basic() {
        let n = BATCH_SIZE;
        let code_len = 2;
        let codes = [
            0x12, 0x34, 0x56, 0x78, 0x9a, 0xbc, 0xde, 0xf0, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66,
            0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x00, 0x12, 0x34, 0x56, 0x78,
            0x9a, 0xbc, 0xde, 0xf0,
        ];
        let codes = codes.repeat(n * code_len / codes.len());
        let dist_table: Vec<u16> = (0..16 * 4).map(|idx| (idx % 16 + 1) as u16).collect();

        let mut dists = vec![0u32; n];
        sum_4bit_dist_table_u16(n, code_len, &codes, &dist_table, &mut dists);

        assert_eq!(dists[1], 38);
    }

    #[test]
    fn test_transfer_4bit_dist_table_u16_layout() {
        let dist_table: Vec<u16> = (0..32).map(|idx| 0x1200 + idx as u16).collect();
        let mut hacc_dist_table = Vec::new();
        transfer_4bit_dist_table_u16(&dist_table, &mut hacc_dist_table);

        assert_eq!(hacc_dist_table.len(), 64);
        for code in 0..16 {
            assert_eq!(hacc_dist_table[code], dist_table[code] as u8);
            assert_eq!(hacc_dist_table[16 + code], dist_table[16 + code] as u8);
            assert_eq!(hacc_dist_table[32 + code], (dist_table[code] >> 8) as u8);
            assert_eq!(
                hacc_dist_table[48 + code],
                (dist_table[16 + code] >> 8) as u8
            );
        }
    }

    #[test]
    fn test_sum_4bit_dist_table_u16_matches_reference_multi_batch() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(99);

        for code_len in [0, 1, 3, 16, 191, 192, 1024] {
            let n = BATCH_SIZE * 4;
            let codes: Vec<u8> = (0..n * code_len).map(|_| rng.random::<u8>()).collect();
            let dist_table: Vec<u16> = (0..BATCH_SIZE * code_len)
                .map(|_| rng.random::<u16>())
                .collect();

            let mut expected = vec![0u32; n];
            sum_4bit_dist_table_u16_scalar(code_len, &codes, &dist_table, &mut expected);

            let mut actual = vec![u32::MAX; n];
            sum_4bit_dist_table_u16(n, code_len, &codes, &dist_table, &mut actual);

            assert_eq!(
                actual,
                expected,
                "u16 dist-table mismatch for code_len={} (DIM={})",
                code_len,
                code_len * 8,
            );
        }
    }

    /// Every hacc candidate, and the dispatched entry point, sums a full-range
    /// `u16` table exactly across [`SAFE_U16_CODE_LEN`] chunk boundaries,
    /// paired/odd batch counts, real `MaybeUninit::uninit()` output, and
    /// leaves trailing canary slots untouched.
    #[rstest::rstest]
    fn test_sum_4bit_hacc_dist_table_candidates_match_u16_reference(
        #[values(0, 1, 2, 3, 13, 16, 127, 128, 129, 191, 192, 256, 512, 1024)] code_len: usize,
        #[values(0, 1, 2, 3, 5)] num_batches: usize,
    ) {
        use rand::{Rng, SeedableRng};
        const CANARY: u32 = 0xDEAD_BEEF;
        let mut rng =
            rand::rngs::StdRng::seed_from_u64(101 + (code_len as u64) * 31 + num_batches as u64);
        let n = BATCH_SIZE * num_batches;
        let codes: Vec<u8> = (0..n * code_len).map(|_| rng.random::<u8>()).collect();
        let dist_table: Vec<u16> = (0..BATCH_SIZE * code_len)
            .map(|_| rng.random::<u16>())
            .collect();
        let mut hacc_dist_table = Vec::new();
        transfer_4bit_dist_table_u16(&dist_table, &mut hacc_dist_table);

        let mut expected = vec![u32::MAX; n];
        sum_4bit_dist_table_u16_scalar(code_len, &codes, &dist_table, &mut expected);

        for candidate in SUM_HACC.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut buf = Vec::<MaybeUninit<u32>>::with_capacity(n + BATCH_SIZE);
            buf.resize_with(n, MaybeUninit::uninit);
            buf.resize(n + BATCH_SIZE, MaybeUninit::new(CANARY));
            kernel.call(&codes, &hacc_dist_table, code_len, &mut buf[..n]);
            let actual = buf[..n]
                .iter()
                .map(|dist| {
                    // SAFETY: the kernel initializes every output slot in `buf[..n]`.
                    unsafe { dist.assume_init() }
                })
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                expected,
                "{} at code_len {code_len}, num_batches {num_batches}",
                candidate.name()
            );
            assert!(
                buf[n..].iter().all(|slot| {
                    // SAFETY: every trailing canary slot was initialized with `CANARY`.
                    (unsafe { slot.assume_init() }) == CANARY
                }),
                "{} clobbered trailing canary at code_len {code_len}, num_batches {num_batches}",
                candidate.name()
            );
        }
        let mut actual = vec![CANARY; n + BATCH_SIZE];
        sum_4bit_hacc_dist_table(n, code_len, &codes, &hacc_dist_table, &mut actual[..n]);
        assert_eq!(
            actual[..n],
            expected,
            "entry point at code_len {code_len}, num_batches {num_batches}"
        );
        assert!(actual[n..].iter().all(|&slot| slot == CANARY));
    }

    /// Every hacc candidate stays exact under full `u16::MAX` LUT saturation
    /// across `SAFE_U16_CODE_LEN` chunk boundaries and overwrites poisoned output.
    #[rstest::rstest]
    fn test_sum_4bit_hacc_dist_table_saturation(
        #[values(0, 1, 128, 129, 192, 512)] code_len: usize,
        #[values(1, 2, 3)] num_batches: usize,
    ) {
        const CANARY: u32 = 0xDEAD_BEEF;
        let n = BATCH_SIZE * num_batches;
        let codes = vec![0xA5u8; n * code_len];
        let dist_table = vec![u16::MAX; BATCH_SIZE * code_len];
        let mut hacc_dist_table = Vec::new();
        transfer_4bit_dist_table_u16(&dist_table, &mut hacc_dist_table);
        let expected = 2u32 * (code_len as u32) * (u16::MAX as u32);

        for candidate in SUM_HACC.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut buf = vec![MaybeUninit::new(CANARY); n + BATCH_SIZE];
            kernel.call(&codes, &hacc_dist_table, code_len, &mut buf[..n]);
            for (idx, slot) in buf[..n].iter().enumerate() {
                assert_eq!(
                    // SAFETY: the kernel initializes every output slot in `buf[..n]`.
                    unsafe { slot.assume_init() },
                    expected,
                    "{} saturation mismatch at row {idx}, code_len {code_len}",
                    candidate.name()
                );
            }
            assert!(
                buf[n..].iter().all(|slot| {
                    // SAFETY: every trailing canary slot was initialized with `CANARY`.
                    (unsafe { slot.assume_init() }) == CANARY
                }),
                "{} clobbered trailing canary",
                candidate.name()
            );
        }
    }

    /// Every candidate, and the dispatched entry point, matches scalar within
    /// the `u16` contract: a full-range table up to [`SAFE_U16_CODE_LEN`], and
    /// past it a table capped so no sum overflows, as the ex-code FastScan LUT
    /// does. Multiple batch counts check paired and odd batches plus canary safety.
    #[rstest::rstest]
    fn test_sum_4bit_dist_table_candidates_match_scalar(
        #[values(0, 1, 2, 3, 16, 95, 96, 128, 191, 192, 1024, 8192)] code_len: usize,
        #[values(0, 1, 2, 3)] num_batches: usize,
    ) {
        use rand::{Rng, SeedableRng};
        const CANARY: u16 = 0xBEEF;
        let mut rng = rand::rngs::StdRng::seed_from_u64((code_len * 100 + num_batches) as u64);
        let n = BATCH_SIZE * num_batches;
        let max_entry = (u16::MAX as usize / (2 * code_len).max(1)).min(u8::MAX as usize) as u8;
        let codes: Vec<u8> = (0..n * code_len).map(|_| rng.random::<u8>()).collect();
        let dist_table: Vec<u8> = (0..BATCH_SIZE * code_len)
            .map(|_| rng.random_range(0..=max_entry))
            .collect();

        let mut expected = vec![u16::MAX; n];
        sum_4bit_dist_table_scalar(code_len, &codes, &dist_table, &mut expected);

        for candidate in SUM_U16.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut buf = Vec::<MaybeUninit<u16>>::with_capacity(n + BATCH_SIZE);
            buf.resize_with(n, MaybeUninit::uninit);
            buf.resize(n + BATCH_SIZE, MaybeUninit::new(CANARY));
            kernel.call(&codes, &dist_table, code_len, &mut buf[..n]);
            let actual = buf[..n]
                .iter()
                .map(|dist| {
                    // SAFETY: the kernel initializes every output slot in `buf[..n]`.
                    unsafe { dist.assume_init() }
                })
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                expected,
                "{} at code_len {code_len}, num_batches {num_batches}",
                candidate.name()
            );
            assert!(
                buf[n..].iter().all(|slot| {
                    // SAFETY: every trailing canary slot was initialized with `CANARY`.
                    (unsafe { slot.assume_init() }) == CANARY
                }),
                "{} clobbered trailing canary at code_len {code_len}",
                candidate.name()
            );
        }
        let mut actual = vec![CANARY; n + BATCH_SIZE];
        sum_4bit_dist_table(n, code_len, &codes, &dist_table, &mut actual[..n]);
        assert_eq!(actual[..n], expected, "entry point at code_len {code_len}");
        assert!(actual[n..].iter().all(|&slot| slot == CANARY));
    }

    /// Exact reference: the `u16`-table scalar kernel already sums into `u32`.
    fn reference_u32_sums(n: usize, code_len: usize, codes: &[u8], dist_table: &[u8]) -> Vec<u32> {
        let dist_table: Vec<u16> = dist_table.iter().map(|value| *value as u16).collect();
        let mut expected = vec![0u32; n];
        sum_4bit_dist_table_u16_scalar(
            code_len,
            &codes[..n * code_len],
            &dist_table,
            &mut expected,
        );
        expected
    }

    #[test]
    fn test_safe_u16_code_len_is_the_overflow_bound() {
        assert!(2 * SAFE_U16_CODE_LEN * u8::MAX as usize <= u16::MAX as usize);
        assert!(2 * (SAFE_U16_CODE_LEN + 1) * u8::MAX as usize > u16::MAX as usize);
    }

    /// Every `SUM_U32` candidate matches the exact reference across chunk
    /// boundaries, paired/odd batch counts, real `MaybeUninit::uninit()`, and
    /// preserves trailing canary slots.
    #[rstest::rstest]
    fn test_sum_4bit_dist_table_u32_candidates_match_reference(
        #[values(0, 1, 2, 3, 16, 127, 128, 129, 191, 192, 300, 384, 512, 1024)] code_len: usize,
        #[values(0, 1, 2, 3, 5)] num_batches: usize,
    ) {
        use rand::{Rng, SeedableRng};
        const CANARY: u32 = 0xDEAD_BEEF;
        let mut rng =
            rand::rngs::StdRng::seed_from_u64(7157 + (code_len as u64) * 17 + num_batches as u64);
        let n = BATCH_SIZE * num_batches;
        let codes: Vec<u8> = (0..n * code_len).map(|_| rng.random::<u8>()).collect();
        let dist_table: Vec<u8> = (0..BATCH_SIZE * code_len)
            .map(|_| rng.random::<u8>())
            .collect();

        let expected = reference_u32_sums(n, code_len, &codes, &dist_table);

        for candidate in SUM_U32.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut buf = Vec::<MaybeUninit<u32>>::with_capacity(n + BATCH_SIZE);
            buf.resize_with(n, MaybeUninit::uninit);
            buf.resize(n + BATCH_SIZE, MaybeUninit::new(CANARY));
            kernel.call(&codes, &dist_table, code_len, &mut buf[..n]);
            let actual = buf[..n]
                .iter()
                .map(|dist| {
                    // SAFETY: the kernel initializes every output slot in `buf[..n]`.
                    unsafe { dist.assume_init() }
                })
                .collect::<Vec<_>>();
            assert_eq!(
                actual,
                expected,
                "{} at code_len {code_len}, num_batches {num_batches}",
                candidate.name()
            );
            assert!(
                buf[n..].iter().all(|slot| {
                    // SAFETY: every trailing canary slot was initialized with `CANARY`.
                    (unsafe { slot.assume_init() }) == CANARY
                }),
                "{} clobbered trailing canary at code_len {code_len}",
                candidate.name()
            );
        }
        let mut actual = vec![CANARY; n + BATCH_SIZE];
        sum_4bit_dist_table_u32(n, code_len, &codes, &dist_table, &mut actual[..n]);
        assert_eq!(
            actual[..n],
            expected,
            "u32 entry point mismatch at code_len {code_len}, num_batches {num_batches}"
        );
        assert!(actual[n..].iter().all(|&slot| slot == CANARY));
    }

    #[test]
    fn test_sum_4bit_dist_table_u32_matches_reference_full_range() {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(7157);

        for code_len in [1, 3, 16, 128, 129, 191, 192, 300, 384, 512, 1024] {
            let n = BATCH_SIZE * 4;
            let codes: Vec<u8> = (0..n * code_len).map(|_| rng.random::<u8>()).collect();
            let dist_table: Vec<u8> = (0..BATCH_SIZE * code_len)
                .map(|_| rng.random::<u8>())
                .collect();

            let expected = reference_u32_sums(n, code_len, &codes, &dist_table);

            let mut actual = vec![u32::MAX; n];
            sum_4bit_dist_table_u32(n, code_len, &codes, &dist_table, &mut actual);

            assert_eq!(
                actual,
                expected,
                "u32 dist-table mismatch for code_len={} (DIM={})",
                code_len,
                code_len * 8,
            );
        }
    }

    /// https://github.com/lance-format/lance/issues/7157: at DIM=4096 a
    /// full-range table sums to four times what a `u16` holds.
    #[test]
    fn test_sum_4bit_dist_table_u32_stays_exact_past_u16_range() {
        let code_len = 512;
        let n = BATCH_SIZE;
        let codes = vec![0u8; n * code_len];
        let dist_table = vec![u8::MAX; BATCH_SIZE * code_len];
        let expected = 2 * code_len as u32 * u8::MAX as u32;
        assert!(expected > u16::MAX as u32);

        let mut wide = vec![0u32; n];
        sum_4bit_dist_table_u32(n, code_len, &codes, &dist_table, &mut wide);
        assert!(wide.iter().all(|dist| *dist == expected));
    }

    #[test]
    fn test_sum_4bit_dist_table_u32_zero_code_len() {
        let n = BATCH_SIZE;
        let mut dists = vec![u32::MAX; n];
        sum_4bit_dist_table_u32(n, 0, &[], &[], &mut dists);
        assert!(dists.iter().all(|dist| *dist == 0));
    }
    /// Random column-major codes, a full-range `u8` table and an `f32` table.
    fn transposed_case(n: usize, code_len: usize) -> (Vec<u8>, Vec<u8>, Vec<f32>) {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64((n * 1000 + code_len) as u64);
        let codes = (0..n * code_len).map(|_| rng.random::<u8>()).collect();
        let u8_table = (0..code_len * 32).map(|_| rng.random::<u8>()).collect();
        let f32_table = (0..code_len * 32)
            .map(|_| rng.random_range(-3.0f32..5.0))
            .collect();
        (codes, u8_table, f32_table)
    }

    /// Every candidate of the `u16` store and filter kernels sums like the
    /// reference, and the filter reports exactly the rows at most its threshold.
    #[rstest::rstest]
    fn test_sum_4bit_dist_table_transposed_matches_reference(
        #[values(0, 17, 65, 128, 1000)] n: usize,
        #[values(0, 3, 48)] code_len: usize,
    ) {
        let (codes, table, _) = transposed_case(n, code_len);
        let expected = (0..n)
            .map(|row| {
                (0..code_len)
                    .map(|column| {
                        let code = codes[column * n + row];
                        table[column * 32 + (code & 0x0f) as usize] as u16
                            + table[column * 32 + 16 + (code >> 4) as usize] as u16
                    })
                    .sum::<u16>()
            })
            .collect::<Vec<_>>();
        for candidate in SUM_TRANSPOSED.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut actual = vec![u16::MAX; n];
            kernel.call(&codes, &table, n, &mut actual);
            assert_eq!(actual, expected, "{}", candidate.name());
        }
        let mut actual = vec![u16::MAX; n];
        sum_4bit_dist_table_transposed(n, code_len, &codes, &table, &mut actual);
        assert_eq!(actual, expected, "entry point");

        let mut sorted = expected.clone();
        sorted.sort_unstable();
        let threshold = sorted.get(n / 2).copied().unwrap_or(0);
        let wanted = expected
            .iter()
            .enumerate()
            .filter(|(_, sum)| **sum <= threshold)
            .map(|(row, sum)| (row, *sum))
            .collect::<Vec<_>>();
        for candidate in FILTER_TRANSPOSED.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut found = Vec::new();
            let mut on_batch = |start, mut mask: u64, sums: &[u16; TRANSPOSED_BATCH_SIZE]| {
                while mask != 0 {
                    let i = mask.trailing_zeros() as usize;
                    found.push((start + i, sums[i]));
                    mask &= mask - 1;
                }
                threshold
            };
            // `as_fn` because no `call` signature takes `&mut OnBatch<'_>`.
            // SAFETY: `kernel` exists only because the host supports it, and
            // the candidate checks its own bounds.
            unsafe { kernel.as_fn()(&codes, &table, n, threshold, &mut on_batch) };
            assert_eq!(found, wanted, "{}", candidate.name());
        }
    }

    /// Every candidate of the exact `f32` kernels matches the per-row fold bit
    /// for bit, over all rows and over selected rows.
    #[rstest::rstest]
    fn test_sum_4bit_dist_table_f32_matches_fold(
        #[values(0, 7, 17, 1000)] n: usize,
        #[values(0, 3, 48)] code_len: usize,
    ) {
        let (codes, _, table) = transposed_case(n, code_len);
        let fold = |row: usize| {
            (0..code_len)
                .map(|column| {
                    let code = codes[column * n + row];
                    table[column * 32 + (code & 0x0f) as usize]
                        + table[column * 32 + 16 + (code >> 4) as usize]
                })
                .fold(-0.0f32, |acc, pair| acc + pair)
                .to_bits()
        };
        let expected = (0..n).map(fold).collect::<Vec<_>>();
        let rows = (0..n as u32).rev().step_by(3).collect::<Vec<_>>();
        let expected_rows = rows
            .iter()
            .map(|&row| fold(row as usize))
            .collect::<Vec<_>>();
        let bits = |dists: &[f32]| dists.iter().map(|d| d.to_bits()).collect::<Vec<_>>();
        for candidate in SUM_F32_TRANSPOSED.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut dists = vec![f32::NAN; n];
            kernel.call(&codes, &table, n, &mut dists);
            assert_eq!(bits(&dists), expected, "{}", candidate.name());
        }
        for candidate in SUM_F32_ROWS.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut row_dists = vec![f32::NAN; rows.len()];
            kernel.call(&codes, &table, n, &rows, &mut row_dists);
            assert_eq!(bits(&row_dists), expected_rows, "{}", candidate.name());
        }
    }

    /// Runs `f`, which must panic, and returns its panic message.
    fn panic_message(f: impl FnOnce()) -> String {
        let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f))
            .expect_err("expected a panic");
        payload
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| {
                payload
                    .downcast_ref::<&str>()
                    .map(|message| message.to_string())
            })
            .unwrap_or_default()
    }

    /// Every row-major candidate rejects inputs its SIMD loads would overrun,
    /// including an `n * code_len` that wraps to zero and `n == 0` with a short table.
    #[rstest::rstest]
    #[case::n_not_a_batch_multiple(33, 1, 33, 1, "is not a multiple of")]
    #[case::short_codes(32, 2, 63, 2, "codes has")]
    #[case::short_dist_table(32, 2, 64, 1, "dist_table has")]
    #[case::zero_n_short_dist_table(0, 2, 0, 1, "dist_table has")]
    #[case::wrapping_codes_product(32, usize::MAX / 32 + 1, 0, 0, "codes has")]
    fn test_row_major_candidates_check_bounds(
        #[case] n: usize,
        #[case] code_len: usize,
        #[case] codes_len: usize,
        #[case] table_codes: usize,
        #[case] expected: &str,
    ) {
        let codes = vec![0u8; codes_len];
        let table = vec![0u8; table_codes * BATCH_SIZE];
        for candidate in SUM_U16.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut dists = vec![MaybeUninit::<u16>::uninit(); n];
            let message = panic_message(|| kernel.call(&codes, &table, code_len, &mut dists));
            assert!(
                message.contains(expected),
                "{}: {message}",
                candidate.name()
            );
        }
        for candidate in SUM_U32.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut dists = vec![MaybeUninit::<u32>::uninit(); n];
            let message = panic_message(|| kernel.call(&codes, &table, code_len, &mut dists));
            assert!(
                message.contains(expected),
                "{}: {message}",
                candidate.name()
            );
        }
        let hacc_table = vec![0u8; table_codes * 64];
        for candidate in SUM_HACC.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut dists = vec![MaybeUninit::<u32>::uninit(); n];
            let message = panic_message(|| kernel.call(&codes, &hacc_table, code_len, &mut dists));
            assert!(
                message.contains(expected),
                "{}: {message}",
                candidate.name()
            );
        }
    }

    /// The `u32` entry point checks the whole input, not just each chunk.
    #[rstest::rstest]
    #[case::n_not_a_batch_multiple(33, 1, 64, 1, "is not a multiple of")]
    #[case::short_codes(32, 2, 63, 2, "codes has")]
    #[case::short_dist_table(32, 2, 64, 1, "dist_table has")]
    fn test_sum_4bit_dist_table_u32_checks_bounds(
        #[case] n: usize,
        #[case] code_len: usize,
        #[case] codes_len: usize,
        #[case] table_codes: usize,
        #[case] expected: &str,
    ) {
        let codes = vec![0u8; codes_len];
        let table = vec![0u8; table_codes * BATCH_SIZE];
        let mut dists = vec![0u32; 64];
        let message =
            panic_message(|| sum_4bit_dist_table_u32(n, code_len, &codes, &table, &mut dists));
        assert!(message.contains(expected), "{message}");
    }

    /// Every transposed candidate rejects inputs its SIMD loads or stores would
    /// overrun, including an `n * code_len` that wraps to zero.
    #[rstest::rstest]
    #[case::short_codes(65, 2, 129, 65, "codes has")]
    #[case::wrapping_codes_product(usize::MAX / 2 + 1, 2, 0, 0, "codes has")]
    #[case::short_dists(65, 2, 130, 64, "dists has")]
    fn test_transposed_candidates_check_bounds(
        #[case] n: usize,
        #[case] code_len: usize,
        #[case] codes_len: usize,
        #[case] dists_len: usize,
        #[case] expected: &str,
    ) {
        let codes = vec![0u8; codes_len];
        let u8_table = vec![0u8; 32 * code_len];
        let f32_table = vec![0.0f32; 32 * code_len];
        for candidate in SUM_TRANSPOSED.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut dists = vec![0u16; dists_len];
            let message = panic_message(|| kernel.call(&codes, &u8_table, n, &mut dists));
            assert!(
                message.contains(expected),
                "{}: {message}",
                candidate.name()
            );
        }
        for candidate in SUM_F32_TRANSPOSED.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut dists = vec![0.0f32; dists_len];
            let message = panic_message(|| kernel.call(&codes, &f32_table, n, &mut dists));
            assert!(
                message.contains(expected),
                "{}: {message}",
                candidate.name()
            );
        }
        // The filter stores no sums, so only the `codes` bound applies to it.
        if expected != "codes has" {
            return;
        }
        for candidate in FILTER_TRANSPOSED.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut on_batch = |_, _, _: &[u16; TRANSPOSED_BATCH_SIZE]| u16::MAX;
            let message = panic_message(|| {
                // SAFETY: `kernel` exists only because the host supports it,
                // and the candidate checks its own bounds.
                unsafe { kernel.as_fn()(&codes, &u8_table, n, u16::MAX, &mut on_batch) }
            });
            assert!(
                message.contains(expected),
                "{}: {message}",
                candidate.name()
            );
        }
    }

    /// Every selected-rows candidate rejects a row past `n` and short slices.
    #[rstest::rstest]
    #[case::row_out_of_range(&[0, 4], 2, 4, "out of range")]
    #[case::short_dists(&[0, 1], 1, 4, "dists has")]
    #[case::short_codes(&[0], 1, 3, "codes has")]
    fn test_f32_rows_candidates_check_bounds(
        #[case] rows: &[u32],
        #[case] dists_len: usize,
        #[case] codes_len: usize,
        #[case] expected: &str,
    ) {
        let n = 4;
        let codes = vec![0u8; codes_len];
        let table = vec![0.0f32; 32];
        for candidate in SUM_F32_ROWS.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut dists = vec![0.0f32; dists_len];
            let message = panic_message(|| kernel.call(&codes, &table, n, rows, &mut dists));
            assert!(
                message.contains(expected),
                "{}: {message}",
                candidate.name()
            );
        }
    }

    /// The transposed entry points reject a short table before dispatching,
    /// including a `32 * code_len` that wraps to zero.
    #[rstest::rstest]
    #[case::short_dist_table(1, 2, 63)]
    #[case::wrapping_table_product(0, usize::MAX / 32 + 1, 0)]
    fn test_transposed_entry_points_check_dist_table(
        #[case] n: usize,
        #[case] code_len: usize,
        #[case] table_len: usize,
    ) {
        let codes = [0u8; 2];
        let message = panic_message(|| {
            sum_4bit_dist_table_transposed(n, code_len, &codes, &vec![0; table_len], &mut [0; 1])
        });
        assert!(message.contains("dist_table has"), "{message}");
        let message = panic_message(|| {
            sum_4bit_dist_table_f32_transposed(
                n,
                code_len,
                &codes,
                &vec![0.0; table_len],
                &mut [0.0; 1],
            )
        });
        assert!(message.contains("dist_table has"), "{message}");
    }

    /// Each entry point's best candidate on x86_64 and little-endian aarch64 is a SIMD one,
    /// so a host with the features never falls through to scalar.
    #[cfg(any(
        target_arch = "x86_64",
        all(target_arch = "aarch64", target_endian = "little")
    ))]
    #[test]
    fn test_every_entry_point_has_a_simd_candidate() {
        let firsts = [
            SUM_U16.candidates()[0].features(),
            SUM_U32.candidates()[0].features(),
            SUM_HACC.candidates()[0].features(),
            SUM_TRANSPOSED.candidates()[0].features(),
            FILTER_TRANSPOSED.candidates()[0].features(),
            SUM_F32_TRANSPOSED.candidates()[0].features(),
        ];
        for features in firsts {
            assert!(!features.is_empty());
        }
        #[cfg(target_arch = "x86_64")]
        {
            assert!(!SUM_F32_ROWS.candidates()[0].features().is_empty());
        }
    }

    #[test]
    fn test_sum_4bit_dist_table_candidates_wrap_u16_consistently() {
        use rand::{Rng, SeedableRng};

        // 1. Exact boundary counterexample: code_len = SAFE_U16_CODE_LEN + 1 (129)
        // with all-255 table sums to 2 * 129 * 255 = 65_790, which wraps mod 65536
        // to 254 across all SUM_U16 kernels (previously scalar saturated to 65_535)
        // while SUM_U32 returns the exact 65_790.
        {
            let code_len = SAFE_U16_CODE_LEN + 1;
            let n = BATCH_SIZE;
            let codes = vec![0u8; n * code_len];
            let dist_table = vec![u8::MAX; BATCH_SIZE * code_len];
            let expected_u32 = vec![65_790u32; n];
            let expected_u16 = vec![65_790u32 as u16; n];
            assert_eq!(expected_u16[0], 254);

            let mut scalar_u16 = vec![u16::MAX; n];
            sum_4bit_dist_table_scalar(code_len, &codes, &dist_table, &mut scalar_u16);
            assert_eq!(scalar_u16, expected_u16, "scalar boundary wrap");

            for candidate in SUM_U16.candidates() {
                let Some(kernel) = candidate.kernel() else {
                    continue;
                };
                let mut buf = vec![MaybeUninit::<u16>::uninit(); n];
                kernel.call(&codes, &dist_table, code_len, &mut buf);
                let actual: Vec<u16> = buf
                    .iter()
                    .map(|slot| {
                        // SAFETY: kernel initializes every output slot in `buf`.
                        unsafe { slot.assume_init() }
                    })
                    .collect();
                assert_eq!(actual, expected_u16, "{} boundary wrap", candidate.name());
            }

            let mut dispatched_u16 = vec![u16::MAX; n];
            sum_4bit_dist_table(n, code_len, &codes, &dist_table, &mut dispatched_u16);
            assert_eq!(dispatched_u16, expected_u16, "dispatched u16 boundary wrap");

            for candidate in SUM_U32.candidates() {
                let Some(kernel) = candidate.kernel() else {
                    continue;
                };
                let mut buf = vec![MaybeUninit::<u32>::uninit(); n];
                kernel.call(&codes, &dist_table, code_len, &mut buf);
                let actual: Vec<u32> = buf
                    .iter()
                    .map(|slot| {
                        // SAFETY: kernel initializes every output slot in `buf`.
                        unsafe { slot.assume_init() }
                    })
                    .collect();
                assert_eq!(actual, expected_u32, "{} boundary exact", candidate.name());
            }
        }

        // 2. Distinct rows straddling u16::MAX at code_len = 192 (dim = 1536):
        // rows 0..16 sum to 61_440 (<= 65_535), rows 16..32 sum to 69_120 (> 65_535,
        // wrapping to 3_584 in u16). Every SUM_U16 candidate must agree on wrapped u16,
        // while every SUM_U32 candidate preserves the monotone exact ordering.
        {
            let code_len = 192;
            let n = BATCH_SIZE;
            // Low nibble 0 -> rows 0..16, high nibble 1 -> rows 16..32.
            let codes = vec![0x10u8; n * code_len];
            let mut dist_table = vec![0u8; BATCH_SIZE * code_len];
            for table in dist_table.as_chunks_mut::<16>().0 {
                table[0] = 160;
                table[1] = 180;
            }
            let expected_u32: Vec<u32> = (0..n)
                .map(|id| if id < 16 { 61_440 } else { 69_120 })
                .collect();
            let expected_u16: Vec<u16> = expected_u32.iter().map(|&v| v as u16).collect();
            assert!(expected_u16[16] < expected_u16[0]);
            assert!(expected_u32[16] > expected_u32[0]);

            for candidate in SUM_U16.candidates() {
                let Some(kernel) = candidate.kernel() else {
                    continue;
                };
                let mut buf = vec![MaybeUninit::<u16>::uninit(); n];
                kernel.call(&codes, &dist_table, code_len, &mut buf);
                let actual: Vec<u16> = buf
                    .iter()
                    .map(|slot| {
                        // SAFETY: kernel initializes every output slot in `buf`.
                        unsafe { slot.assume_init() }
                    })
                    .collect();
                assert_eq!(actual, expected_u16, "{} straddling wrap", candidate.name());
            }

            for candidate in SUM_U32.candidates() {
                let Some(kernel) = candidate.kernel() else {
                    continue;
                };
                let mut buf = vec![MaybeUninit::<u32>::uninit(); n];
                kernel.call(&codes, &dist_table, code_len, &mut buf);
                let actual: Vec<u32> = buf
                    .iter()
                    .map(|slot| {
                        // SAFETY: kernel initializes every output slot in `buf`.
                        unsafe { slot.assume_init() }
                    })
                    .collect();
                assert_eq!(
                    actual,
                    expected_u32,
                    "{} straddling exact",
                    candidate.name()
                );
            }
        }

        // 3. Random overflowing tables across wide code_len and odd/even batch counts.
        let mut rng = rand::rngs::StdRng::seed_from_u64(8908);
        for code_len in [129, 192, 384, 512] {
            let min_entry = match code_len {
                129 => 254u8,
                192 => 160u8,
                _ => 0u8,
            };
            for num_batches in [1, 2, 3] {
                let n = BATCH_SIZE * num_batches;
                let codes: Vec<u8> = (0..n * code_len).map(|_| rng.random::<u8>()).collect();
                let dist_table: Vec<u8> = (0..BATCH_SIZE * code_len)
                    .map(|_| rng.random_range(min_entry..=u8::MAX))
                    .collect();
                let expected_u32 = reference_u32_sums(n, code_len, &codes, &dist_table);
                assert!(
                    expected_u32.iter().any(|&v| v > u16::MAX as u32),
                    "code_len={code_len} num_batches={num_batches} must exercise u16 overflow"
                );
                let expected_u16: Vec<u16> = expected_u32.iter().map(|&v| v as u16).collect();

                let mut scalar_u16 = vec![u16::MAX; n];
                sum_4bit_dist_table_scalar(code_len, &codes, &dist_table, &mut scalar_u16);
                assert_eq!(
                    scalar_u16, expected_u16,
                    "scalar mismatch at code_len={code_len}, num_batches={num_batches}"
                );

                for candidate in SUM_U16.candidates() {
                    let Some(kernel) = candidate.kernel() else {
                        continue;
                    };
                    let mut buf = vec![MaybeUninit::<u16>::uninit(); n];
                    kernel.call(&codes, &dist_table, code_len, &mut buf);
                    let actual: Vec<u16> = buf
                        .iter()
                        .map(|slot| {
                            // SAFETY: kernel initializes every output slot in `buf`.
                            unsafe { slot.assume_init() }
                        })
                        .collect();
                    assert_eq!(
                        actual,
                        expected_u16,
                        "{} mismatch at code_len={code_len}, num_batches={num_batches}",
                        candidate.name()
                    );
                }

                let mut dispatched_u16 = vec![u16::MAX; n];
                sum_4bit_dist_table(n, code_len, &codes, &dist_table, &mut dispatched_u16);
                assert_eq!(
                    dispatched_u16, expected_u16,
                    "entry point mismatch at code_len={code_len}, num_batches={num_batches}"
                );
            }
        }
    }

    #[rstest::rstest]
    fn test_sum_4bit_dist_table_transposed_wraps_u16_consistently(
        #[values(17, 65, 128)] n: usize,
        #[values(129, 192)] code_len: usize,
    ) {
        use rand::{Rng, SeedableRng};
        let mut rng = rand::rngs::StdRng::seed_from_u64(8908 + (n * 1000 + code_len) as u64);
        let min_entry = if code_len == 129 { 254u8 } else { 160u8 };
        let codes: Vec<u8> = (0..n * code_len).map(|_| rng.random::<u8>()).collect();
        let table: Vec<u8> = (0..code_len * 32)
            .map(|_| rng.random_range(min_entry..=u8::MAX))
            .collect();

        let exact_u32: Vec<u32> = (0..n)
            .map(|row| {
                (0..code_len)
                    .map(|column| {
                        let code = codes[column * n + row];
                        table[column * 32 + (code & 0x0f) as usize] as u32
                            + table[column * 32 + 16 + (code >> 4) as usize] as u32
                    })
                    .sum::<u32>()
            })
            .collect();
        assert!(
            exact_u32.iter().any(|&v| v > u16::MAX as u32),
            "transposed test must exercise u16 overflow at n={n}, code_len={code_len}"
        );
        let expected: Vec<u16> = exact_u32.iter().map(|&v| v as u16).collect();

        for candidate in SUM_TRANSPOSED.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut actual = vec![u16::MAX; n];
            kernel.call(&codes, &table, n, &mut actual);
            assert_eq!(actual, expected, "{}", candidate.name());
        }
        let mut actual = vec![u16::MAX; n];
        sum_4bit_dist_table_transposed(n, code_len, &codes, &table, &mut actual);
        assert_eq!(actual, expected, "transposed entry point");

        let mut sorted = expected.clone();
        sorted.sort_unstable();
        let threshold = sorted[n / 2];
        let wanted: Vec<(usize, u16)> = expected
            .iter()
            .enumerate()
            .filter(|(_, sum)| **sum <= threshold)
            .map(|(row, sum)| (row, *sum))
            .collect();
        for candidate in FILTER_TRANSPOSED.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut found = Vec::new();
            let mut on_batch = |start, mut mask: u64, sums: &[u16; TRANSPOSED_BATCH_SIZE]| {
                while mask != 0 {
                    let i = mask.trailing_zeros() as usize;
                    found.push((start + i, sums[i]));
                    mask &= mask - 1;
                }
                threshold
            };
            // SAFETY: `kernel` exists only because the host supports it, and
            // the candidate checks its own bounds.
            unsafe { kernel.as_fn()(&codes, &table, n, threshold, &mut on_batch) };
            assert_eq!(found, wanted, "{}", candidate.name());
        }
    }

    #[test]
    fn test_sum_hacc_scalar_wraps_u32_like_simd() {
        let code_len = 32_769;
        let codes = vec![0u8; BATCH_SIZE * code_len];
        let table = vec![0xffu8; 64 * code_len];
        let u16_table = vec![u16::MAX; BATCH_SIZE * code_len];
        let expected = vec![65_534u32; BATCH_SIZE];

        let mut dists = vec![0u32; BATCH_SIZE];
        sum_4bit_hacc_dist_table_scalar(code_len, &codes, &table, &mut dists);
        assert_eq!(dists, expected, "hacc scalar");

        let mut u16_scalar_dists = vec![0u32; BATCH_SIZE];
        sum_4bit_dist_table_u16_scalar(code_len, &codes, &u16_table, &mut u16_scalar_dists);
        assert_eq!(u16_scalar_dists, expected, "u16 scalar");

        for candidate in SUM_HACC.candidates() {
            let Some(kernel) = candidate.kernel() else {
                continue;
            };
            let mut buf = vec![MaybeUninit::<u32>::uninit(); BATCH_SIZE];
            kernel.call(&codes, &table, code_len, &mut buf);
            let actual: Vec<u32> = buf
                .iter()
                .map(|slot| {
                    // SAFETY: kernel initializes every output slot in `buf`.
                    unsafe { slot.assume_init() }
                })
                .collect();
            assert_eq!(actual, expected, "{}", candidate.name());
        }

        let mut dispatched = vec![0u32; BATCH_SIZE];
        sum_4bit_hacc_dist_table(BATCH_SIZE, code_len, &codes, &table, &mut dispatched);
        assert_eq!(dispatched, expected, "hacc dispatched");
    }
}

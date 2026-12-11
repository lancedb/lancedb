// Copyright 2023 Lance Developers.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <stddef.h>
#include <stdint.h>
#include <math.h>
#if defined(__aarch64__) && defined(__ARM_NEON) && defined(__ARM_FEATURE_FP16_VECTOR_ARITHMETIC)
#include <arm_neon.h>
#endif

// Because we might be compiling this library multiple times, we need to
// add a suffix to each of the function names.
#define FUNC_CAT_INNER(A, B) A##B
#define FUNC_CAT(A, B) FUNC_CAT_INNER(A, B)
#define FUNC(N) FUNC_CAT(N, SUFFIX)

#if defined(__clang__)
// Note: we use __fp16 instead of _Float16 because Clang < 15.0.0 does not
// support it well for most targets. __fp16 works for our purposes here since
// we are always casting it to float anyways. This doesn't make a difference
// in the compiled assembly code for these functions.
#define FP16 __fp16
#elif defined(__GNUC__) || defined(__GNUG__)
#define FP16 _Float16
#endif
// Note: MSVC doesn't support _Float16 yet, so we can't use it here.

// The AVX2 object uses the lane-partitioned reductions below to preserve the
// Rust reference implementation's error bound while still vectorizing each
// 16-element chunk. The AVX-512 object keeps its existing wider reduction.
#define F16_ACCUMULATOR_LANES 16

float FUNC(norm_l2_f16)(const FP16 *data, uint32_t dimension) {
#ifdef PRECISE_F16_REDUCTION
  float sums[F16_ACCUMULATOR_LANES] = {0};
  uint32_t chunked_dimension =
      dimension - dimension % F16_ACCUMULATOR_LANES;

  for (uint32_t i = 0; i < chunked_dimension;
       i += F16_ACCUMULATOR_LANES) {
#pragma clang loop unroll(full)
    for (uint32_t lane = 0; lane < F16_ACCUMULATOR_LANES; lane++) {
      float value = (float)data[i + lane];
      sums[lane] += value * value;
    }
  }

  float remainder_sum = 0;
  for (uint32_t i = chunked_dimension; i < dimension; i++) {
    float value = (float)data[i];
    remainder_sum += value * value;
  }

  float lane_sum = 0;
  for (uint32_t lane = 0; lane < F16_ACCUMULATOR_LANES; lane++) {
    lane_sum += sums[lane];
  }
  return sqrtf(remainder_sum + lane_sum);
#else
  float sum = 0;

#pragma clang loop unroll(enable) vectorize(enable) interleave(enable)
  for (uint32_t i = 0; i < dimension; i++) {
    sum += (float) data[i] * (float) data[i];
  }
  return sqrtf(sum);
#endif
}

/// @brief Dot product of two f16 vectors.
/// @param x A f16 vector
/// @param y A f16 vector
/// @param dimension The dimension of the vectors
/// @return The dot product of the two vectors.
float FUNC(dot_f16)(const FP16 *x, const FP16 *y, uint32_t dimension) {
  float sum = 0;

#pragma clang loop unroll(enable) interleave(enable) vectorize(enable)
  for (uint32_t i = 0; i < dimension; i++) {
    sum += (float) x[i] * (float) y[i];
  }
  return sum;
}

#if defined(__aarch64__) && defined(__ARM_NEON) && defined(__ARM_FEATURE_FP16_VECTOR_ARITHMETIC)
// Pre-change stock scalar/pragma loop kept in the same translation unit so
// tests can validate the explicit NEON kernels against the exact stock oracle
// compiled with the identical compiler, version, and flags.
float FUNC(l2_f16_stock_oracle)(const FP16 *x, const FP16 *y, uint32_t dimension) {
  float sum = 0.0;

#if defined(__clang__)
#pragma clang loop unroll(enable) interleave(enable) vectorize(enable)
#endif
  for (uint32_t i = 0; i < dimension; i++) {
    float s = (float) x[i] - (float) y[i];
    sum += s * s;
  }
  return sum;
}

// Two-level block accumulation: accumulate 64 elements (8 NEON steps of 8
// elements = 8 FMAs per f32 lane) in two f32x4 accumulators, then fold each
// block into an f64 outer accumulator. Keeps relative error well below 1e-6
// across arbitrary dimensions while preserving zero-spill inner NEON loops
// and 100% bit-for-bit parity with `l2_batch4_f16` below.
float FUNC(l2_f16)(const FP16 *x, const FP16 *y, uint32_t dimension) {
  const float16_t *xf = (const float16_t *)x;
  const float16_t *yf = (const float16_t *)y;
  double total = 0.0;

  uint32_t i = 0;
  uint32_t vec_end = dimension & ~7u;
  while (i < vec_end) {
    uint32_t block_end = i + 64u;
    if (block_end > vec_end) {
      block_end = vec_end;
    }
    float32x4_t acc0 = vdupq_n_f32(0.0f);
    float32x4_t acc1 = vdupq_n_f32(0.0f);
    for (; i < block_end; i += 8) {
      float16x8_t qh = vld1q_f16(xf + i);
      float16x8_t rh = vld1q_f16(yf + i);
      float32x4_t d0 = vsubq_f32(vcvt_f32_f16(vget_low_f16(qh)), vcvt_f32_f16(vget_low_f16(rh)));
      float32x4_t d1 = vsubq_f32(vcvt_high_f32_f16(qh), vcvt_high_f32_f16(rh));
      acc0 = vfmaq_f32(acc0, d0, d0);
      acc1 = vfmaq_f32(acc1, d1, d1);
    }
    total += (double) vaddvq_f32(vaddq_f32(acc0, acc1));
  }

  for (; i < dimension; i++) {
    double s = (double) (float) x[i] - (double) (float) y[i];
    total += s * s;
  }
  return (float) total;
}

// 4-row batched NEON f16 L2 kernel: loads and widens each 8-element query
// chunk once and updates 4 target rows with 2 f32x4 accumulators per row
// (8 inner accumulators total, zero inner-loop stack spills) and 64-element
// f64 block reduction in the exact same order as `l2_f16` above (bit-identical
// to 4 pair calls).
void FUNC(l2_batch4_f16)(
    const FP16 *x,
    const FP16 *y0,
    const FP16 *y1,
    const FP16 *y2,
    const FP16 *y3,
    uint32_t dimension,
    float *out) {
  const float16_t *xf = (const float16_t *)x;
  const float16_t *y0f = (const float16_t *)y0;
  const float16_t *y1f = (const float16_t *)y1;
  const float16_t *y2f = (const float16_t *)y2;
  const float16_t *y3f = (const float16_t *)y3;

  double s0 = 0.0, s1 = 0.0, s2 = 0.0, s3 = 0.0;

  uint32_t i = 0;
  uint32_t vec_end = dimension & ~7u;
  while (i < vec_end) {
    uint32_t block_end = i + 64u;
    if (block_end > vec_end) {
      block_end = vec_end;
    }
    float32x4_t a0_0 = vdupq_n_f32(0.0f), a0_1 = vdupq_n_f32(0.0f);
    float32x4_t a1_0 = vdupq_n_f32(0.0f), a1_1 = vdupq_n_f32(0.0f);
    float32x4_t a2_0 = vdupq_n_f32(0.0f), a2_1 = vdupq_n_f32(0.0f);
    float32x4_t a3_0 = vdupq_n_f32(0.0f), a3_1 = vdupq_n_f32(0.0f);

    for (; i < block_end; i += 8) {
      float16x8_t qh = vld1q_f16(xf + i);
      float32x4_t q0 = vcvt_f32_f16(vget_low_f16(qh));
      float32x4_t q1 = vcvt_high_f32_f16(qh);

      float16x8_t r0 = vld1q_f16(y0f + i);
      float32x4_t d0 = vsubq_f32(q0, vcvt_f32_f16(vget_low_f16(r0)));
      float32x4_t d1 = vsubq_f32(q1, vcvt_high_f32_f16(r0));
      a0_0 = vfmaq_f32(a0_0, d0, d0);
      a0_1 = vfmaq_f32(a0_1, d1, d1);

      float16x8_t r1 = vld1q_f16(y1f + i);
      d0 = vsubq_f32(q0, vcvt_f32_f16(vget_low_f16(r1)));
      d1 = vsubq_f32(q1, vcvt_high_f32_f16(r1));
      a1_0 = vfmaq_f32(a1_0, d0, d0);
      a1_1 = vfmaq_f32(a1_1, d1, d1);

      float16x8_t r2 = vld1q_f16(y2f + i);
      d0 = vsubq_f32(q0, vcvt_f32_f16(vget_low_f16(r2)));
      d1 = vsubq_f32(q1, vcvt_high_f32_f16(r2));
      a2_0 = vfmaq_f32(a2_0, d0, d0);
      a2_1 = vfmaq_f32(a2_1, d1, d1);

      float16x8_t r3 = vld1q_f16(y3f + i);
      d0 = vsubq_f32(q0, vcvt_f32_f16(vget_low_f16(r3)));
      d1 = vsubq_f32(q1, vcvt_high_f32_f16(r3));
      a3_0 = vfmaq_f32(a3_0, d0, d0);
      a3_1 = vfmaq_f32(a3_1, d1, d1);
    }

    s0 += (double) vaddvq_f32(vaddq_f32(a0_0, a0_1));
    s1 += (double) vaddvq_f32(vaddq_f32(a1_0, a1_1));
    s2 += (double) vaddvq_f32(vaddq_f32(a2_0, a2_1));
    s3 += (double) vaddvq_f32(vaddq_f32(a3_0, a3_1));
  }

  for (; i < dimension; i++) {
    double qv = (double) (float) x[i];
    double d0 = qv - (double) (float) y0[i]; s0 += d0 * d0;
    double d1 = qv - (double) (float) y1[i]; s1 += d1 * d1;
    double d2 = qv - (double) (float) y2[i]; s2 += d2 * d2;
    double d3 = qv - (double) (float) y3[i]; s3 += d3 * d3;
  }

  out[0] = (float) s0;
  out[1] = (float) s1;
  out[2] = (float) s2;
  out[3] = (float) s3;
}
#elif defined(__aarch64__)
// Fallback symbols for AArch64 targets built without +fp16 vector arithmetic
// (e.g. arm64-apple-ios with -mtune=apple-a13) so Rust's `l2_batch4_f16_neon`
// and test oracle FFI bindings always link with identical ABI, bit-exact
// pair/batch4 parity, and < 1e-6 relative accuracy via f64 accumulation.
float FUNC(l2_f16_stock_oracle)(const FP16 *x, const FP16 *y, uint32_t dimension) {
  float sum = 0.0;

#if defined(__clang__)
#pragma clang loop unroll(enable) interleave(enable) vectorize(enable)
#endif
  for (uint32_t i = 0; i < dimension; i++) {
    float s = (float) x[i] - (float) y[i];
    sum += s * s;
  }
  return sum;
}

float FUNC(l2_f16)(const FP16 *x, const FP16 *y, uint32_t dimension) {
  double sum = 0.0;
  for (uint32_t i = 0; i < dimension; i++) {
    double s = (double) (float) x[i] - (double) (float) y[i];
    sum += s * s;
  }
  return (float) sum;
}

void FUNC(l2_batch4_f16)(
    const FP16 *x,
    const FP16 *y0,
    const FP16 *y1,
    const FP16 *y2,
    const FP16 *y3,
    uint32_t dimension,
    float *out) {
  out[0] = FUNC(l2_f16)(x, y0, dimension);
  out[1] = FUNC(l2_f16)(x, y1, dimension);
  out[2] = FUNC(l2_f16)(x, y2, dimension);
  out[3] = FUNC(l2_f16)(x, y3, dimension);
}
#else
float FUNC(l2_f16)(const FP16 *x, const FP16 *y, uint32_t dimension) {
#ifdef PRECISE_F16_REDUCTION
  float sums[F16_ACCUMULATOR_LANES] = {0};
  uint32_t chunked_dimension =
      dimension - dimension % F16_ACCUMULATOR_LANES;

  for (uint32_t i = 0; i < chunked_dimension;
       i += F16_ACCUMULATOR_LANES) {
#pragma clang loop unroll(full)
    for (uint32_t lane = 0; lane < F16_ACCUMULATOR_LANES; lane++) {
      float difference = (float)x[i + lane] - (float)y[i + lane];
      sums[lane] += difference * difference;
    }
  }

  float remainder_sum = 0;
  for (uint32_t i = chunked_dimension; i < dimension; i++) {
    float difference = (float)x[i] - (float)y[i];
    remainder_sum += difference * difference;
  }

  float lane_sum = 0;
  for (uint32_t lane = 0; lane < F16_ACCUMULATOR_LANES; lane++) {
    lane_sum += sums[lane];
  }
  return remainder_sum + lane_sum;
#else
  float sum = 0.0;

#pragma clang loop unroll(enable) interleave(enable) vectorize(enable)
  for (uint32_t i = 0; i < dimension; i++) {
    float s = (float) x[i] - (float) y[i];
    sum += s * s;
  }
  return sum;
#endif
}
#endif

float FUNC(cosine_f16)(const FP16 *x, float x_norm, const FP16 *y, uint32_t dimension) {
  float dot = 0.0;
  float l2_y = 0.0;

  // Instead of using functions above, we combine the loop to reduce overhead
  // of the fp16 to fp32 conversion.
#pragma clang loop unroll(enable) interleave(enable) vectorize(enable)
  for (uint32_t i = 0; i < dimension; i++) {
    float y_i = (float) y[i];
    dot += (float) x[i] * y_i;
    l2_y += y_i * y_i;
  }

  return 1.0 - dot / (x_norm * sqrtf(l2_y));
}

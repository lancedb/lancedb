// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{Array, FixedSizeListArray, Float16Array, ListArray};
use arrow_buffer::OffsetBuffer;
use arrow_schema::Field;
use criterion::{Criterion, criterion_group, criterion_main};
use half::f16;
use lance_linalg::distance::{Cosine, DistanceType, Dot, L2, norm_l2};

const DIMENSION: usize = 8;
const TOTAL_VALUES: usize = 1024 * 1024;

fn bench_batch_distance(c: &mut Criterion) {
    let key = (0..DIMENSION)
        .map(|index| index as f32 * 0.125 + 0.25)
        .collect::<Vec<_>>();
    let batch = (0..TOTAL_VALUES)
        .map(|index| (index % 31) as f32 * 0.03125 - 0.5)
        .collect::<Vec<_>>();
    let mut output = vec![0.0; TOTAL_VALUES / DIMENSION];

    // Callers pass the dimension at runtime. A constant would let LLVM unroll
    // the dim-8 loop only where the kernel inlines into this closure, so the
    // comparison would measure inlining rather than the kernel.
    c.bench_function("Batch distance dot f32 dim 8", |b| {
        b.iter(|| {
            <f32 as Dot>::dot_batch_into(
                black_box(&key),
                black_box(&batch),
                black_box(DIMENSION),
                &mut output,
            );
            black_box(&mut output);
        })
    });
    c.bench_function("Batch distance l2 f32 dim 8", |b| {
        b.iter(|| {
            <f32 as L2>::l2_batch_into(
                black_box(&key),
                black_box(&batch),
                black_box(DIMENSION),
                &mut output,
            );
            black_box(&mut output);
        })
    });
    c.bench_function("Batch distance cosine f32 dim 8", |b| {
        b.iter(|| {
            <f32 as Cosine>::cosine_batch_into(
                black_box(&key),
                black_box(&batch),
                black_box(DIMENSION),
                &mut output,
            );
            black_box(&mut output);
        })
    });

    for &dim in &[8usize, 16, 32, 128, 768, 1024] {
        let rows = TOTAL_VALUES / dim;
        let mk = |n, m, off| {
            (0..n)
                .map(|i| f16::from_f32((i % m) as f32 * 0.03125 + off))
                .collect::<Vec<_>>()
        };
        let (k, b, mut out) = (
            mk(dim, 29, 0.125),
            mk(rows * dim, 31, -0.5),
            vec![0.0f32; rows],
        );
        c.bench_function(&format!("Batch distance dot f16 dim {dim}"), |bn| {
            bn.iter(|| {
                Dot::dot_batch_into(black_box(&k), black_box(&b), black_box(dim), &mut out);
                black_box(&mut out);
            })
        });
        c.bench_function(&format!("Batch distance cosine f16 dim {dim}"), |bn| {
            bn.iter(|| {
                Cosine::cosine_batch_into(black_box(&k), black_box(&b), black_box(dim), &mut out);
                black_box(&mut out);
            })
        });
        c.bench_function(&format!("Batch norm_l2 f16 dim {dim}"), |bn| {
            bn.iter(|| {
                for (s, r) in out.iter_mut().zip(b.chunks_exact(black_box(dim))) {
                    *s = norm_l2(black_box(r));
                }
                black_box(&mut out);
            })
        });
    }

    for &dim in &[128usize, 768] {
        let (nq, nd, rows) = (32usize, 128usize, 4usize);
        let mk = |n, m, off| {
            Float16Array::from(
                (0..n)
                    .map(|i| f16::from_f32((i % m) as f32 * 0.03125 + off))
                    .collect::<Vec<_>>(),
            )
        };
        let query = mk(nq * dim, 29, -0.4);
        let values = Arc::new(mk(rows * nd * dim, 31, -0.5));
        let tokens = Arc::new(FixedSizeListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), false)),
            dim as i32,
            values,
            None,
        ));
        let docs = ListArray::new(
            Arc::new(Field::new("item", tokens.data_type().clone(), false)),
            OffsetBuffer::from_lengths(std::iter::repeat_n(nd, rows)),
            tokens,
            None,
        );
        c.bench_function(&format!("Multivec cosine f16 dim {dim}"), |bn| {
            bn.iter(|| {
                black_box(
                    DistanceType::Cosine
                        .multivec(black_box(&query), black_box(&docs))
                        .unwrap(),
                )
            })
        });
    }
}

fn bench_time() -> Duration {
    let seconds = option_env!("TARGET_TIME")
        .unwrap_or("5")
        .parse()
        .expect("TARGET_TIME must be an integer number of seconds");
    Duration::from_secs(seconds)
}

criterion_group!(
    name = benches;
    config = Criterion::default()
        .significance_level(0.1)
        .sample_size(10)
        .measurement_time(bench_time());
    targets = bench_batch_distance
);
criterion_main!(benches);

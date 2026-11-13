// SPDX-License-Identifier: MIT OR Apache-2.0
use std::convert::Infallible;
use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use flink_rs_streaming::ExecutionEnvironment;

const RECORD_COUNT: i32 = 500_000;

fn from_collection_to_map_sink(criterion: &mut Criterion) {
    criterion.bench_function("from_collection_to_map_sink_500k", |bencher| {
        bencher.iter(|| {
            let environment = ExecutionEnvironment::new();
            environment
                .from_collection(0..RECORD_COUNT)
                .map(|value| value.wrapping_add(1))
                .sink(|value| {
                    black_box(value);
                    Ok::<_, Infallible>(())
                });

            black_box(environment.execute().expect("benchmark execution succeeds"));
        });
    });
}

criterion_group!(benches, from_collection_to_map_sink);
criterion_main!(benches);

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Throughput benchmarks for keyed aggregation state.

use std::convert::Infallible;
use std::hint::black_box;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use flink_rs_streaming::{ExecutionEnvironment, StreamRecord};

fn keyed_reduce(c: &mut Criterion) {
    let record_count = std::env::var("FLINK_RS_KEYED_STATE_RECORDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(500_000);
    let mut group = c.benchmark_group("keyed_reduce");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(2));
    group.measurement_time(Duration::from_secs(4));
    group.throughput(Throughput::Elements(record_count as u64));

    for (name, run) in [
        ("integer_key", run_integer_key_reduce as fn(usize)),
        ("long_string_key", run_long_string_key_reduce as fn(usize)),
    ] {
        group.bench_with_input(
            BenchmarkId::new(name, record_count),
            &record_count,
            |b, count| {
                run(*count);
                b.iter(|| run(black_box(*count)));
            },
        );
    }

    group.finish();
}

fn run_integer_key_reduce(record_count: usize) {
    let environment = ExecutionEnvironment::new();
    environment
        .from_record_source(move || {
            (0..record_count).map(|record| StreamRecord::new(record as u64))
        })
        .key_by(|record| record % 1_000)
        .reduce(|previous, current| previous + current)
        .sink(|value| {
            black_box(value);
            Ok::<_, Infallible>(())
        });
    environment.execute().unwrap();
}

fn run_long_string_key_reduce(record_count: usize) {
    let environment = ExecutionEnvironment::new();
    environment
        .from_record_source(move || {
            (0..record_count).map(|record| StreamRecord::new(record as u64))
        })
        .key_by(|record| format!("{:064}", record % 1_000))
        .reduce(|previous, current| previous + current)
        .sink(|value| {
            black_box(value);
            Ok::<_, Infallible>(())
        });
    environment.execute().unwrap();
}

criterion_group!(benches, keyed_reduce);
criterion_main!(benches);

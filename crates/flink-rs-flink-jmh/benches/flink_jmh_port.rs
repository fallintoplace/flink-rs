// SPDX-License-Identifier: MIT OR Apache-2.0
//! Criterion harness for selected Apache Flink JMH workload ports.

use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, black_box, criterion_group, criterion_main};
use flink_rs_flink_jmh::{FlinkJmhWorkload, run_benchmark_workload, run_workload};

fn workloads(c: &mut Criterion) {
    let window_records = record_count("FLINK_RS_JMH_RECORDS", 100_000);
    let tuple_key_by_records = record_count("FLINK_RS_JMH_TUPLE_KEYBY_RECORDS", window_records);
    let array_key_by_records = record_count("FLINK_RS_JMH_ARRAY_KEYBY_RECORDS", window_records);
    let filter = std::env::var("FLINK_RS_JMH_FILTER").unwrap_or_default();
    let mut group = c.benchmark_group("apache_flink_jmh_port");
    group.sample_size(10);
    group.warm_up_time(Duration::from_millis(100));
    group.measurement_time(Duration::from_millis(500));

    for (name, workload, records) in [
        (
            "globalWindow",
            FlinkJmhWorkload::GlobalWindow,
            window_records,
        ),
        (
            "tumblingWindow",
            FlinkJmhWorkload::TumblingWindow,
            window_records,
        ),
        (
            "slidingWindow",
            FlinkJmhWorkload::SlidingWindow,
            window_records,
        ),
        (
            "sessionWindow",
            FlinkJmhWorkload::SessionWindow,
            window_records,
        ),
        (
            "tupleKeyBy",
            FlinkJmhWorkload::TupleKeyBy,
            tuple_key_by_records,
        ),
        (
            "arrayKeyBy",
            FlinkJmhWorkload::ArrayKeyBy,
            array_key_by_records,
        ),
    ] {
        if !filter.is_empty() && !name.contains(&filter) {
            continue;
        }
        group.throughput(Throughput::Elements(records as u64));
        group.bench_with_input(BenchmarkId::new(name, records), &records, |b, count| {
            black_box(run_workload(workload, *count).unwrap());
            b.iter(|| {
                run_benchmark_workload(workload, black_box(*count)).unwrap();
                black_box(())
            });
        });
    }
    group.finish();
}

fn record_count(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .filter(|value| *value > 0)
        .unwrap_or(default)
}

criterion_group!(benches, workloads);
criterion_main!(benches);

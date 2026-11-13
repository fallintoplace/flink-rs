// SPDX-License-Identifier: MIT OR Apache-2.0
//! Criterion harness for selected Apache Flink JMH workload ports.

use std::sync::Arc;
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, black_box, criterion_group, criterion_main};
use flink_rs_flink_jmh::{FlinkJmhWorkload, run_benchmark_workload, run_workload};
use flink_rs_streaming::{ExecutionEnvironment, KeyedProcessContext, KeyedProcessFunction};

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

fn keyed_timer_registration(c: &mut Criterion) {
    let records = record_count("FLINK_RS_TIMER_BENCH_RECORDS", 20_000);
    let attempts = record_count("FLINK_RS_TIMER_BENCH_ATTEMPTS", 16);
    let key_bytes = record_count("FLINK_RS_TIMER_BENCH_KEY_BYTES", 128);
    let filter = std::env::var("FLINK_RS_JMH_FILTER").unwrap_or_default();
    let run_dedup = filter.is_empty() || "keyedTimerDedup".contains(&filter);
    let run_unique = filter.is_empty() || "keyedTimerUnique".contains(&filter);
    let run_unique_keys = filter.is_empty() || "keyedTimerUniqueKeys".contains(&filter);
    if !run_dedup && !run_unique && !run_unique_keys {
        return;
    }

    let mut group = c.benchmark_group("keyed_process_timer_registration");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(6));
    if run_dedup {
        group.throughput(Throughput::Elements((records * attempts) as u64));
        group.bench_with_input(
            BenchmarkId::new(
                "keyedTimerDedup",
                format!("{records}x{attempts}x{key_bytes}"),
            ),
            &(records, attempts, key_bytes),
            |b, &(records, attempts, key_bytes)| {
                run_keyed_timer_registration(records, attempts, key_bytes);
                b.iter(|| {
                    black_box(run_keyed_timer_registration(records, attempts, key_bytes));
                });
            },
        );
    }
    if run_unique {
        group.throughput(Throughput::Elements(records as u64));
        group.bench_with_input(
            BenchmarkId::new("keyedTimerUnique", format!("{records}x{key_bytes}")),
            &(records, key_bytes),
            |b, &(records, key_bytes)| {
                run_keyed_timer_unique_registration(records, key_bytes);
                b.iter(|| {
                    black_box(run_keyed_timer_unique_registration(records, key_bytes));
                });
            },
        );
    }
    if run_unique_keys {
        group.throughput(Throughput::Elements(records as u64));
        group.bench_with_input(
            BenchmarkId::new("keyedTimerUniqueKeys", format!("{records}x{key_bytes}")),
            &(records, key_bytes),
            |b, &(records, key_bytes)| {
                let keys = (0..records)
                    .map(|index| {
                        let prefix = index.to_string();
                        Arc::<str>::from(format!(
                            "{prefix}{}",
                            "x".repeat(key_bytes.saturating_sub(prefix.len()))
                        ))
                    })
                    .collect::<Vec<_>>();
                run_keyed_timer_unique_keys(&keys);
                b.iter(|| {
                    black_box(run_keyed_timer_unique_keys(black_box(&keys)));
                });
            },
        );
    }
    group.finish();
}

fn run_keyed_timer_registration(records: usize, attempts: usize, key_bytes: usize) -> usize {
    let value = Arc::<str>::from("x".repeat(key_bytes));
    let environment = ExecutionEnvironment::new();
    let output = environment
        .from_collection(std::iter::repeat_n(Arc::clone(&value), records))
        .key_by(|value| value.to_string())
        .process(move || RegisterRepeatedTimer {
            registrations_per_record: attempts,
        })
        .collect_records();

    environment.execute().unwrap();
    let output = output.values().unwrap();
    assert_eq!(output.len(), 1);
    output.len()
}

struct RegisterRepeatedTimer {
    registrations_per_record: usize,
}

impl KeyedProcessFunction<String, Arc<str>, i64> for RegisterRepeatedTimer {
    fn process_element(
        &mut self,
        _value: &Arc<str>,
        context: &mut KeyedProcessContext<'_, String>,
    ) -> Result<Vec<i64>, String> {
        for _ in 0..self.registrations_per_record {
            context.timer_service().register_event_time_timer(17);
        }
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        _context: &mut KeyedProcessContext<'_, String>,
    ) -> Result<Vec<i64>, String> {
        Ok(vec![timestamp])
    }
}

fn run_keyed_timer_unique_registration(records: usize, key_bytes: usize) -> usize {
    let key = Arc::<str>::from("x".repeat(key_bytes));
    let environment = ExecutionEnvironment::new();
    let output = environment
        .from_collection(std::iter::repeat_n(Arc::clone(&key), records))
        .key_by(|value| value.to_string())
        .process(|| RegisterUniqueTimer { next_timestamp: 0 })
        .collect_records();

    environment.execute().unwrap();
    let output = output.values().unwrap();
    assert_eq!(output.len(), records);
    output.len()
}

struct RegisterUniqueTimer {
    next_timestamp: i64,
}

fn run_keyed_timer_unique_keys(keys: &[Arc<str>]) -> usize {
    let environment = ExecutionEnvironment::new();
    let output = environment
        .from_collection(keys.iter().cloned())
        .key_by(|value| value.to_string())
        .process(|| RegisterRepeatedTimer {
            registrations_per_record: 1,
        })
        .collect_records();

    environment.execute().unwrap();
    let output = output.values().unwrap();
    assert_eq!(output.len(), keys.len());
    output.len()
}

impl KeyedProcessFunction<String, Arc<str>, i64> for RegisterUniqueTimer {
    fn process_element(
        &mut self,
        _value: &Arc<str>,
        context: &mut KeyedProcessContext<'_, String>,
    ) -> Result<Vec<i64>, String> {
        context
            .timer_service()
            .register_event_time_timer(self.next_timestamp);
        self.next_timestamp += 1;
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        _context: &mut KeyedProcessContext<'_, String>,
    ) -> Result<Vec<i64>, String> {
        Ok(vec![timestamp])
    }
}

criterion_group!(benches, workloads, keyed_timer_registration);
criterion_main!(benches);

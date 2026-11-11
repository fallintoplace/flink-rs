// SPDX-License-Identifier: MIT OR Apache-2.0
//! Workload definitions ported from Apache Flink's JMH window benchmarks.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use flink_rs_streaming::{
    CollectionHandle, EventTimeSessionWindows, ExecutionEnvironment, GlobalWindows,
    SlidingEventTimeWindows, StreamRecord, TumblingEventTimeWindows,
};

/// One key/value record used by Flink's streaming window benchmark.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BenchmarkRecord {
    /// Grouping key.
    pub key: i64,
    /// Record value.
    pub value: i64,
}

/// A selected workload from Apache Flink's `WindowBenchmarks` or `KeyByBenchmarks`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FlinkJmhWorkload {
    /// One global window per key with the default never-firing trigger.
    GlobalWindow,
    /// 10,000-second tumbling event-time windows.
    TumblingWindow,
    /// 10,000-second sliding windows with a 1,000-second slide.
    SlidingWindow,
    /// Event-time sessions with a 500-second inactivity gap.
    SessionWindow,
    /// Tuple key extraction with ten keys and a local per-key sink reducer.
    TupleKeyBy,
    /// Array key extraction with ten keys and a local per-key sink reducer.
    ArrayKeyBy,
}

/// Summary from one workload invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BenchmarkSummary {
    /// Number of records emitted to the collecting sink.
    pub output_records: usize,
    /// Stable checksum of emitted keys and values.
    pub checksum: u64,
}

/// Runs one deterministic workload invocation.
pub fn run_workload(
    workload: FlinkJmhWorkload,
    record_count: usize,
) -> Result<BenchmarkSummary, String> {
    match workload {
        FlinkJmhWorkload::TupleKeyBy => run_tuple_key_by(record_count, true),
        FlinkJmhWorkload::ArrayKeyBy => run_array_key_by(record_count, true),
        _ => run_window(workload, record_count, true),
    }
}

/// Runs the workload with the sink work used by Apache's JMH cases.
///
/// Correctness summaries are checked separately with [`run_workload`] so
/// checksum work stays outside the timed path.
pub fn run_benchmark_workload(
    workload: FlinkJmhWorkload,
    record_count: usize,
) -> Result<(), String> {
    match workload {
        FlinkJmhWorkload::TupleKeyBy => run_tuple_key_by(record_count, false).map(|_| ()),
        FlinkJmhWorkload::ArrayKeyBy => run_array_key_by(record_count, false).map(|_| ()),
        _ => run_window(workload, record_count, false).map(|_| ()),
    }
}

fn run_window(
    workload: FlinkJmhWorkload,
    record_count: usize,
    verify_output: bool,
) -> Result<BenchmarkSummary, String> {
    let environment = ExecutionEnvironment::new();
    let input = environment
        .from_record_source(move || {
            (0..record_count).map(|counter| {
                StreamRecord::with_timestamp(
                    BenchmarkRecord {
                        key: (counter % 1_000) as i64,
                        value: counter as i64,
                    },
                    counter as i64,
                )
            })
        })
        .map(|record| BenchmarkRecord {
            key: record.key,
            value: record.value.wrapping_mul(2),
        })
        .key_by(|record| record.key);
    let output = match workload {
        FlinkJmhWorkload::GlobalWindow => input
            .window(GlobalWindows::new())
            .reduce(sum_record)
            .collect_records(),
        FlinkJmhWorkload::TumblingWindow => input
            .window(TumblingEventTimeWindows::new(10_000_000, 0).map_err(|e| e.to_string())?)
            .reduce(sum_record)
            .collect_records(),
        FlinkJmhWorkload::SlidingWindow => input
            .window(
                SlidingEventTimeWindows::new(10_000_000, 1_000_000, 0)
                    .map_err(|e| e.to_string())?,
            )
            .reduce(sum_record)
            .collect_records(),
        FlinkJmhWorkload::SessionWindow => input
            .window(
                EventTimeSessionWindows::with_gap(Duration::from_millis(500_000))
                    .map_err(|e| e.to_string())?,
            )
            .reduce(sum_record)
            .collect_records(),
        FlinkJmhWorkload::TupleKeyBy | FlinkJmhWorkload::ArrayKeyBy => {
            unreachable!("key-by workloads use their own record layouts")
        }
    };
    if verify_output {
        finish_records(&environment, output, |record| {
            (record.key as u64, record.value as u64)
        })
    } else {
        environment.execute().map_err(|error| error.to_string())?;
        Ok(BenchmarkSummary {
            output_records: 0,
            checksum: 0,
        })
    }
}

fn run_tuple_key_by(record_count: usize, verify_output: bool) -> Result<BenchmarkSummary, String> {
    let environment = ExecutionEnvironment::new();
    let output_records = Arc::new(AtomicUsize::new(0));
    let checksum = Arc::new(AtomicU64::new(0));
    let sink_records = Arc::clone(&output_records);
    let sink_checksum = Arc::clone(&checksum);
    let keyed = environment
        .from_record_source(move || {
            (0..record_count).map(|counter| {
                StreamRecord::new(BenchmarkRecord {
                    key: (counter % 10) as i64,
                    value: 1,
                })
            })
        })
        .key_by(|record| record.key);
    if verify_output {
        keyed.sink(move |key, record| {
            sink_records.fetch_add(1, Ordering::Relaxed);
            sink_checksum.fetch_add(
                checksum_key_value(*key as u64, record.value as u64),
                Ordering::Relaxed,
            );
            Ok::<_, std::convert::Infallible>(())
        });
        finish_key_by(&environment, record_count, output_records, checksum)
    } else {
        keyed.sink(|_, _| Ok::<_, std::convert::Infallible>(()));
        environment.execute().map_err(|error| error.to_string())?;
        Ok(BenchmarkSummary {
            output_records: 0,
            checksum: 0,
        })
    }
}

fn run_array_key_by(record_count: usize, verify_output: bool) -> Result<BenchmarkSummary, String> {
    let environment = ExecutionEnvironment::new();
    let output_records = Arc::new(AtomicUsize::new(0));
    let checksum = Arc::new(AtomicU64::new(0));
    let sink_records = Arc::clone(&output_records);
    let sink_checksum = Arc::clone(&checksum);
    let keyed = environment
        .from_record_source(move || {
            (0..record_count).map(|counter| StreamRecord::new(vec![(counter % 10) as i64, 1]))
        })
        .key_by(|record| record[0]);
    if verify_output {
        keyed.sink(move |key, record| {
            let value = record
                .get(1)
                .ok_or_else(|| "array key-by record has no value column".to_owned())?;
            sink_records.fetch_add(1, Ordering::Relaxed);
            sink_checksum.fetch_add(
                checksum_key_value(*key as u64, *value as u64),
                Ordering::Relaxed,
            );
            Ok::<_, String>(())
        });
        finish_key_by(&environment, record_count, output_records, checksum)
    } else {
        keyed.sink(|_, _| Ok::<_, std::convert::Infallible>(()));
        environment.execute().map_err(|error| error.to_string())?;
        Ok(BenchmarkSummary {
            output_records: 0,
            checksum: 0,
        })
    }
}

fn finish_key_by(
    environment: &ExecutionEnvironment,
    expected_records: usize,
    output_records: Arc<AtomicUsize>,
    checksum: Arc<AtomicU64>,
) -> Result<BenchmarkSummary, String> {
    environment.execute().map_err(|error| error.to_string())?;
    let output_records = output_records.load(Ordering::Relaxed);
    if output_records != expected_records {
        return Err(format!(
            "key-by sink received {output_records} records; expected {expected_records}"
        ));
    }
    Ok(BenchmarkSummary {
        output_records,
        checksum: checksum.load(Ordering::Relaxed),
    })
}

fn checksum_key_value(key: u64, value: u64) -> u64 {
    let mut checksum = 0xcbf29ce484222325u64;
    for byte in key.to_le_bytes().into_iter().chain(value.to_le_bytes()) {
        checksum ^= u64::from(byte);
        checksum = checksum.wrapping_mul(0x100000001b3);
    }
    checksum
}

fn finish_records<T: Clone>(
    environment: &ExecutionEnvironment,
    output: CollectionHandle<StreamRecord<T>>,
    key_value: impl Fn(&T) -> (u64, u64),
) -> Result<BenchmarkSummary, String> {
    environment.execute().map_err(|error| error.to_string())?;
    let records = output.values().map_err(|error| error.to_string())?;
    let mut checksum = 0xcbf29ce484222325u64;
    for record in &records {
        let (key, value) = key_value(record.value());
        for byte in key.to_le_bytes().into_iter().chain(value.to_le_bytes()) {
            checksum ^= u64::from(byte);
            checksum = checksum.wrapping_mul(0x100000001b3);
        }
    }
    Ok(BenchmarkSummary {
        output_records: records.len(),
        checksum,
    })
}

fn sum_record(previous: &BenchmarkRecord, current: &BenchmarkRecord) -> BenchmarkRecord {
    BenchmarkRecord {
        key: previous.key,
        value: previous.value.wrapping_add(current.value),
    }
}

#[cfg(test)]
mod tests {
    use super::{FlinkJmhWorkload, run_workload};

    #[test]
    fn all_ports_emit_deterministic_results() {
        for workload in [
            FlinkJmhWorkload::GlobalWindow,
            FlinkJmhWorkload::TumblingWindow,
            FlinkJmhWorkload::SlidingWindow,
            FlinkJmhWorkload::SessionWindow,
            FlinkJmhWorkload::TupleKeyBy,
            FlinkJmhWorkload::ArrayKeyBy,
        ] {
            let first = run_workload(workload, 100).unwrap();
            let second = run_workload(workload, 100).unwrap();
            assert_eq!(first, second, "{workload:?}");
            if workload == FlinkJmhWorkload::GlobalWindow {
                assert_eq!(first.output_records, 0, "{workload:?}");
            } else {
                assert!(first.output_records > 0, "{workload:?}");
            }
        }
    }

    #[test]
    fn empty_sources_emit_no_window_or_keyed_records() {
        for workload in [
            FlinkJmhWorkload::GlobalWindow,
            FlinkJmhWorkload::TumblingWindow,
            FlinkJmhWorkload::SlidingWindow,
            FlinkJmhWorkload::SessionWindow,
            FlinkJmhWorkload::TupleKeyBy,
            FlinkJmhWorkload::ArrayKeyBy,
        ] {
            assert_eq!(run_workload(workload, 0).unwrap().output_records, 0);
        }
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Workload definitions ported from Apache Flink's JMH window benchmarks.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use flink_rs_streaming::{
    CollectionHandle, EventTimeSessionWindows, ExecutionEnvironment, GlobalWindows,
    SlidingEventTimeWindows, StreamRecord, TumblingEventTimeWindows,
};

/// One public key/value record for benchmark consumers.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct BenchmarkRecord {
    /// Grouping key.
    pub key: i64,
    /// Record value.
    pub value: i64,
}

/// Internal source layout matching Flink JMH's `int` key and `long` value.
#[derive(Clone, Debug, Eq, PartialEq)]
struct WindowBenchmarkRecord {
    key: i32,
    value: i64,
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
    /// Tuple key extraction with ten keys and a discarding sink.
    TupleKeyBy,
    /// Array key extraction with ten keys and a discarding sink.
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
                    WindowBenchmarkRecord {
                        key: (counter % 1_000) as i32,
                        value: counter as i64,
                    },
                    counter as i64,
                )
            })
        })
        .map(|record| WindowBenchmarkRecord {
            key: record.key,
            value: record.value.wrapping_mul(2),
        })
        .key_by(|record| record.key);
    let windowed = match workload {
        FlinkJmhWorkload::GlobalWindow => input.window(GlobalWindows::new()).reduce(sum_record),
        FlinkJmhWorkload::TumblingWindow => input
            .window(TumblingEventTimeWindows::new(10_000_000, 0).map_err(|e| e.to_string())?)
            .reduce(sum_record),
        FlinkJmhWorkload::SlidingWindow => input
            .window(
                SlidingEventTimeWindows::new(10_000_000, 1_000_000, 0)
                    .map_err(|e| e.to_string())?,
            )
            .reduce(sum_record),
        FlinkJmhWorkload::SessionWindow => input
            .window(
                EventTimeSessionWindows::with_gap(Duration::from_millis(500_000))
                    .map_err(|e| e.to_string())?,
            )
            .reduce(sum_record),
        FlinkJmhWorkload::TupleKeyBy | FlinkJmhWorkload::ArrayKeyBy => {
            unreachable!("key-by workloads use their own record layouts")
        }
    };
    if verify_output {
        finish_records(&environment, windowed.collect_records(), |record| {
            (record.key as u64, record.value as u64)
        })
    } else {
        let _output = windowed.collect_records();
        environment.execute().map_err(|error| error.to_string())?;
        Ok(BenchmarkSummary {
            output_records: 0,
            checksum: 0,
        })
    }
}

mod key_by;
use key_by::{run_array_key_by, run_tuple_key_by};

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

fn sum_record(
    previous: &WindowBenchmarkRecord,
    current: &WindowBenchmarkRecord,
) -> WindowBenchmarkRecord {
    WindowBenchmarkRecord {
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

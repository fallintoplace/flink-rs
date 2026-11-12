// SPDX-License-Identifier: MIT OR Apache-2.0
//! Tuple and array key-by benchmark workloads.

use super::*;

pub(super) fn run_tuple_key_by(
    record_count: usize,
    verify_output: bool,
) -> Result<BenchmarkSummary, String> {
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

pub(super) fn run_array_key_by(
    record_count: usize,
    verify_output: bool,
) -> Result<BenchmarkSummary, String> {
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

// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{PollingSource, PollingSourcePoll, StreamElement, Watermark};

use super::{TpcxSource, expected_value_sum, sensor_record};

fn next_record(source: &mut TpcxSource) -> Option<crate::model::SensorRecord> {
    loop {
        match source.poll_next(None).unwrap() {
            PollingSourcePoll::Event(StreamElement::Record(record)) => {
                return Some(record.into_value());
            }
            PollingSourcePoll::Event(StreamElement::Watermark(_)) => {}
            PollingSourcePoll::Finished => return None,
            PollingSourcePoll::Pending => continue,
            PollingSourcePoll::Event(_) => unreachable!("source emits records and watermarks"),
        }
    }
}

#[test]
fn source_partitions_unique_deterministic_records() {
    let mut indexes = Vec::new();
    for worker_id in 0..3 {
        let mut source = TpcxSource::new(10, worker_id, 3, 1_700_000_000_000, "run-1".into());
        while let Some(record) = next_record(&mut source) {
            let (driver, sensor) = record
                .tag_id
                .rsplit_once("-driver-")
                .unwrap()
                .1
                .split_once("-sensor-")
                .map(|(driver, sensor)| {
                    (
                        driver.parse::<u64>().unwrap(),
                        sensor.parse::<u64>().unwrap(),
                    )
                })
                .unwrap();
            indexes.push(driver * 200 + sensor);
        }
    }
    indexes.sort_unstable();
    assert_eq!(indexes, (0..10).collect::<Vec<_>>());

    let first = sensor_record(8, 10, 1_700_000_000_000, "run-1").unwrap();
    let repeated = sensor_record(8, 10, 1_700_000_000_000, "run-1").unwrap();
    assert_eq!(first, repeated);
}

#[test]
fn source_emits_final_watermark_for_empty_partition() {
    let mut source = TpcxSource::new(1, 1, 2, 0, "run-1".into());
    assert!(matches!(
        source.poll_next(None).unwrap(),
        PollingSourcePoll::Event(StreamElement::Watermark(watermark)) if watermark == Watermark::MAX
    ));
    assert!(matches!(
        source.poll_next(None).unwrap(),
        PollingSourcePoll::Finished
    ));
}

#[test]
fn timestamp_distribution_covers_both_query_windows() {
    let first = sensor_record(0, 10_000, 1_700_000_000_000, "run-1").unwrap();
    let middle = sensor_record(5_000, 10_000, 1_700_000_000_000, "run-1").unwrap();
    let last = sensor_record(9_999, 10_000, 1_700_000_000_000, "run-1").unwrap();
    assert_eq!(first.timestamp_ms, 1_700_000_000_000);
    assert_eq!(middle.timestamp_ms, 1_700_000_005_000);
    assert_eq!(last.timestamp_ms, 1_700_000_009_999);
}

#[test]
fn driver_sensor_pairs_repeat_with_distinct_millisecond_timestamps() {
    let first = sensor_record(0, 20_000, 1_700_000_000_000, "run-1").unwrap();
    let repeated = sensor_record(2_000, 20_000, 1_700_000_000_000, "run-1").unwrap();
    assert_eq!(first.tag_id, repeated.tag_id);
    assert_eq!(repeated.timestamp_ms - first.timestamp_ms, 1_000);
}

#[test]
fn timestamp_overflow_and_invalid_indexes_are_reported() {
    assert!(sensor_record(0, 0, 0, "run").is_err());
    assert!(sensor_record(1, 1, 0, "run").is_err());
    assert!(sensor_record(1, 2, i64::MAX, "run").is_err());
}

#[test]
fn expected_value_sum_handles_empty_and_multiple_records() {
    assert_eq!(expected_value_sum(0).unwrap(), 0);
    assert_eq!(expected_value_sum(1).unwrap(), 493_250);
    assert!(expected_value_sum(100).unwrap() > expected_value_sum(1).unwrap());
}

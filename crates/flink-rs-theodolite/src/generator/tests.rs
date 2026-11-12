// SPDX-License-Identifier: MIT OR Apache-2.0
use std::time::Duration;

use flink_rs_streaming::{PollingSource, PollingSourcePoll, StreamElement};

use super::{MeasurementSource, event_offset, event_timestamp_ms};
use crate::{TheodoliteConfig, TheodoliteWorkload};

#[test]
fn source_cycles_sensors_and_generates_stable_measurement_values() {
    let config = TheodoliteConfig {
        event_count: 4,
        sensor_count: 2,
        load_target_hz: 1_000_000,
        paced: false,
        ..TheodoliteConfig::default()
    };
    let mut source = MeasurementSource::new(&config);
    source.open().unwrap();

    let mut records = Vec::new();
    loop {
        match source.poll_next(Some(Duration::ZERO)).unwrap() {
            PollingSourcePoll::Event(StreamElement::Record(record)) => {
                records.push(record.into_value());
            }
            PollingSourcePoll::Event(StreamElement::Watermark(_)) => {}
            PollingSourcePoll::Finished => break,
            PollingSourcePoll::Pending => unreachable!("unpaced source does not wait"),
            PollingSourcePoll::Event(_) => unreachable!("source emits records and watermarks"),
        }
    }

    assert_eq!(
        records
            .iter()
            .map(|record| record.sensor_id)
            .collect::<Vec<_>>(),
        [0, 1, 0, 1]
    );
    assert_eq!(records[0].value_w, 0.0);
    assert_eq!(records[1].value_w, 482.71);
}

#[test]
fn empty_source_emits_final_watermark_before_finishing() {
    let config = TheodoliteConfig {
        event_count: 0,
        paced: false,
        ..TheodoliteConfig::default()
    };
    let mut source = MeasurementSource::new(&config);
    source.open().unwrap();

    assert!(matches!(
        source.poll_next(Some(Duration::ZERO)).unwrap(),
        PollingSourcePoll::Event(StreamElement::Watermark(watermark))
            if watermark == flink_rs_streaming::Watermark::MAX
    ));
    assert!(matches!(
        source.poll_next(Some(Duration::ZERO)).unwrap(),
        PollingSourcePoll::Finished
    ));
}

#[test]
fn source_emits_intermediate_and_final_watermarks() {
    let config = TheodoliteConfig {
        workload: TheodoliteWorkload::Uc2,
        event_count: 1,
        load_target_hz: 1_000_000,
        paced: false,
        ..TheodoliteConfig::default()
    };
    let mut source = MeasurementSource::new(&config);
    source.open().unwrap();

    let record_timestamp_ms = match source.poll_next(Some(Duration::ZERO)).unwrap() {
        PollingSourcePoll::Event(StreamElement::Record(record)) => record.timestamp().unwrap(),
        _ => panic!("expected a measurement record"),
    };
    assert!(matches!(
        source.poll_next(Some(Duration::ZERO)).unwrap(),
        PollingSourcePoll::Event(StreamElement::Watermark(watermark))
            if watermark == flink_rs_streaming::Watermark::new(record_timestamp_ms - 1)
    ));
    assert!(matches!(
        source.poll_next(Some(Duration::ZERO)).unwrap(),
        PollingSourcePoll::Event(StreamElement::Watermark(watermark))
            if watermark == flink_rs_streaming::Watermark::MAX
    ));
}

#[test]
fn schedule_and_event_time_use_integer_rate_arithmetic() {
    assert_eq!(event_offset(0, 1_000).unwrap(), Duration::ZERO);
    assert_eq!(event_offset(1, 1_000).unwrap(), Duration::from_millis(1));
    assert_eq!(event_offset(2, 500).unwrap(), Duration::from_millis(4));
    assert_eq!(event_timestamp_ms(1, 500).unwrap(), 2);
    assert_eq!(event_timestamp_ms(2, 500).unwrap(), 4);
}

#[test]
fn schedule_rejects_values_outside_duration_and_timestamp_ranges() {
    if usize::BITS >= 64 {
        assert!(event_offset(usize::MAX, 1).is_err());
    }
    assert!(event_timestamp_ms(u64::MAX, 1).is_err());
}

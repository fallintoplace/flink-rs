// SPDX-License-Identifier: MIT OR Apache-2.0
//! Deterministic partitioned source for sensor readings.

use flink_rs_streaming::{
    PollingSource, PollingSourcePoll, StreamElement, StreamRecord, Watermark,
};

use crate::model::{DRIVER_COUNT, RUN_DURATION_MS, SENSOR_TYPE_COUNT, SensorRecord};

pub(crate) struct TpcxSource {
    event_count: u64,
    worker_id: u64,
    worker_count: u64,
    worker_event_count: u64,
    next_local_index: u64,
    base_timestamp_ms: i64,
    run_id: String,
    sent_final_watermark: bool,
}

impl TpcxSource {
    pub(crate) fn new(
        event_count: u64,
        worker_id: u64,
        worker_count: u64,
        base_timestamp_ms: i64,
        run_id: String,
    ) -> Self {
        let worker_event_count =
            event_count / worker_count + u64::from(worker_id < event_count % worker_count);
        Self {
            event_count,
            worker_id,
            worker_count,
            worker_event_count,
            next_local_index: 0,
            base_timestamp_ms,
            run_id,
            sent_final_watermark: false,
        }
    }
}

impl PollingSource<SensorRecord> for TpcxSource {
    fn poll_next(
        &mut self,
        _max_wait: Option<std::time::Duration>,
    ) -> Result<PollingSourcePoll<SensorRecord>, String> {
        if self.next_local_index == self.worker_event_count {
            if !self.sent_final_watermark {
                self.sent_final_watermark = true;
                return Ok(PollingSourcePoll::Event(StreamElement::Watermark(
                    Watermark::MAX,
                )));
            }
            return Ok(PollingSourcePoll::Finished);
        }

        let event_index = self
            .next_local_index
            .checked_mul(self.worker_count)
            .and_then(|offset| self.worker_id.checked_add(offset))
            .ok_or_else(|| "sensor event index exceeds u64".to_owned())?;
        if event_index >= self.event_count {
            return Err("sensor source partition exceeded the event count".to_owned());
        }
        let record = sensor_record(
            event_index,
            self.event_count,
            self.base_timestamp_ms,
            &self.run_id,
        )?;
        self.next_local_index += 1;
        let timestamp = record.timestamp_ms;
        Ok(PollingSourcePoll::Event(StreamElement::Record(
            StreamRecord::with_timestamp(record, timestamp),
        )))
    }
}

pub(crate) fn sensor_record(
    event_index: u64,
    event_count: u64,
    base_timestamp_ms: i64,
    run_id: &str,
) -> Result<SensorRecord, String> {
    if event_count == 0 || event_index >= event_count {
        return Err("sensor event index is outside the configured run".to_owned());
    }
    let run_duration_ms = u128::try_from(RUN_DURATION_MS)
        .map_err(|_| "configured run duration must be positive".to_owned())?;
    let offset_ms = u128::from(event_index)
        .checked_mul(run_duration_ms)
        .ok_or_else(|| "sensor timestamp offset exceeds the supported range".to_owned())?
        / u128::from(event_count);
    let offset_ms =
        i64::try_from(offset_ms).map_err(|_| "sensor timestamp offset exceeds i64".to_owned())?;
    let timestamp_ms = base_timestamp_ms
        .checked_add(offset_ms)
        .ok_or_else(|| "sensor timestamp exceeds i64".to_owned())?;
    let driver_id = (event_index / SENSOR_TYPE_COUNT) % DRIVER_COUNT;
    let sensor_id = event_index % SENSOR_TYPE_COUNT;
    let tag_id = format!("{run_id}-driver-{driver_id:012}-sensor-{sensor_id:03}");

    Ok(SensorRecord {
        tag_id,
        timestamp_ms,
        value: splitmix64(event_index ^ 0x54_50_43_58_49_4f_54) % 1_000_000,
    })
}

pub(crate) fn expected_value_sum(event_count: u64) -> Result<u128, String> {
    (0..event_count).try_fold(0_u128, |sum, index| {
        sum.checked_add(u128::from(
            splitmix64(index ^ 0x54_50_43_58_49_4f_54) % 1_000_000,
        ))
        .ok_or_else(|| "sensor reading checksum exceeds u128".to_owned())
    })
}

fn splitmix64(mut value: u64) -> u64 {
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

#[cfg(test)]
mod tests {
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
}

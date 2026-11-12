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
mod tests;

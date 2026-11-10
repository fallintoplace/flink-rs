// SPDX-License-Identifier: MIT OR Apache-2.0
//! Optionally paced sensor source with deterministic values and epoch time.

use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flink_rs_streaming::{
    PollingSource, PollingSourcePoll, StreamElement, StreamRecord, Watermark,
};

use crate::TheodoliteConfig;
use crate::model::Measurement;

pub(crate) struct MeasurementSource {
    event_count: usize,
    load_target_hz: u64,
    sensor_count: u64,
    paced: bool,
    next_index: usize,
    next_watermark: Option<i64>,
    sent_final_watermark: bool,
    started: Option<Instant>,
    base_event_time_ms: Option<i64>,
}

impl MeasurementSource {
    pub(crate) fn new(config: &TheodoliteConfig) -> Self {
        Self {
            event_count: config.event_count,
            load_target_hz: config.load_target_hz,
            sensor_count: config.sensor_count as u64,
            paced: config.paced,
            next_index: 0,
            next_watermark: None,
            sent_final_watermark: false,
            started: None,
            base_event_time_ms: None,
        }
    }
}

impl PollingSource<Measurement> for MeasurementSource {
    fn open(&mut self) -> Result<(), String> {
        let since_epoch = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| format!("system clock is before the Unix epoch: {error}"))?;
        self.base_event_time_ms = Some(
            i64::try_from(since_epoch.as_millis())
                .map_err(|_| "system clock exceeds the supported event-time range".to_owned())?,
        );
        self.started = Some(Instant::now());
        Ok(())
    }

    fn poll_next(
        &mut self,
        max_wait: Option<Duration>,
    ) -> Result<PollingSourcePoll<Measurement>, String> {
        if let Some(timestamp_ms) = self.next_watermark.take() {
            return Ok(PollingSourcePoll::Event(StreamElement::Watermark(
                Watermark::new(timestamp_ms),
            )));
        }

        if self.next_index == self.event_count {
            if !self.sent_final_watermark {
                self.sent_final_watermark = true;
                return Ok(PollingSourcePoll::Event(StreamElement::Watermark(
                    Watermark::MAX,
                )));
            }
            return Ok(PollingSourcePoll::Finished);
        }

        let started = self
            .started
            .ok_or_else(|| "Theodolite source was polled before it was opened".to_owned())?;
        if self.paced {
            let scheduled_at = started
                .checked_add(event_offset(self.next_index, self.load_target_hz)?)
                .ok_or_else(|| "event schedule exceeds the supported time range".to_owned())?;
            let remaining = scheduled_at.saturating_duration_since(Instant::now());
            if !remaining.is_zero() {
                let wait = max_wait.map_or(remaining, |max_wait| max_wait.min(remaining));
                thread::sleep(wait);
                if wait < remaining {
                    return Ok(PollingSourcePoll::Pending);
                }
            }
        }

        let index =
            u64::try_from(self.next_index).map_err(|_| "event index exceeds u64".to_owned())?;
        let event_offset_ms = event_timestamp_ms(index, self.load_target_hz)?;
        let timestamp_ms = self
            .base_event_time_ms
            .ok_or_else(|| "Theodolite source was polled before it was opened".to_owned())?
            .checked_add(event_offset_ms)
            .ok_or_else(|| "event timestamp exceeds i64".to_owned())?;
        let measurement = Measurement {
            sensor_id: index % self.sensor_count,
            timestamp_ms,
            value_w: (index.wrapping_mul(48_271) % 1_000_003) as f64 / 100.0,
            created_at: Instant::now(),
        };
        self.next_index += 1;
        self.next_watermark = Some(timestamp_ms.saturating_sub(1));
        Ok(PollingSourcePoll::Event(StreamElement::Record(
            StreamRecord::with_timestamp(measurement, timestamp_ms),
        )))
    }
}

fn event_offset(index: usize, load_target_hz: u64) -> Result<Duration, String> {
    let index = u64::try_from(index).map_err(|_| "event index exceeds u64".to_owned())?;
    let nanoseconds = u128::from(index)
        .checked_mul(1_000_000_000)
        .ok_or_else(|| "event schedule exceeds u64".to_owned())?
        / u128::from(load_target_hz);
    let nanoseconds =
        u64::try_from(nanoseconds).map_err(|_| "event schedule exceeds u64".to_owned())?;
    Ok(Duration::from_nanos(nanoseconds))
}

fn event_timestamp_ms(index: u64, load_target_hz: u64) -> Result<i64, String> {
    let milliseconds = u128::from(index)
        .checked_mul(1_000)
        .ok_or_else(|| "event timestamp exceeds i64".to_owned())?
        / u128::from(load_target_hz);
    i64::try_from(milliseconds).map_err(|_| "event timestamp exceeds i64".to_owned())
}

#[cfg(test)]
mod tests {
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
}

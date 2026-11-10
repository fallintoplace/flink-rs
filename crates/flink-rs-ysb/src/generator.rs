// SPDX-License-Identifier: MIT OR Apache-2.0
//! Rate-limited deterministic variant of Yahoo's embedded event generator.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flink_rs_streaming::{
    PollingSource, PollingSourcePoll, StreamElement, StreamRecord, Watermark,
};

use crate::YsbConfig;

pub(crate) struct YsbEventSource {
    event_count: usize,
    load_target_hz: u64,
    campaign_count: u64,
    ads_per_campaign: u64,
    next_index: usize,
    next_watermark: Option<i64>,
    sent_final_watermark: bool,
    started: Option<Instant>,
    base_event_time_ms: Arc<AtomicI64>,
}

impl YsbEventSource {
    pub(crate) fn new(config: &YsbConfig, base_event_time_ms: Arc<AtomicI64>) -> Self {
        Self {
            event_count: config.event_count,
            load_target_hz: config.load_target_hz,
            campaign_count: config.campaign_count,
            ads_per_campaign: config.ads_per_campaign,
            next_index: 0,
            next_watermark: None,
            sent_final_watermark: false,
            started: None,
            base_event_time_ms,
        }
    }
}

impl PollingSource<String> for YsbEventSource {
    fn open(&mut self) -> Result<(), String> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| format!("system clock is before the Unix epoch: {error}"))?;
        let now_ms = i64::try_from(now.as_millis())
            .map_err(|_| "system clock exceeds the supported event-time range".to_owned())?;
        self.base_event_time_ms.store(now_ms, Ordering::SeqCst);
        self.started = Some(Instant::now());
        Ok(())
    }

    fn poll_next(
        &mut self,
        max_wait: Option<Duration>,
    ) -> Result<PollingSourcePoll<String>, String> {
        if let Some(timestamp) = self.next_watermark.take() {
            return Ok(PollingSourcePoll::Event(StreamElement::Watermark(
                Watermark::new(timestamp),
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
            .ok_or_else(|| "YSB source was polled before it was opened".to_owned())?;
        let scheduled_at = started
            .checked_add(event_offset(self.next_index, self.load_target_hz)?)
            .ok_or_else(|| "YSB event schedule exceeds the supported time range".to_owned())?;
        let remaining = scheduled_at.saturating_duration_since(Instant::now());
        if !remaining.is_zero() {
            let wait = max_wait.map_or(remaining, |max_wait| max_wait.min(remaining));
            thread::sleep(wait);
            if wait < remaining {
                return Ok(PollingSourcePoll::Pending);
            }
        }

        let index =
            u64::try_from(self.next_index).map_err(|_| "YSB event index exceeds u64".to_owned())?;
        let event_time_offset = event_time_offset_ms(index, self.load_target_hz)?;
        let base_event_time = self.base_event_time_ms.load(Ordering::SeqCst);
        let event_time_ms = base_event_time
            .checked_add(event_time_offset)
            .ok_or_else(|| "YSB event timestamp exceeds i64".to_owned())?;
        let ad_count = self
            .campaign_count
            .checked_mul(self.ads_per_campaign)
            .ok_or_else(|| "YSB campaign table size exceeds u64".to_owned())?;
        let ad_id = index % ad_count;
        let event_type = match index % 3 {
            0 => "view",
            1 => "click",
            _ => "purchase",
        };
        let raw_event = format!(
            "{{\"user_id\":\"user-0\",\"page_id\":\"page-0\",\
             \"ad_id\":\"ad-{ad_id}\",\"ad_type\":\"banner78\",\
             \"event_type\":\"{event_type}\",\"event_time\":\"{event_time_ms}\",\
             \"ip_address\":\"1.2.3.4\"}}"
        );

        self.next_index += 1;
        self.next_watermark = Some(event_time_ms.saturating_sub(1));
        Ok(PollingSourcePoll::Event(StreamElement::Record(
            StreamRecord::with_timestamp(raw_event, event_time_ms),
        )))
    }
}

fn event_offset(index: usize, load_target_hz: u64) -> Result<Duration, String> {
    let index = u64::try_from(index).map_err(|_| "YSB event index exceeds u64".to_owned())?;
    let nanoseconds = u128::from(index)
        .checked_mul(1_000_000_000)
        .ok_or_else(|| "YSB event schedule exceeds u64".to_owned())?
        / u128::from(load_target_hz);
    let nanoseconds =
        u64::try_from(nanoseconds).map_err(|_| "YSB event schedule exceeds u64".to_owned())?;
    Ok(Duration::from_nanos(nanoseconds))
}

fn event_time_offset_ms(index: u64, load_target_hz: u64) -> Result<i64, String> {
    let milliseconds = u128::from(index)
        .checked_mul(1_000)
        .ok_or_else(|| "YSB event timestamp exceeds i64".to_owned())?
        / u128::from(load_target_hz);
    i64::try_from(milliseconds).map_err(|_| "YSB event timestamp exceeds i64".to_owned())
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicI64;
    use std::time::Duration;

    use flink_rs_streaming::{PollingSource, PollingSourcePoll, StreamElement};

    use super::{YsbEventSource, event_offset, event_time_offset_ms};
    use crate::YsbConfig;

    #[test]
    fn source_schedules_records_at_the_requested_rate() {
        assert_eq!(event_offset(0, 1_000).unwrap(), Duration::ZERO);
        assert_eq!(event_offset(1, 1_000).unwrap(), Duration::from_millis(1));
        assert_eq!(event_offset(2, 500).unwrap(), Duration::from_millis(4));
        assert_eq!(event_time_offset_ms(1, 500).unwrap(), 2);
    }

    #[test]
    fn generated_events_cycle_through_yahoo_event_types_and_ads() {
        let config = YsbConfig {
            event_count: 3,
            load_target_hz: 1_000_000,
            ..YsbConfig::default()
        };
        let mut source = YsbEventSource::new(&config, AtomicI64::new(0).into());
        source.open().unwrap();

        let mut event_types = Vec::new();
        let mut ad_ids = Vec::new();
        loop {
            match source.poll_next(Some(Duration::ZERO)).unwrap() {
                PollingSourcePoll::Event(StreamElement::Record(record)) => {
                    let event: serde_json::Value = serde_json::from_str(record.value()).unwrap();
                    event_types.push(event["event_type"].as_str().unwrap().to_owned());
                    ad_ids.push(event["ad_id"].as_str().unwrap().to_owned());
                }
                PollingSourcePoll::Event(StreamElement::Watermark(_)) => {}
                PollingSourcePoll::Finished => break,
                PollingSourcePoll::Pending => continue,
                PollingSourcePoll::Event(_) => unreachable!("source emits records and watermarks"),
            }
        }

        assert_eq!(event_types, ["view", "click", "purchase"]);
        assert_eq!(ad_ids, ["ad-0", "ad-1", "ad-2"]);
    }

    #[test]
    fn empty_source_emits_a_final_watermark_without_records() {
        let config = YsbConfig {
            event_count: 0,
            ..YsbConfig::default()
        };
        let mut source = YsbEventSource::new(&config, AtomicI64::new(0).into());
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
    fn source_rejects_offsets_outside_supported_ranges() {
        if usize::BITS >= 64 {
            assert!(event_offset(usize::MAX, 1).is_err());
        }
        assert!(event_time_offset_ms(u64::MAX, 1).is_err());
    }
}

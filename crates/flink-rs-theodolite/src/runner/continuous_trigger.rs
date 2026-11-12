// SPDX-License-Identifier: MIT OR Apache-2.0
//! Continuous processing-time trigger for the UC3 workload.

use super::*;

pub(super) struct ContinuousProcessingTimeTrigger {
    pub(super) interval_ms: i64,
}

impl WindowTrigger<DimensionValue> for ContinuousProcessingTimeTrigger {
    fn on_element(
        &self,
        _value: &DimensionValue,
        _timestamp: Option<i64>,
        window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let next_fire = *context
            .state::<Option<i64>>("next-periodic-update")
            .map_err(|error| error.to_string())?;
        if next_fire.is_none() {
            let current_time = context.current_processing_time();
            let aligned_time = current_time - current_time.rem_euclid(self.interval_ms);
            let timestamp = window.max_timestamp().min(
                aligned_time
                    .checked_add(self.interval_ms)
                    .ok_or_else(|| "UC3 trigger timestamp exceeds i64".to_owned())?,
            );
            *context
                .state::<Option<i64>>("next-periodic-update")
                .map_err(|error| error.to_string())? = Some(timestamp);
            context.register_processing_time_timer(timestamp);
        }
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(if timestamp == window.max_timestamp() {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        if timestamp == window.max_timestamp() {
            return Ok(TriggerResult::Fire);
        }

        let next_fire = *context
            .state::<Option<i64>>("next-periodic-update")
            .map_err(|error| error.to_string())?;
        if next_fire != Some(timestamp) {
            return Ok(TriggerResult::Continue);
        }

        // Skip missed ticks when execution falls behind instead of replaying
        // every interval and building an unbounded timer backlog.
        let next_timestamp = window.max_timestamp().min(
            context
                .current_processing_time()
                .checked_add(self.interval_ms)
                .ok_or_else(|| "UC3 trigger timestamp exceeds i64".to_owned())?,
        );
        *context
            .state::<Option<i64>>("next-periodic-update")
            .map_err(|error| error.to_string())? = Some(next_timestamp);
        context.register_processing_time_timer(next_timestamp);
        Ok(TriggerResult::Fire)
    }

    fn clear(
        &self,
        _window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        if let Some(Some(timestamp)) = context.remove_state::<Option<i64>>("next-periodic-update") {
            context.delete_processing_time_timer(timestamp);
        }
        Ok(())
    }
}

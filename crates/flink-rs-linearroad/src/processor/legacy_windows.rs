// SPDX-License-Identifier: MIT OR Apache-2.0
//! Legacy accident-window storage and active-window lookup.

use super::*;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct LegacyAccidentSegment {
    direction: i64,
    segment: i64,
}

#[derive(Clone, Copy)]
struct LegacyAccidentWindow {
    first_alert_minute: i64,
    last_active_minute: i64,
}

#[derive(Clone, Default)]
pub(crate) struct LegacyAccidentWindows {
    by_segment: HashMap<LegacyAccidentSegment, Vec<LegacyAccidentWindow>>,
}

impl LegacyAccidentWindows {
    pub(crate) fn add_position_group(
        &mut self,
        direction: i64,
        segment: i64,
        first_pair_time: i64,
        last_pair_time: i64,
    ) {
        self.by_segment
            .entry(LegacyAccidentSegment { direction, segment })
            .or_default()
            .push(LegacyAccidentWindow {
                first_alert_minute: first_pair_time.saturating_add(ACCIDENT_DETECTION_SECONDS)
                    / SECONDS_PER_MINUTE
                    + 1,
                last_active_minute: last_pair_time.saturating_add(LEGACY_VALIDATOR_STOP_DURATION)
                    / SECONDS_PER_MINUTE
                    + 1,
            });
    }

    pub(crate) fn is_active(&self, direction: i64, segment: i64, minute: i64) -> bool {
        self.by_segment
            .get(&LegacyAccidentSegment { direction, segment })
            .is_some_and(|windows| {
                windows.iter().any(|window| {
                    minute >= window.first_alert_minute && minute <= window.last_active_minute
                })
            })
    }
}

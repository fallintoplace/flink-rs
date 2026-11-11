// SPDX-License-Identifier: MIT OR Apache-2.0
//! Indexed processing-time deadlines shared by window trigger contexts.

use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct ProcessingTimeTimerIndex {
    pub(super) timers_by_timestamp: BTreeMap<i64, usize>,
}

impl ProcessingTimeTimerIndex {
    pub(super) fn register(&mut self, timestamp: i64) {
        *self.timers_by_timestamp.entry(timestamp).or_default() += 1;
    }

    pub(super) fn delete(&mut self, timestamp: i64) {
        let Some(count) = self.timers_by_timestamp.get_mut(&timestamp) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            self.timers_by_timestamp.remove(&timestamp);
        }
    }

    pub(super) fn next_timestamp(&self) -> Option<i64> {
        self.timers_by_timestamp
            .first_key_value()
            .map(|(key, _)| *key)
    }
}


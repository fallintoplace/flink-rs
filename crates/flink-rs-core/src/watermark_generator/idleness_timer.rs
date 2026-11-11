// SPDX-License-Identifier: MIT OR Apache-2.0
//! Monotonic inactivity tracking for event-time watermark generators.

use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub(super) struct IdlenessTimer {
    idle_timeout: Duration,
    activity_count: u64,
    last_activity_count: u64,
    inactivity_start: Option<Instant>,
}

impl IdlenessTimer {
    pub(super) fn new(idle_timeout: Duration) -> Self {
        Self {
            idle_timeout,
            activity_count: 0,
            last_activity_count: 0,
            inactivity_start: None,
        }
    }

    pub(super) fn activity(&mut self) {
        self.activity_count = self.activity_count.wrapping_add(1);
    }

    pub(super) fn check_if_idle_at(&mut self, now: Instant) -> bool {
        if self.activity_count != self.last_activity_count {
            self.last_activity_count = self.activity_count;
            self.inactivity_start = None;
            return false;
        }

        let Some(inactivity_start) = self.inactivity_start else {
            self.inactivity_start = Some(now);
            return false;
        };

        now.saturating_duration_since(inactivity_start) > self.idle_timeout
    }
}


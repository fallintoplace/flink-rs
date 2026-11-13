// SPDX-License-Identifier: MIT OR Apache-2.0
//! Built-in window triggers with Flink-compatible state and purge behavior.

use flink_rs_core::Window;

use super::{TriggerContext, TriggerResult, WindowTrigger};

const COUNT_TRIGGER_STATE: &str = "__flink_rs_count_trigger.count";

/// Fires after `max_count` elements have arrived in one key and window.
///
/// A firing keeps the window contents. The count resets, so subsequent firings
/// happen after another `max_count` elements. Use [`PurgingTrigger`] to clear
/// the contents after each firing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CountTrigger {
    max_count: u64,
}

impl CountTrigger {
    /// Creates a trigger that fires after `max_count` elements.
    ///
    /// A count of zero fires on every element, matching Apache Flink's
    /// `CountTrigger` behavior.
    pub const fn of(max_count: u64) -> Self {
        Self { max_count }
    }

    /// Returns the configured number of elements between firings.
    pub const fn max_count(self) -> u64 {
        self.max_count
    }
}

impl<T, W: Window> WindowTrigger<T, W> for CountTrigger {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        let reached_limit = {
            let count = context
                .state::<u64>(COUNT_TRIGGER_STATE)
                .map_err(|error| error.to_string())?;
            *count = count.saturating_add(1);
            *count >= self.max_count
        };

        if reached_limit {
            context.remove_state::<u64>(COUNT_TRIGGER_STATE);
            Ok(TriggerResult::Fire)
        } else {
            Ok(TriggerResult::Continue)
        }
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(&self, _window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context
            .merge_state::<u64, _>(COUNT_TRIGGER_STATE, u64::saturating_add)
            .map_err(|error| error.to_string())
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn clear(&self, _window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context.remove_state::<u64>(COUNT_TRIGGER_STATE);
        Ok(())
    }
}

/// Turns each firing from a nested trigger into a firing that also purges.
///
/// The nested trigger controls its own state reset. Its `clear` callback is
/// forwarded when the window expires, while a purge clears only window
/// contents.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PurgingTrigger<G> {
    nested: G,
}

impl<G> PurgingTrigger<G> {
    /// Wraps a trigger so each firing also clears the window contents.
    pub const fn of(nested: G) -> Self {
        Self { nested }
    }

    /// Returns the wrapped trigger.
    pub const fn nested_trigger(&self) -> &G {
        &self.nested
    }
}

impl<T, W, G> WindowTrigger<T, W> for PurgingTrigger<G>
where
    W: Window,
    G: WindowTrigger<T, W>,
{
    fn requires_processing_time_updates(&self) -> bool {
        self.nested.requires_processing_time_updates()
    }

    fn on_element(
        &self,
        value: &T,
        timestamp: Option<i64>,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        self.nested
            .on_element(value, timestamp, window, context)
            .map(purging_result)
    }

    fn can_merge(&self) -> bool {
        self.nested.can_merge()
    }

    fn on_merge(&self, window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        self.nested.on_merge(window, context)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        self.nested
            .on_event_time(timestamp, window, context)
            .map(purging_result)
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        self.nested
            .on_processing_time(timestamp, window, context)
            .map(purging_result)
    }

    fn clear(&self, window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        self.nested.clear(window, context)
    }
}

fn purging_result(result: TriggerResult) -> TriggerResult {
    if result.should_fire() {
        TriggerResult::FireAndPurge
    } else {
        result
    }
}

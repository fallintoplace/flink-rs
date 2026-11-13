// SPDX-License-Identifier: MIT OR Apache-2.0
//! Built-in window triggers with Flink-compatible timer, merge, and purge behavior.

use std::{fmt, marker::PhantomData, time::Duration};

use flink_rs_core::Window;

use super::{TriggerContext, TriggerResult, WindowTrigger};

const COUNT_TRIGGER_STATE: &str = "__flink_rs_count_trigger.count";
const CONTINUOUS_EVENT_TIME_TRIGGER_STATE: &str =
    "__flink_rs_continuous_event_time_trigger.fire_time";
const CONTINUOUS_PROCESSING_TIME_TRIGGER_STATE: &str =
    "__flink_rs_continuous_processing_time_trigger.fire_time";
const DELTA_TRIGGER_STATE: &str = "__flink_rs_delta_trigger.last_firing_value";

/// A window trigger configuration is invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TriggerConfigurationError {
    /// The interval is shorter than one millisecond after conversion.
    InvalidInterval,
    /// The interval exceeds the supported millisecond range.
    IntervalOutOfRange {
        /// The requested interval after conversion to milliseconds.
        milliseconds: u128,
    },
}

impl fmt::Display for TriggerConfigurationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInterval => {
                write!(
                    formatter,
                    "trigger interval must be at least one millisecond"
                )
            }
            Self::IntervalOutOfRange { milliseconds } => write!(
                formatter,
                "trigger interval {milliseconds}ms exceeds the i64 time range"
            ),
        }
    }
}

impl std::error::Error for TriggerConfigurationError {}

fn interval_millis(interval: Duration) -> Result<i64, TriggerConfigurationError> {
    let milliseconds = interval.as_millis();
    if milliseconds == 0 {
        return Err(TriggerConfigurationError::InvalidInterval);
    }
    i64::try_from(milliseconds)
        .map_err(|_| TriggerConfigurationError::IntervalOutOfRange { milliseconds })
}

fn next_aligned_timestamp(timestamp: i64, interval: i64, window_max_timestamp: i64) -> i64 {
    timestamp
        .saturating_sub(timestamp % interval)
        .saturating_add(interval)
        .min(window_max_timestamp)
}

fn next_timestamp(timestamp: i64, interval: i64, window_max_timestamp: i64) -> i64 {
    timestamp.saturating_add(interval).min(window_max_timestamp)
}

fn merge_fire_times(left: Option<i64>, right: Option<i64>) -> Option<i64> {
    match (left, right) {
        (Some(left), Some(right)) => Some(left.min(right)),
        (Some(timestamp), None) | (None, Some(timestamp)) => Some(timestamp),
        (None, None) => None,
    }
}

/// Fires windows repeatedly at event-time interval boundaries.
///
/// The first timer is aligned to the event timestamp. Later timers use the
/// same interval, capped at the window's maximum timestamp so the window
/// still fires at its end. Event-time callbacks are driven by watermarks.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ContinuousEventTimeTrigger {
    interval: i64,
}

impl ContinuousEventTimeTrigger {
    /// Creates a trigger that fires every `interval` milliseconds.
    ///
    /// Sub-millisecond precision is truncated. Intervals below one millisecond
    /// and intervals outside the supported time range are rejected.
    pub fn of(interval: Duration) -> Result<Self, TriggerConfigurationError> {
        Ok(Self {
            interval: interval_millis(interval)?,
        })
    }

    /// Returns the configured interval in milliseconds.
    pub const fn interval_millis(self) -> i64 {
        self.interval
    }
}

impl<T, W: Window> WindowTrigger<T, W> for ContinuousEventTimeTrigger {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &T,
        timestamp: Option<i64>,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        if window.max_timestamp() <= context.current_watermark() {
            return Ok(TriggerResult::Fire);
        }

        context.register_event_time_timer(window.max_timestamp());
        let timestamp = timestamp.unwrap_or_else(|| context.current_watermark());
        let fire_timestamp =
            next_aligned_timestamp(timestamp, self.interval, window.max_timestamp());
        let should_register = {
            let next_fire_time = context
                .state::<Option<i64>>(CONTINUOUS_EVENT_TIME_TRIGGER_STATE)
                .map_err(|error| error.to_string())?;
            if next_fire_time.is_none() {
                *next_fire_time = Some(fire_timestamp);
                true
            } else {
                false
            }
        };
        if should_register {
            context.register_event_time_timer(fire_timestamp);
        }
        Ok(TriggerResult::Continue)
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(&self, window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context
            .merge_state::<Option<i64>, _>(CONTINUOUS_EVENT_TIME_TRIGGER_STATE, merge_fire_times)
            .map_err(|error| error.to_string())?;
        if let Some(timestamp) = *context
            .state::<Option<i64>>(CONTINUOUS_EVENT_TIME_TRIGGER_STATE)
            .map_err(|error| error.to_string())?
        {
            context.register_event_time_timer(timestamp.min(window.max_timestamp()));
        }
        Ok(())
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        if timestamp == window.max_timestamp() {
            return Ok(TriggerResult::Fire);
        }

        let is_interval_timer = *context
            .state::<Option<i64>>(CONTINUOUS_EVENT_TIME_TRIGGER_STATE)
            .map_err(|error| error.to_string())?
            == Some(timestamp);
        if !is_interval_timer {
            return Ok(TriggerResult::Continue);
        }

        context.remove_state::<Option<i64>>(CONTINUOUS_EVENT_TIME_TRIGGER_STATE);
        let next = next_timestamp(timestamp, self.interval, window.max_timestamp());
        *context
            .state::<Option<i64>>(CONTINUOUS_EVENT_TIME_TRIGGER_STATE)
            .map_err(|error| error.to_string())? = Some(next);
        context.register_event_time_timer(next);
        Ok(TriggerResult::Fire)
    }

    fn on_processing_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn clear(&self, _window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        if let Some(Some(timestamp)) =
            context.remove_state::<Option<i64>>(CONTINUOUS_EVENT_TIME_TRIGGER_STATE)
        {
            context.delete_event_time_timer(timestamp);
        }
        Ok(())
    }
}

/// Fires windows repeatedly at processing-time interval boundaries.
///
/// The first timer is aligned to the current processing time. Later timers
/// use the same interval, capped at the window's maximum timestamp.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ContinuousProcessingTimeTrigger {
    interval: i64,
}

impl ContinuousProcessingTimeTrigger {
    /// Creates a trigger that fires every `interval` milliseconds.
    ///
    /// Sub-millisecond precision is truncated. Intervals below one millisecond
    /// and intervals outside the supported time range are rejected.
    pub fn of(interval: Duration) -> Result<Self, TriggerConfigurationError> {
        Ok(Self {
            interval: interval_millis(interval)?,
        })
    }

    /// Returns the configured interval in milliseconds.
    pub const fn interval_millis(self) -> i64 {
        self.interval
    }
}

impl<T, W: Window> WindowTrigger<T, W> for ContinuousProcessingTimeTrigger {
    fn on_element(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        let timestamp = context.current_processing_time();
        let fire_timestamp =
            next_aligned_timestamp(timestamp, self.interval, window.max_timestamp());
        let should_register = {
            let next_fire_time = context
                .state::<Option<i64>>(CONTINUOUS_PROCESSING_TIME_TRIGGER_STATE)
                .map_err(|error| error.to_string())?;
            if next_fire_time.is_none() {
                *next_fire_time = Some(fire_timestamp);
                true
            } else {
                false
            }
        };
        if should_register {
            context.register_processing_time_timer(fire_timestamp);
        }
        Ok(TriggerResult::Continue)
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(&self, window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context
            .merge_state::<Option<i64>, _>(
                CONTINUOUS_PROCESSING_TIME_TRIGGER_STATE,
                merge_fire_times,
            )
            .map_err(|error| error.to_string())?;
        if let Some(timestamp) = *context
            .state::<Option<i64>>(CONTINUOUS_PROCESSING_TIME_TRIGGER_STATE)
            .map_err(|error| error.to_string())?
        {
            context.register_processing_time_timer(timestamp.min(window.max_timestamp()));
        }
        Ok(())
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        if timestamp == window.max_timestamp() {
            return Ok(TriggerResult::Fire);
        }

        let is_interval_timer = *context
            .state::<Option<i64>>(CONTINUOUS_PROCESSING_TIME_TRIGGER_STATE)
            .map_err(|error| error.to_string())?
            == Some(timestamp);
        if !is_interval_timer {
            return Ok(TriggerResult::Continue);
        }

        context.remove_state::<Option<i64>>(CONTINUOUS_PROCESSING_TIME_TRIGGER_STATE);
        let next = next_timestamp(timestamp, self.interval, window.max_timestamp());
        *context
            .state::<Option<i64>>(CONTINUOUS_PROCESSING_TIME_TRIGGER_STATE)
            .map_err(|error| error.to_string())? = Some(next);
        context.register_processing_time_timer(next);
        Ok(TriggerResult::Fire)
    }

    fn clear(&self, _window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        if let Some(Some(timestamp)) =
            context.remove_state::<Option<i64>>(CONTINUOUS_PROCESSING_TIME_TRIGGER_STATE)
        {
            context.delete_processing_time_timer(timestamp);
        }
        Ok(())
    }
}

/// Fires when a value moves far enough from the last value that fired.
///
/// The first value in each key and window becomes the baseline. Later values
/// fire when `delta_function(last_firing_value, current_value)` is greater than
/// `threshold`. The baseline changes only after a firing. This trigger does
/// not support merging windows.
pub struct DeltaTrigger<T, F> {
    threshold: f64,
    delta_function: F,
    _value: PhantomData<fn(T)>,
}

impl<T, F> DeltaTrigger<T, F>
where
    F: Fn(&T, &T) -> f64 + Send + Sync + 'static,
{
    /// Creates a trigger from a threshold and a delta function.
    pub fn of(threshold: f64, delta_function: F) -> Self {
        Self {
            threshold,
            delta_function,
            _value: PhantomData,
        }
    }

    /// Returns the configured firing threshold.
    pub const fn threshold(&self) -> f64 {
        self.threshold
    }
}

impl<T, F, W: Window> WindowTrigger<T, W> for DeltaTrigger<T, F>
where
    T: Clone + Send + Sync + 'static,
    F: Fn(&T, &T) -> f64 + Send + Sync + 'static,
{
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        value: &T,
        _timestamp: Option<i64>,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        let should_fire = {
            let last_firing_value = context
                .state::<Option<T>>(DELTA_TRIGGER_STATE)
                .map_err(|error| error.to_string())?;
            match last_firing_value.as_ref() {
                Some(previous) if (self.delta_function)(previous, value) > self.threshold => {
                    *last_firing_value = Some(value.clone());
                    true
                }
                Some(_) => false,
                None => {
                    *last_firing_value = Some(value.clone());
                    false
                }
            }
        };
        Ok(if should_fire {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn on_processing_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn clear(&self, _window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context.remove_state::<Option<T>>(DELTA_TRIGGER_STATE);
        Ok(())
    }
}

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

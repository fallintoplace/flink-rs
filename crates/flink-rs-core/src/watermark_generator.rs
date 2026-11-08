// SPDX-License-Identifier: MIT OR Apache-2.0
//! Periodic event-time watermark generators.

use std::error::Error;
use std::fmt;
use std::marker::PhantomData;
use std::time::Duration;

use crate::Watermark;

/// Receives watermark and activity signals from a [`WatermarkGenerator`].
pub trait WatermarkGeneratorOutput {
    /// Emits a watermark for downstream event-time operators.
    fn emit_watermark(&mut self, watermark: Watermark);

    /// Marks the output temporarily idle.
    fn mark_idle(&mut self);

    /// Marks the output active again.
    fn mark_active(&mut self);
}

/// Generates watermarks from individual records or on periodic callbacks.
pub trait WatermarkGenerator<T> {
    /// Observes one event and its assigned event-time timestamp.
    fn on_event(
        &mut self,
        event: &T,
        event_timestamp: i64,
        output: &mut dyn WatermarkGeneratorOutput,
    );

    /// Emits a watermark when the source's periodic timer fires.
    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkGeneratorOutput);
}

/// Errors raised while configuring a watermark generator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WatermarkGeneratorError {
    /// The duration cannot be represented as an `i64` number of milliseconds.
    OutOfOrdernessTooLarge {
        /// The truncated duration in milliseconds.
        milliseconds: u128,
    },
}

impl fmt::Display for WatermarkGeneratorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::OutOfOrdernessTooLarge { milliseconds } => write!(
                formatter,
                "out-of-orderness duration of {milliseconds} ms exceeds i64::MAX"
            ),
        }
    }
}

impl Error for WatermarkGeneratorError {}

/// Periodically emits watermarks for streams with bounded out-of-order events.
///
/// If the greatest timestamp seen is `T` and the configured bound is `B`, the
/// emitted watermark is `T - B - 1`. The extra millisecond preserves Flink's
/// inclusive event-time boundary behavior.
#[derive(Clone, Debug)]
pub struct BoundedOutOfOrdernessWatermarks<T> {
    max_timestamp: i64,
    out_of_orderness_millis: i64,
    event_type: PhantomData<fn(&T)>,
}

impl<T> BoundedOutOfOrdernessWatermarks<T> {
    /// Creates a generator with the given maximum out-of-orderness.
    ///
    /// Sub-millisecond durations are truncated to milliseconds, matching
    /// Flink's `Duration.toMillis()` behavior.
    pub fn new(max_out_of_orderness: Duration) -> Result<Self, WatermarkGeneratorError> {
        let milliseconds = max_out_of_orderness.as_millis();
        let out_of_orderness_millis = i64::try_from(milliseconds)
            .map_err(|_| WatermarkGeneratorError::OutOfOrdernessTooLarge { milliseconds })?;

        // This initialization makes the first periodic watermark exactly MIN.
        let max_timestamp = i64::MIN + out_of_orderness_millis + 1;

        Ok(Self {
            max_timestamp,
            out_of_orderness_millis,
            event_type: PhantomData,
        })
    }

    /// Returns the current timestamp high-water mark.
    ///
    /// Before the first event, this is initialized so that periodic emission
    /// produces [`Watermark::MIN`].
    pub const fn max_timestamp(&self) -> i64 {
        self.max_timestamp
    }

    /// Returns the out-of-orderness bound in milliseconds.
    pub const fn out_of_orderness_millis(&self) -> i64 {
        self.out_of_orderness_millis
    }
}

impl<T> WatermarkGenerator<T> for BoundedOutOfOrdernessWatermarks<T> {
    fn on_event(
        &mut self,
        _event: &T,
        event_timestamp: i64,
        _output: &mut dyn WatermarkGeneratorOutput,
    ) {
        self.max_timestamp = self.max_timestamp.max(event_timestamp);
    }

    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkGeneratorOutput) {
        // The constructor and event-time domain keep this expression inside i64 bounds.
        output.emit_watermark(Watermark::new(
            self.max_timestamp - self.out_of_orderness_millis - 1,
        ));
    }
}

/// Periodically emits watermarks for strictly ascending event timestamps.
#[derive(Clone, Debug)]
pub struct AscendingTimestampsWatermarks<T> {
    inner: BoundedOutOfOrdernessWatermarks<T>,
}

impl<T> AscendingTimestampsWatermarks<T> {
    /// Creates a generator with a zero-millisecond out-of-orderness bound.
    pub fn new() -> Self {
        Self {
            inner: BoundedOutOfOrdernessWatermarks::new(Duration::ZERO)
                .expect("zero duration is always representable"),
        }
    }
}

impl<T> Default for AscendingTimestampsWatermarks<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> WatermarkGenerator<T> for AscendingTimestampsWatermarks<T> {
    fn on_event(
        &mut self,
        event: &T,
        event_timestamp: i64,
        output: &mut dyn WatermarkGeneratorOutput,
    ) {
        self.inner.on_event(event, event_timestamp, output);
    }

    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkGeneratorOutput) {
        self.inner.on_periodic_emit(output);
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Periodic event-time watermark generators.

use std::error::Error;
use std::fmt;
use std::marker::PhantomData;
use std::time::{Duration, Instant};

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
    /// The configured idle timeout is zero.
    InvalidIdleTimeout,
    /// The duration cannot be represented as an `i64` number of milliseconds.
    OutOfOrdernessTooLarge {
        /// The truncated duration in milliseconds.
        milliseconds: u128,
    },
}

impl fmt::Display for WatermarkGeneratorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidIdleTimeout => write!(formatter, "idle timeout must be greater than zero"),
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

/// Adds inactivity detection to another watermark generator.
///
/// Periodic checks mark the output idle after no events arrive for longer than
/// the configured timeout, and suppress the wrapped generator while idle. The
/// first event and the first event after idleness mark the output active again.
#[derive(Clone, Debug)]
pub struct WatermarksWithIdleness<G, C = fn() -> Instant> {
    inner: G,
    clock: C,
    idleness_timer: IdlenessTimer,
    is_idle_now: bool,
    is_activity_reported: bool,
}

impl<G> WatermarksWithIdleness<G, fn() -> Instant> {
    /// Wraps a generator with a positive idle timeout.
    pub fn new(inner: G, idle_timeout: Duration) -> Result<Self, WatermarkGeneratorError> {
        Self::with_clock(inner, idle_timeout, Instant::now)
    }
}

impl<G, C> WatermarksWithIdleness<G, C>
where
    C: Fn() -> Instant,
{
    /// Wraps a generator with a positive idle timeout and a monotonic clock.
    ///
    /// A custom clock can exclude time spent blocked from the inactivity
    /// timeout. It must return instants from one monotonic timeline.
    pub fn with_clock(
        inner: G,
        idle_timeout: Duration,
        clock: C,
    ) -> Result<Self, WatermarkGeneratorError> {
        if idle_timeout.is_zero() {
            return Err(WatermarkGeneratorError::InvalidIdleTimeout);
        }

        Ok(Self {
            inner,
            clock,
            idleness_timer: IdlenessTimer::new(idle_timeout),
            is_idle_now: false,
            is_activity_reported: false,
        })
    }
}

impl<G, C> WatermarksWithIdleness<G, C>
where
    C: Fn() -> Instant,
{
    fn on_periodic_emit_at<T>(&mut self, output: &mut dyn WatermarkGeneratorOutput, now: Instant)
    where
        G: WatermarkGenerator<T>,
    {
        if self.idleness_timer.check_if_idle_at(now) {
            self.mark_idle_once(output);
        } else {
            self.inner.on_periodic_emit(output);
        }
    }

    fn mark_idle_once(&mut self, output: &mut dyn WatermarkGeneratorOutput) {
        if !self.is_idle_now {
            output.mark_idle();
            self.is_idle_now = true;
        }
    }

    fn mark_active_once(&mut self, output: &mut dyn WatermarkGeneratorOutput) {
        if self.is_idle_now || !self.is_activity_reported {
            output.mark_active();
            self.is_idle_now = false;
            self.is_activity_reported = true;
        }
    }
}

impl<T, G, C> WatermarkGenerator<T> for WatermarksWithIdleness<G, C>
where
    G: WatermarkGenerator<T>,
    C: Fn() -> Instant,
{
    fn on_event(
        &mut self,
        event: &T,
        event_timestamp: i64,
        output: &mut dyn WatermarkGeneratorOutput,
    ) {
        self.inner.on_event(event, event_timestamp, output);
        self.idleness_timer.activity();

        self.mark_active_once(output);
    }

    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkGeneratorOutput) {
        self.on_periodic_emit_at::<T>(output, (self.clock)());
    }
}

#[derive(Clone, Debug)]
struct IdlenessTimer {
    idle_timeout: Duration,
    activity_count: u64,
    last_activity_count: u64,
    inactivity_start: Option<Instant>,
}

impl IdlenessTimer {
    fn new(idle_timeout: Duration) -> Self {
        Self {
            idle_timeout,
            activity_count: 0,
            last_activity_count: 0,
            inactivity_start: None,
        }
    }

    fn activity(&mut self) {
        self.activity_count = self.activity_count.wrapping_add(1);
    }

    fn check_if_idle_at(&mut self, now: Instant) -> bool {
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

#[cfg(test)]
mod idleness_tests {
    use super::{
        AscendingTimestampsWatermarks, WatermarkGenerator, WatermarkGeneratorError,
        WatermarkGeneratorOutput, WatermarksWithIdleness,
    };
    use crate::{StreamElement, Watermark};
    use std::cell::Cell;
    use std::rc::Rc;
    use std::time::{Duration, Instant};

    #[derive(Default)]
    struct Collector(Vec<StreamElement<()>>);

    impl WatermarkGeneratorOutput for Collector {
        fn emit_watermark(&mut self, watermark: Watermark) {
            self.0.push(StreamElement::Watermark(watermark));
        }

        fn mark_idle(&mut self) {
            self.0
                .push(StreamElement::WatermarkStatus(crate::WatermarkStatus::Idle));
        }

        fn mark_active(&mut self) {
            self.0.push(StreamElement::WatermarkStatus(
                crate::WatermarkStatus::Active,
            ));
        }
    }

    #[test]
    fn rejects_zero_idle_timeout() {
        assert!(matches!(
            WatermarksWithIdleness::new(AscendingTimestampsWatermarks::<()>::new(), Duration::ZERO),
            Err(WatermarkGeneratorError::InvalidIdleTimeout)
        ));
    }

    #[test]
    fn marks_idle_only_after_timeout_and_resumes_on_the_first_event() {
        let timeout = Duration::from_millis(10);
        let start = Instant::now();
        let clock = Rc::new(Cell::new(start));
        let generator_clock = Rc::clone(&clock);
        let mut generator = WatermarksWithIdleness::with_clock(
            AscendingTimestampsWatermarks::<()>::new(),
            timeout,
            move || generator_clock.get(),
        )
        .unwrap();
        let mut output = Collector::default();

        generator.on_event(&(), 7, &mut output);
        generator.on_periodic_emit(&mut output);
        clock.set(start + Duration::from_millis(1));
        generator.on_periodic_emit(&mut output);
        clock.set(start + timeout + Duration::from_millis(1));
        generator.on_periodic_emit(&mut output);
        assert_eq!(output.0.len(), 4);
        assert_eq!(
            output.0[0],
            StreamElement::WatermarkStatus(crate::WatermarkStatus::Active)
        );
        assert_eq!(output.0[1], StreamElement::Watermark(Watermark::new(6)));
        assert_eq!(output.0[2], StreamElement::Watermark(Watermark::new(6)));
        assert_eq!(output.0[3], StreamElement::Watermark(Watermark::new(6)));

        clock.set(start + timeout + Duration::from_millis(1) + Duration::from_nanos(1));
        generator.on_periodic_emit(&mut output);
        assert_eq!(
            output.0[4],
            StreamElement::WatermarkStatus(crate::WatermarkStatus::Idle)
        );
        clock.set(start + timeout * 2);
        generator.on_periodic_emit(&mut output);
        assert_eq!(output.0.len(), 5);

        generator.on_event(&(), 10, &mut output);
        assert_eq!(
            output.0[5],
            StreamElement::WatermarkStatus(crate::WatermarkStatus::Active)
        );

        clock.set(start + timeout * 3);
        generator.on_periodic_emit(&mut output);
        assert_eq!(output.0[6], StreamElement::Watermark(Watermark::new(9)));
        assert_eq!(output.0.len(), 7);
    }

    #[test]
    fn first_event_reports_activity_before_any_idle_check() {
        let mut generator = WatermarksWithIdleness::new(
            AscendingTimestampsWatermarks::<()>::new(),
            Duration::from_secs(1),
        )
        .unwrap();
        let mut output = Collector::default();

        generator.on_event(&(), 42, &mut output);

        assert_eq!(
            output.0,
            vec![StreamElement::WatermarkStatus(
                crate::WatermarkStatus::Active
            )]
        );
    }
}

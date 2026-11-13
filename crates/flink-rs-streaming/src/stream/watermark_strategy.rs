// SPDX-License-Identifier: MIT OR Apache-2.0
//! Bundle event timestamp assignment and watermark generation.

use std::sync::Arc;
use std::time::{Duration, Instant};

use flink_rs_core::{
    AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, WatermarkGenerator,
    WatermarkGeneratorError, WatermarkGeneratorOutput, WatermarksWithIdleness,
};

use super::{DataStream, StreamBuildError};

type TimestampAssigner<T> = Arc<dyn Fn(&T) -> i64 + Send + Sync>;
type GeneratorFactory<T> = Arc<dyn Fn() -> ErasedWatermarkGenerator<T> + Send + Sync>;

/// Bundles a record timestamp assigner and a watermark generator for a stream.
///
/// Without a timestamp assigner, the strategy uses timestamps already on the
/// input records. Each execution creates a fresh watermark generator.
pub struct WatermarkStrategy<T> {
    timestamp_assigner: Option<TimestampAssigner<T>>,
    interval: Duration,
    generator_factory: GeneratorFactory<T>,
}

impl<T> Clone for WatermarkStrategy<T> {
    fn clone(&self) -> Self {
        Self {
            timestamp_assigner: self.timestamp_assigner.clone(),
            interval: self.interval,
            generator_factory: Arc::clone(&self.generator_factory),
        }
    }
}

impl<T: 'static> WatermarkStrategy<T> {
    /// Creates a strategy from a custom watermark generator factory.
    ///
    /// `interval` is checked when the strategy is applied to a stream.
    pub fn for_generator<Factory, Generator>(interval: Duration, factory: Factory) -> Self
    where
        Factory: Fn() -> Generator + Send + Sync + 'static,
        Generator: WatermarkGenerator<T> + Send + 'static,
    {
        Self {
            timestamp_assigner: None,
            interval,
            generator_factory: Arc::new(move || ErasedWatermarkGenerator::new(Box::new(factory()))),
        }
    }

    /// Creates a strategy for monotonously increasing event timestamps.
    pub fn for_monotonous_timestamps(interval: Duration) -> Self {
        Self::for_generator(interval, AscendingTimestampsWatermarks::<T>::new)
    }

    /// Creates a strategy for events with a configured out-of-orderness bound.
    ///
    /// Returns an error if `max_out_of_orderness` cannot be represented in
    /// milliseconds by the watermark generator.
    pub fn for_bounded_out_of_orderness(
        max_out_of_orderness: Duration,
        interval: Duration,
    ) -> Result<Self, WatermarkGeneratorError> {
        BoundedOutOfOrdernessWatermarks::<T>::new(max_out_of_orderness)?;
        Ok(Self::for_generator(interval, move || {
            BoundedOutOfOrdernessWatermarks::<T>::new(max_out_of_orderness)
                .expect("out-of-orderness duration was validated when the strategy was created")
        }))
    }

    /// Assigns timestamps from each value, replacing any timestamp on its record.
    pub fn with_timestamp_assigner<Assigner>(mut self, assigner: Assigner) -> Self
    where
        Assigner: Fn(&T) -> i64 + Send + Sync + 'static,
    {
        self.timestamp_assigner = Some(Arc::new(assigner));
        self
    }

    /// Marks this strategy's input idle after it receives no records for a while.
    ///
    /// The timeout must be greater than zero.
    pub fn with_idleness(self, idle_timeout: Duration) -> Result<Self, WatermarkGeneratorError> {
        self.with_idleness_and_clock(idle_timeout, Instant::now)
    }

    fn with_idleness_and_clock<Clock>(
        mut self,
        idle_timeout: Duration,
        clock: Clock,
    ) -> Result<Self, WatermarkGeneratorError>
    where
        Clock: Fn() -> Instant + Send + Sync + 'static,
    {
        if idle_timeout.is_zero() {
            return Err(WatermarkGeneratorError::InvalidIdleTimeout);
        }

        let generator_factory = Arc::clone(&self.generator_factory);
        let clock = Arc::new(clock);
        self.generator_factory = Arc::new(move || {
            let generator = generator_factory();
            let clock = Arc::clone(&clock);
            ErasedWatermarkGenerator::new(Box::new(
                WatermarksWithIdleness::with_clock(generator, idle_timeout, move || clock())
                    .expect("idle timeout was validated when the strategy was created"),
            ))
        });
        Ok(self)
    }
}

struct ErasedWatermarkGenerator<T> {
    inner: Box<dyn WatermarkGenerator<T> + Send>,
}

impl<T> ErasedWatermarkGenerator<T> {
    fn new(inner: Box<dyn WatermarkGenerator<T> + Send>) -> Self {
        Self { inner }
    }
}

impl<T> WatermarkGenerator<T> for ErasedWatermarkGenerator<T> {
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

impl<T> DataStream<T>
where
    T: Send + Sync + 'static,
{
    /// Applies a timestamp and watermark strategy to this stream.
    ///
    /// A configured assigner replaces record timestamps. Without one, records
    /// must already have timestamps. The interval must be at least one
    /// millisecond.
    pub fn with_watermark_strategy(
        &self,
        strategy: WatermarkStrategy<T>,
    ) -> Result<DataStream<T>, StreamBuildError> {
        let generator_factory = Arc::clone(&strategy.generator_factory);
        if let Some(timestamp_assigner) = strategy.timestamp_assigner {
            self.assign_timestamps_and_watermarks(
                move |value| timestamp_assigner(value),
                strategy.interval,
                move || generator_factory(),
            )
        } else {
            self.with_watermark_generator(strategy.interval, move || generator_factory())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flink_rs_core::WatermarkStatus;
    use std::sync::Mutex;

    #[derive(Default)]
    struct StatusCollector(Vec<WatermarkStatus>);

    impl WatermarkGeneratorOutput for StatusCollector {
        fn emit_watermark(&mut self, _watermark: flink_rs_core::Watermark) {}

        fn mark_idle(&mut self) {
            self.0.push(WatermarkStatus::Idle);
        }

        fn mark_active(&mut self) {
            self.0.push(WatermarkStatus::Active);
        }
    }

    struct NoopWatermarks;

    impl<T> WatermarkGenerator<T> for NoopWatermarks {
        fn on_event(
            &mut self,
            _event: &T,
            _event_timestamp: i64,
            _output: &mut dyn WatermarkGeneratorOutput,
        ) {
        }

        fn on_periodic_emit(&mut self, _output: &mut dyn WatermarkGeneratorOutput) {}
    }

    #[test]
    fn idleness_builder_wraps_generators_with_active_idle_transitions() {
        let now = Arc::new(Mutex::new(Instant::now()));
        let clock = Arc::clone(&now);
        let strategy =
            WatermarkStrategy::<i32>::for_generator(Duration::from_millis(10), || NoopWatermarks)
                .with_idleness_and_clock(Duration::from_secs(1), move || *clock.lock().unwrap())
                .unwrap();
        let mut generator = (strategy.generator_factory)();
        let mut output = StatusCollector::default();

        generator.on_event(&1, 1, &mut output);
        generator.on_periodic_emit(&mut output);
        *now.lock().unwrap() += Duration::from_secs(2);
        generator.on_periodic_emit(&mut output);
        *now.lock().unwrap() += Duration::from_secs(2);
        generator.on_periodic_emit(&mut output);
        generator.on_event(&2, 2, &mut output);

        assert_eq!(
            output.0,
            vec![
                WatermarkStatus::Active,
                WatermarkStatus::Idle,
                WatermarkStatus::Active
            ]
        );
    }
}

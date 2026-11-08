// SPDX-License-Identifier: MIT OR Apache-2.0
use std::time::Duration;

use flink_rs_core::{
    AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, Watermark, WatermarkGenerator,
    WatermarkGeneratorError, WatermarkGeneratorOutput,
};

#[derive(Default)]
struct Collector(Vec<Watermark>);

impl WatermarkGeneratorOutput for Collector {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.0.push(watermark);
    }

    fn mark_idle(&mut self) {}

    fn mark_active(&mut self) {}
}

#[test]
fn bounded_generator_emits_minimum_watermark_before_events() {
    let mut generator =
        BoundedOutOfOrdernessWatermarks::<i32>::new(Duration::from_millis(10)).unwrap();
    let mut output = Collector::default();

    generator.on_periodic_emit(&mut output);

    assert_eq!(output.0, vec![Watermark::MIN]);
}

#[test]
fn bounded_generator_subtracts_the_bound_and_one_millisecond() {
    let mut generator = BoundedOutOfOrdernessWatermarks::new(Duration::from_millis(10)).unwrap();
    let mut output = Collector::default();

    generator.on_event(&"event", 1_337, &mut output);
    assert!(output.0.is_empty());
    generator.on_periodic_emit(&mut output);

    assert_eq!(output.0, vec![Watermark::new(1_326)]);
}

#[test]
fn bounded_generator_tracks_the_maximum_of_out_of_order_events() {
    let mut generator = BoundedOutOfOrdernessWatermarks::new(Duration::from_millis(10)).unwrap();
    let mut output = Collector::default();

    for timestamp in [12_345, 12_300, 12_340, 12_280] {
        generator.on_event(&(), timestamp, &mut output);
    }
    generator.on_periodic_emit(&mut output);

    assert_eq!(generator.max_timestamp(), 12_345);
    assert_eq!(output.0, vec![Watermark::new(12_334)]);
}

#[test]
fn bounded_generator_repeats_the_same_watermark_without_new_events() {
    let mut generator = BoundedOutOfOrdernessWatermarks::new(Duration::from_millis(10)).unwrap();
    let mut output = Collector::default();

    generator.on_event(&(), 723_456, &mut output);
    generator.on_periodic_emit(&mut output);
    generator.on_periodic_emit(&mut output);

    assert_eq!(
        output.0,
        vec![Watermark::new(723_445), Watermark::new(723_445)]
    );
}

#[test]
fn sub_millisecond_bounds_truncate_to_zero_milliseconds() {
    let generator =
        BoundedOutOfOrdernessWatermarks::<()>::new(Duration::from_nanos(999_999)).unwrap();
    assert_eq!(generator.out_of_orderness_millis(), 0);
}

#[test]
fn bounded_generator_handles_extreme_timestamps_without_overflow() {
    let mut generator =
        BoundedOutOfOrdernessWatermarks::<()>::new(Duration::from_millis(10)).unwrap();
    let mut output = Collector::default();

    generator.on_event(&(), i64::MIN, &mut output);
    generator.on_periodic_emit(&mut output);
    generator.on_event(&(), i64::MAX, &mut output);
    generator.on_periodic_emit(&mut output);

    assert_eq!(
        output.0,
        vec![Watermark::MIN, Watermark::new(i64::MAX - 11)]
    );
}

#[test]
fn maximum_representable_bound_keeps_the_first_watermark_at_minimum() {
    let mut generator =
        BoundedOutOfOrdernessWatermarks::<()>::new(Duration::from_millis(i64::MAX as u64)).unwrap();
    let mut output = Collector::default();

    generator.on_periodic_emit(&mut output);
    generator.on_event(&(), i64::MAX, &mut output);
    generator.on_periodic_emit(&mut output);

    assert_eq!(output.0, vec![Watermark::MIN, Watermark::new(-1)]);
}

#[test]
fn generator_rejects_bounds_that_do_not_fit_event_time_milliseconds() {
    let too_large = Duration::from_millis(i64::MAX as u64 + 1);
    assert_eq!(
        BoundedOutOfOrdernessWatermarks::<()>::new(too_large).unwrap_err(),
        WatermarkGeneratorError::OutOfOrdernessTooLarge {
            milliseconds: i64::MAX as u128 + 1,
        }
    );
}

#[test]
fn ascending_generator_uses_zero_bound_and_keeps_maximum_timestamp() {
    let mut generator = AscendingTimestampsWatermarks::<i32>::new();
    let mut output = Collector::default();

    generator.on_event(&1, 1_337, &mut output);
    generator.on_event(&2, 1_200, &mut output);
    generator.on_periodic_emit(&mut output);

    assert_eq!(output.0, vec![Watermark::new(1_336)]);
}

#[test]
fn ascending_generator_default_starts_at_minimum_watermark() {
    let mut generator = AscendingTimestampsWatermarks::<()>::default();
    let mut output = Collector::default();

    generator.on_periodic_emit(&mut output);

    assert_eq!(output.0, vec![Watermark::MIN]);
}

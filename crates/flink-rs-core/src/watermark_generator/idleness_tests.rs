// SPDX-License-Identifier: MIT OR Apache-2.0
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

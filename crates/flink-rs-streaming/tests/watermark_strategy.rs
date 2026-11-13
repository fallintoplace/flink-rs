// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, OutputTag, StreamRecord, TumblingEventTimeWindows,
    Watermark, WatermarkGenerator, WatermarkGeneratorError, WatermarkGeneratorOutput,
    WatermarkStrategy,
};

#[derive(Default)]
struct EventTimestampWatermarks {
    emitted: bool,
}

impl<T> WatermarkGenerator<T> for EventTimestampWatermarks {
    fn on_event(
        &mut self,
        _event: &T,
        event_timestamp: i64,
        output: &mut dyn WatermarkGeneratorOutput,
    ) {
        if !self.emitted {
            output.emit_watermark(Watermark::new(event_timestamp));
            self.emitted = true;
        }
    }

    fn on_periodic_emit(&mut self, _output: &mut dyn WatermarkGeneratorOutput) {}
}

#[test]
fn strategy_overwrites_record_timestamps_and_uses_a_fresh_generator_per_execution() {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<(char, i32)>::new("late");
    let main = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 1_i32), 2),
            StreamRecord::with_timestamp(('a', 2_i32), 3),
        ])
        .with_watermark_strategy(
            WatermarkStrategy::<(char, i32)>::for_generator(
                Duration::from_millis(10),
                EventTimestampWatermarks::default,
            )
            .with_timestamp_assigner(|_| 9),
        )
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let main_output = main.collect_records();
    let late_output = main.get_side_output(&late_tag).collect_records();

    for _ in 0..2 {
        environment.execute().unwrap();

        assert_eq!(
            main_output.values().unwrap(),
            vec![StreamRecord::with_timestamp(('a', 1_i32), 9)]
        );
        assert_eq!(
            late_output.values().unwrap(),
            vec![StreamRecord::with_timestamp(('a', 2_i32), 9)]
        );
    }
}

#[test]
fn bounded_strategy_uses_existing_timestamps_and_applies_its_lateness_bound() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.fetch_add(10, Ordering::SeqCst)
    });
    let strategy = WatermarkStrategy::<(char, i32)>::for_bounded_out_of_orderness(
        Duration::from_millis(2),
        Duration::from_millis(10),
    )
    .unwrap()
    .with_idleness(Duration::from_secs(60))
    .unwrap();
    let late_tag = OutputTag::<(char, i32)>::new("late");
    let main = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 1_i32), 9),
            StreamRecord::with_timestamp(('a', 2_i32), 10),
            StreamRecord::with_timestamp(('a', 3_i32), 8),
        ])
        .with_watermark_strategy(strategy)
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let main_output = main.collect_records();
    let late_output = main.get_side_output(&late_tag).collect_records();

    environment.execute().unwrap();

    let mut results = main_output.values().unwrap();
    results.sort_by_key(|record| record.timestamp().unwrap());
    assert_eq!(
        results,
        vec![
            StreamRecord::with_timestamp(('a', 4_i32), 9),
            StreamRecord::with_timestamp(('a', 2_i32), 19),
        ]
    );
    assert!(late_output.values().unwrap().is_empty());
}

#[test]
fn ascending_strategy_emits_progress_from_existing_timestamps() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.fetch_add(10, Ordering::SeqCst)
    });
    let late_tag = OutputTag::<(char, i32)>::new("late");
    let main = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 1_i32), 9),
            StreamRecord::with_timestamp(('a', 2_i32), 10),
            StreamRecord::with_timestamp(('a', 3_i32), 8),
        ])
        .with_watermark_strategy(WatermarkStrategy::<(char, i32)>::for_monotonous_timestamps(
            Duration::from_millis(10),
        ))
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let main_output = main.collect_records();
    let late_output = main.get_side_output(&late_tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main_output.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 1_i32), 9),
            StreamRecord::with_timestamp(('a', 2_i32), 19),
        ]
    );
    assert_eq!(
        late_output.values().unwrap(),
        vec![StreamRecord::with_timestamp(('a', 3_i32), 8)]
    );
}

#[test]
fn strategy_requires_input_timestamps_when_no_assigner_is_set() {
    let environment = ExecutionEnvironment::new();
    let _output = environment
        .from_collection([1_i32])
        .with_watermark_strategy(WatermarkStrategy::<i32>::for_monotonous_timestamps(
            Duration::from_millis(10),
        ))
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            operator,
            record_index: Some(0),
            message,
            ..
        }) if operator == "WatermarkGenerator"
            && message == "watermark generation requires a record timestamp"
    ));
}

#[test]
fn strategy_rejects_invalid_generator_settings_and_intervals() {
    assert!(matches!(
        WatermarkStrategy::<i32>::for_bounded_out_of_orderness(
            Duration::from_millis(u64::MAX),
            Duration::from_millis(10),
        ),
        Err(WatermarkGeneratorError::OutOfOrdernessTooLarge { milliseconds })
            if milliseconds > i64::MAX as u128
    ));
    assert!(matches!(
        WatermarkStrategy::<i32>::for_monotonous_timestamps(Duration::from_millis(10))
            .with_idleness(Duration::ZERO),
        Err(WatermarkGeneratorError::InvalidIdleTimeout)
    ));

    let environment = ExecutionEnvironment::new();
    let source = environment.from_collection([1_i32]);
    assert!(matches!(
        source.with_watermark_strategy(WatermarkStrategy::<i32>::for_monotonous_timestamps(
            Duration::ZERO,
        )),
        Err(flink_rs_streaming::StreamBuildError::InvalidWatermarkInterval { milliseconds: 0 })
    ));
    assert!(matches!(
        source.with_watermark_strategy(WatermarkStrategy::<i32>::for_monotonous_timestamps(
            Duration::from_nanos(999_999),
        )),
        Err(flink_rs_streaming::StreamBuildError::InvalidWatermarkInterval { milliseconds: 0 })
    ));
}

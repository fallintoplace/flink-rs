// SPDX-License-Identifier: MIT OR Apache-2.0
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

use flink_rs_streaming::{
    BoundedOutOfOrdernessWatermarks, ExecutionEnvironment, ExecutionError, OutputTag,
    PollingSource, PollingSourcePoll, StreamElement, StreamRecord, TumblingEventTimeWindows,
    Watermark, WatermarkGenerator, WatermarkGeneratorOutput, WatermarksWithIdleness,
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
fn event_watermarks_are_emitted_after_the_record_that_created_them() {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<(char, i32)>::new("late");
    let main = environment
        .from_collection([('a', 1_i32), ('a', 2_i32)])
        .assign_timestamps_and_watermarks(
            |_| 9,
            Duration::from_millis(10),
            EventTimestampWatermarks::default,
        )
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let main_output = main.collect_records();
    let late = main.get_side_output(&late_tag).collect_records();

    for _ in 0..2 {
        environment.execute().unwrap();

        assert_eq!(
            main_output.values().unwrap(),
            vec![StreamRecord::with_timestamp(('a', 1_i32), 9)]
        );
        assert_eq!(
            late.values().unwrap(),
            vec![StreamRecord::with_timestamp(('a', 2_i32), 9)]
        );
    }
}

#[derive(Default)]
struct PeriodicLastTimestamp {
    last_timestamp: Option<i64>,
}

impl<T> WatermarkGenerator<T> for PeriodicLastTimestamp {
    fn on_event(
        &mut self,
        _event: &T,
        event_timestamp: i64,
        _output: &mut dyn WatermarkGeneratorOutput,
    ) {
        self.last_timestamp = Some(event_timestamp);
    }

    fn on_periodic_emit(&mut self, output: &mut dyn WatermarkGeneratorOutput) {
        if let Some(timestamp) = self.last_timestamp {
            output.emit_watermark(Watermark::new(timestamp));
        }
    }
}

enum PollItem<T> {
    Event(StreamElement<T>),
    Pending,
}

struct ScheduledEvents<T> {
    events: VecDeque<PollItem<T>>,
    clock: Arc<AtomicI64>,
    idle_clock: Option<Arc<Mutex<Instant>>>,
}

impl<T: Send + Sync + 'static> PollingSource<T> for ScheduledEvents<T> {
    fn poll_next(&mut self, max_wait: Option<Duration>) -> Result<PollingSourcePoll<T>, String> {
        match self.events.pop_front() {
            Some(PollItem::Event(event)) => Ok(PollingSourcePoll::Event(event)),
            Some(PollItem::Pending) => {
                let wait = max_wait.ok_or_else(|| "expected a timer wait".to_owned())?;
                let wait_millis =
                    i64::try_from(wait.as_millis()).map_err(|error| error.to_string())?;
                self.clock.fetch_add(wait_millis, Ordering::SeqCst);
                if !wait.is_zero() {
                    if let Some(clock) = &self.idle_clock {
                        let mut now = clock.lock().map_err(|error| error.to_string())?;
                        *now += Duration::from_secs(1);
                    }
                }
                Ok(PollingSourcePoll::Pending)
            }
            None => Ok(PollingSourcePoll::Finished),
        }
    }
}

#[test]
fn bounded_out_of_orderness_emits_during_polling_waits_and_routes_late_records() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::SeqCst)
    });
    let source_clock = Arc::clone(&clock);
    let source = environment.from_polling_source(move || ScheduledEvents {
        events: VecDeque::from([
            PollItem::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('a', 1_i32),
                120,
            ))),
            PollItem::Pending,
            PollItem::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('a', 2_i32),
                115,
            ))),
        ]),
        clock: Arc::clone(&source_clock),
        idle_clock: None,
    });
    let late_tag = OutputTag::<(char, i32)>::new("late");
    let main = source
        .with_watermark_generator(Duration::from_millis(10), || {
            BoundedOutOfOrdernessWatermarks::<(char, i32)>::new(Duration::ZERO).unwrap()
        })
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
        vec![StreamRecord::with_timestamp(('a', 1_i32), 129)]
    );
    assert_eq!(
        late_output.values().unwrap(),
        vec![StreamRecord::with_timestamp(('a', 2_i32), 115)]
    );
}

#[test]
fn periodic_watermarks_run_between_bounded_source_events() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.fetch_add(10, Ordering::SeqCst)
    });
    let source = environment.from_records([
        StreamRecord::with_timestamp(('a', 1_i32), 9),
        StreamRecord::with_timestamp(('a', 2_i32), 9),
    ]);
    let late_tag = OutputTag::<(char, i32)>::new("late");
    let main = source
        .with_watermark_generator(Duration::from_millis(10), PeriodicLastTimestamp::default)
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
        vec![StreamRecord::with_timestamp(('a', 1_i32), 9)]
    );
    assert_eq!(
        late_output.values().unwrap(),
        vec![StreamRecord::with_timestamp(('a', 2_i32), 9)]
    );
}

#[test]
fn generated_idleness_unblocks_union_watermarks_and_reactivation_is_ordered() {
    let processing_time = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&processing_time);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::SeqCst)
    });
    let idle_clock = Arc::new(Mutex::new(Instant::now()));
    let source_processing_time = Arc::clone(&processing_time);
    let source_idle_clock = Arc::clone(&idle_clock);
    let polling = environment.from_polling_source(move || ScheduledEvents {
        events: VecDeque::from([
            PollItem::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('a', 1_i32),
                9,
            ))),
            PollItem::Pending,
            PollItem::Pending,
            PollItem::Pending,
            PollItem::Pending,
            PollItem::Pending,
            PollItem::Pending,
            PollItem::Pending,
            PollItem::Pending,
            PollItem::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('a', 2_i32),
                9,
            ))),
        ]),
        clock: Arc::clone(&source_processing_time),
        idle_clock: Some(Arc::clone(&source_idle_clock)),
    });
    let generator_clock = Arc::clone(&idle_clock);
    let polling = polling
        .with_watermark_generator(Duration::from_millis(10), move || {
            let clock = Arc::clone(&generator_clock);
            WatermarksWithIdleness::with_clock(
                BoundedOutOfOrdernessWatermarks::<(char, i32)>::new(Duration::ZERO).unwrap(),
                Duration::from_nanos(1),
                move || *clock.lock().unwrap(),
            )
            .unwrap()
        })
        .unwrap();
    let bounded = environment.from_elements([StreamElement::Record(StreamRecord::with_timestamp(
        ('a', 10_i32),
        9,
    ))]);
    let late_tag = OutputTag::<(char, i32)>::new("late");
    let main = polling
        .union([bounded])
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
        vec![StreamRecord::with_timestamp(('a', 11_i32), 9)]
    );
    assert_eq!(
        late_output.values().unwrap(),
        vec![StreamRecord::with_timestamp(('a', 2_i32), 9)]
    );
}

#[test]
fn watermark_generation_fails_when_a_record_has_no_timestamp() {
    let environment = ExecutionEnvironment::new();
    let _output = environment
        .from_collection([1_i32])
        .with_watermark_generator(Duration::from_millis(10), EventTimestampWatermarks::default)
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
fn watermark_generation_rejects_intervals_below_one_millisecond_or_too_large() {
    let environment = ExecutionEnvironment::new();
    let source = environment.from_collection([1_i32]);

    assert!(matches!(
        source.with_watermark_generator(Duration::ZERO, EventTimestampWatermarks::default),
        Err(flink_rs_streaming::StreamBuildError::InvalidWatermarkInterval { milliseconds: 0 })
    ));
    assert!(matches!(
        source.with_watermark_generator(
            Duration::from_nanos(999_999),
            EventTimestampWatermarks::default,
        ),
        Err(flink_rs_streaming::StreamBuildError::InvalidWatermarkInterval { milliseconds: 0 })
    ));
    assert!(matches!(
        source.with_watermark_generator(
            Duration::from_millis(u64::MAX),
            EventTimestampWatermarks::default,
        ),
        Err(flink_rs_streaming::StreamBuildError::InvalidWatermarkInterval {
            milliseconds
        }) if milliseconds > i64::MAX as u128
    ));
}

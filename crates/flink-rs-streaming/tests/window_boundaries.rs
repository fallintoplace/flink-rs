// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use flink_rs_streaming::{
    AggregateFunction, ExecutionEnvironment, ProcessingTimeSessionWindows,
    SlidingProcessingTimeWindows, StreamRecord, TimeWindow, TriggerContext, TriggerResult,
    TumblingProcessingTimeWindows, WindowTrigger,
};

#[test]
fn tumbling_processing_windows_accept_the_last_millisecond_once() {
    for (size, offset, time) in [
        (10, 0, 109),
        (10, 0, -1),
        (10, 3, 112),
        (1, 0, 100),
        (1, 0, i64::MIN),
        (1, 0, i64::MAX - 1),
    ] {
        let environment = ExecutionEnvironment::with_processing_time_provider(move || time);
        let result = environment
            .from_collection([7])
            .key_by(|_| ())
            .processing_time_window(TumblingProcessingTimeWindows::new(size, offset).unwrap())
            .reduce(|previous, current| previous + current)
            .collect_records();

        environment.execute().unwrap();

        assert_eq!(
            result.values().unwrap(),
            vec![StreamRecord::with_timestamp(7, time)]
        );
    }
}

#[test]
fn sliding_processing_windows_accept_the_last_millisecond_once() {
    for time in [109, -1] {
        let environment = ExecutionEnvironment::with_processing_time_provider(move || time);
        let result = environment
            .from_collection([7])
            .key_by(|_| ())
            .processing_time_window(SlidingProcessingTimeWindows::new(10, 5, 0).unwrap())
            .reduce(|previous, current| previous + current)
            .collect_records();

        environment.execute().unwrap();

        // The overlapping window ending five milliseconds later stays open.
        assert_eq!(
            result.values().unwrap(),
            vec![StreamRecord::with_timestamp(7, time)]
        );
    }
}

#[test]
fn one_millisecond_processing_sessions_keep_each_record_once() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 100);
    let result = environment
        .from_collection([2, 3])
        .key_by(|_| ())
        .processing_time_window(
            ProcessingTimeSessionWindows::with_gap(Duration::from_millis(1)).unwrap(),
        )
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2, 100),
            StreamRecord::with_timestamp(3, 100)
        ]
    );
}

#[test]
fn dynamic_one_millisecond_processing_sessions_keep_the_record_once() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 100);
    let result = environment
        .from_collection([7])
        .key_by(|_| ())
        .processing_time_window(ProcessingTimeSessionWindows::with_dynamic_gap(|_: &i32| {
            Duration::from_millis(1)
        }))
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(7, 100)]
    );
}

struct Sum;

impl AggregateFunction<i32, i64, i64> for Sum {
    fn create_accumulator(&self) -> i64 {
        0
    }

    fn add(&self, value: &i32, accumulator: i64) -> i64 {
        accumulator + i64::from(*value)
    }

    fn get_result(&self, accumulator: &i64) -> i64 {
        *accumulator
    }

    fn merge(&self, left: i64, right: i64) -> i64 {
        left + right
    }
}

#[test]
fn processing_window_aggregates_accept_the_last_millisecond_once() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 109);
    let result = environment
        .from_collection([7])
        .key_by(|_| ())
        .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .aggregate(Sum)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(7, 109)]
    );
}

struct PurgeOnElement {
    clear_calls: Arc<AtomicUsize>,
}

impl WindowTrigger<i32> for PurgeOnElement {
    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _window: TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::FireAndPurge)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn clear(&self, _window: TimeWindow, _context: &mut TriggerContext<'_>) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[test]
fn custom_processing_trigger_fires_and_cleans_up_at_the_boundary() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 109);
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_collection([7])
        .key_by(|_| ())
        .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .trigger(PurgeOnElement {
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(7, 109)]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
}

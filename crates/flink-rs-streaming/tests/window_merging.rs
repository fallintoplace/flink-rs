// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_rs_streaming::{
    EventTimeSessionWindows, EventTimeWindowAssigner, ExecutionEnvironment,
    ProcessingTimeSessionWindows, StreamRecord, TimeWindow, TriggerContext, TriggerResult,
    TumblingEventTimeWindows, WindowError, WindowTrigger,
};

struct AdjacentWindows;

impl EventTimeWindowAssigner<i32> for AdjacentWindows {
    fn assign_windows(
        &self,
        _value: &i32,
        timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        Ok(vec![
            TumblingEventTimeWindows::new(10, 0)?.assign_window(timestamp)?,
        ])
    }

    fn is_merging(&self) -> bool {
        true
    }

    fn merge_window(&self, candidate: TimeWindow, existing: TimeWindow) -> Option<TimeWindow> {
        (candidate.end() == existing.start() || existing.end() == candidate.start())
            .then(|| candidate.cover(existing))
    }
}

#[test]
fn identical_windows_keep_accumulators_when_the_merge_policy_excludes_equality() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(2, 1),
            StreamRecord::with_timestamp(3, 2),
        ])
        .key_by(|_| ())
        .window(AdjacentWindows)
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(5, 9)]
    );
}

#[test]
fn repeated_windows_still_merge_with_adjacent_windows() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(2, 1),
            StreamRecord::with_timestamp(3, 2),
            StreamRecord::with_timestamp(7, 11),
        ])
        .key_by(|_| ())
        .window(AdjacentWindows)
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(12, 19)]
    );
}

struct CountingTrigger {
    counts: Arc<Mutex<Vec<usize>>>,
    merge_calls: Arc<AtomicUsize>,
    clear_calls: Arc<AtomicUsize>,
    processing_time: bool,
}

impl CountingTrigger {
    fn register_timer(&self, window: TimeWindow, context: &mut TriggerContext<'_>) {
        if self.processing_time {
            context.register_processing_time_timer(window.max_timestamp());
        } else {
            context.register_event_time_timer(window.max_timestamp());
        }
    }
}

impl WindowTrigger<i32> for CountingTrigger {
    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        window: TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let count = context
            .state::<usize>("count")
            .map_err(|error| error.to_string())?;
        *count += 1;
        self.counts.lock().unwrap().push(*count);
        if *count == 1 {
            self.register_timer(window, context);
        }
        Ok(TriggerResult::Continue)
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(&self, window: TimeWindow, context: &mut TriggerContext<'_>) -> Result<(), String> {
        self.merge_calls.fetch_add(1, Ordering::Relaxed);
        context
            .merge_state::<usize, _>("count", |left, right| left + right)
            .map_err(|error| error.to_string())?;
        self.register_timer(window, context);
        Ok(())
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Fire)
    }

    fn clear(&self, _window: TimeWindow, _context: &mut TriggerContext<'_>) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn on_processing_time(
        &self,
        _timestamp: i64,
        _window: TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Fire)
    }
}

#[test]
fn unchanged_session_windows_keep_trigger_state_without_merge_or_clear_hooks() {
    let environment = ExecutionEnvironment::new();
    let counts = Arc::new(Mutex::new(Vec::new()));
    let merge_calls = Arc::new(AtomicUsize::new(0));
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(2, 0),
            StreamRecord::with_timestamp(3, 0),
        ])
        .key_by(|_| ())
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .trigger(CountingTrigger {
            counts: Arc::clone(&counts),
            merge_calls: Arc::clone(&merge_calls),
            clear_calls: Arc::clone(&clear_calls),
            processing_time: false,
        })
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(5, 9)]
    );
    assert_eq!(*counts.lock().unwrap(), vec![1, 2]);
    assert_eq!(merge_calls.load(Ordering::Relaxed), 0);
    assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn unchanged_processing_session_keeps_its_first_timer_and_cleans_up_once() {
    let clock_calls = AtomicUsize::new(0);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        if clock_calls.fetch_add(1, Ordering::Relaxed) < 4 {
            100
        } else {
            109
        }
    });
    let counts = Arc::new(Mutex::new(Vec::new()));
    let merge_calls = Arc::new(AtomicUsize::new(0));
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_collection([2, 3])
        .key_by(|_| ())
        .processing_time_window(
            ProcessingTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap(),
        )
        .trigger(CountingTrigger {
            counts: Arc::clone(&counts),
            merge_calls: Arc::clone(&merge_calls),
            clear_calls: Arc::clone(&clear_calls),
            processing_time: true,
        })
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(5, 109)]
    );
    assert_eq!(*counts.lock().unwrap(), vec![1, 2]);
    assert_eq!(merge_calls.load(Ordering::Relaxed), 0);
    assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
}

struct ExistingTargetWindow;

impl EventTimeWindowAssigner<i32> for ExistingTargetWindow {
    fn assign_windows(
        &self,
        _value: &i32,
        timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        Ok(vec![
            TumblingEventTimeWindows::new(10, 0)?.assign_window(timestamp)?,
        ])
    }

    fn is_merging(&self) -> bool {
        true
    }

    fn merge_window(&self, candidate: TimeWindow, existing: TimeWindow) -> Option<TimeWindow> {
        (candidate.start() == 40 && existing.start() == 20).then(|| TimeWindow::new(0, 10).unwrap())
    }
}

#[test]
fn custom_merge_result_keeps_existing_target_window_state() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(2, 1),
            StreamRecord::with_timestamp(3, 21),
            StreamRecord::with_timestamp(7, 41),
        ])
        .key_by(|_| ())
        .window(ExistingTargetWindow)
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(12, 9)]
    );
}

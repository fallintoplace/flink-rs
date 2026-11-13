// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use flink_rs_streaming::{
    ContinuousEventTimeTrigger, ContinuousProcessingTimeTrigger, CountTrigger, DeltaTrigger,
    EventTimeSessionWindows, ExecutionEnvironment, GlobalWindows, PurgingTrigger, StreamElement,
    StreamRecord, TriggerConfigurationError, TriggerContext, TriggerResult,
    TumblingEventTimeWindows, TumblingProcessingTimeWindows, Watermark, Window,
    WindowConfigurationError, WindowTrigger,
};

#[test]
fn count_trigger_fires_each_limit_and_keeps_window_contents() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection(1..=6)
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(CountTrigger::of(3))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(6, i64::MAX),
            StreamRecord::with_timestamp(21, i64::MAX),
        ]
    );
}

#[test]
fn count_trigger_state_is_separate_for_each_key_and_window() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 1), 1),
            StreamRecord::with_timestamp(('b', 10), 1),
            StreamRecord::with_timestamp(('a', 3), 2),
            StreamRecord::with_timestamp(('b', 20), 11),
            StreamRecord::with_timestamp(('b', 30), 12),
            StreamRecord::with_timestamp(('a', 4), 11),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(CountTrigger::of(2))
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 4), 9),
            StreamRecord::with_timestamp(('b', 50), 19),
        ]
    );
}

#[test]
fn count_trigger_merges_session_counts_before_the_next_record() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(1, 0),
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(3, 10),
        ])
        .key_by(|_| ())
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .trigger(CountTrigger::of(3))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(6, 29)]
    );
}

#[test]
fn continuous_event_time_trigger_fires_at_intervals_and_window_end() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(1, 1)),
            StreamElement::Watermark(Watermark::new(10)),
            StreamElement::Record(StreamRecord::with_timestamp(2, 11)),
            StreamElement::Watermark(Watermark::new(20)),
            StreamElement::Record(StreamRecord::with_timestamp(3, 21)),
            StreamElement::Watermark(Watermark::new(29)),
        ])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(30, 0).unwrap())
        .trigger(ContinuousEventTimeTrigger::of(Duration::from_millis(10)).unwrap())
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 29),
            StreamRecord::with_timestamp(3, 29),
            StreamRecord::with_timestamp(6, 29),
        ]
    );
}

#[test]
fn continuous_event_time_trigger_aligns_negative_timestamps() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(1, -21)),
            StreamElement::Watermark(Watermark::new(-10)),
            StreamElement::Record(StreamRecord::with_timestamp(2, -9)),
            StreamElement::Watermark(Watermark::new(-1)),
        ])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(30, 0).unwrap())
        .trigger(ContinuousEventTimeTrigger::of(Duration::from_millis(10)).unwrap())
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, -1),
            StreamRecord::with_timestamp(3, -1),
        ]
    );
}

#[test]
fn continuous_event_time_trigger_fires_the_merged_session_timer() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(1, 0),
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(3, 10),
        ])
        .key_by(|_| ())
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .trigger(ContinuousEventTimeTrigger::of(Duration::from_millis(10)).unwrap())
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(6, 29),
            StreamRecord::with_timestamp(6, 29),
            StreamRecord::with_timestamp(6, 29),
        ]
    );
}

#[test]
fn continuous_event_time_trigger_does_not_fire_again_at_allowed_lateness_cleanup() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(1, 1)),
            StreamElement::Watermark(Watermark::new(10)),
            StreamElement::Watermark(Watermark::new(29)),
            StreamElement::Watermark(Watermark::new(34)),
        ])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(30, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .trigger(ContinuousEventTimeTrigger::of(Duration::from_millis(10)).unwrap())
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 29),
            StreamRecord::with_timestamp(1, 29),
            StreamRecord::with_timestamp(1, 29),
        ]
    );
}

#[test]
fn purging_continuous_event_time_trigger_keeps_its_interval_schedule() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(1, 1)),
            StreamElement::Watermark(Watermark::new(10)),
            StreamElement::Record(StreamRecord::with_timestamp(2, 11)),
            StreamElement::Watermark(Watermark::new(20)),
            StreamElement::Record(StreamRecord::with_timestamp(3, 21)),
            StreamElement::Watermark(Watermark::new(29)),
        ])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(30, 0).unwrap())
        .trigger(PurgingTrigger::of(
            ContinuousEventTimeTrigger::of(Duration::from_millis(10)).unwrap(),
        ))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 29),
            StreamRecord::with_timestamp(2, 29),
            StreamRecord::with_timestamp(3, 29),
        ]
    );
}

#[test]
fn continuous_processing_time_trigger_fires_at_intervals_and_window_end() {
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&clock_calls);
    let times = [5, 5, 10, 10, 20, 20, 29];
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        let index = calls.fetch_add(1, Ordering::SeqCst);
        times.get(index).copied().unwrap_or(29)
    });
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(1, 1),
            StreamRecord::with_timestamp(2, 2),
            StreamRecord::with_timestamp(3, 3),
        ])
        .key_by(|_| ())
        .processing_time_window(TumblingProcessingTimeWindows::new(30, 0).unwrap())
        .trigger(ContinuousProcessingTimeTrigger::of(Duration::from_millis(10)).unwrap())
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 29),
            StreamRecord::with_timestamp(3, 29),
            StreamRecord::with_timestamp(6, 29),
        ]
    );
}

#[test]
fn continuous_trigger_rejects_intervals_below_one_millisecond_and_out_of_range() {
    assert_eq!(
        ContinuousEventTimeTrigger::of(Duration::from_nanos(999_999)),
        Err(TriggerConfigurationError::InvalidInterval)
    );
    assert_eq!(
        ContinuousProcessingTimeTrigger::of(Duration::ZERO),
        Err(TriggerConfigurationError::InvalidInterval)
    );
    assert_eq!(
        ContinuousEventTimeTrigger::of(Duration::from_millis(i64::MAX as u64 + 1)),
        Err(TriggerConfigurationError::IntervalOutOfRange {
            milliseconds: i64::MAX as u128 + 1,
        })
    );
    assert_eq!(
        ContinuousProcessingTimeTrigger::of(Duration::from_millis(10))
            .unwrap()
            .interval_millis(),
        10
    );
}

#[test]
fn delta_trigger_fires_only_when_the_delta_exceeds_its_threshold() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([10, 15, 20, 21, 27, 32])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(DeltaTrigger::of(10.0, |previous: &i32, current: &i32| {
            f64::from((current - previous).abs())
        }))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(66, i64::MAX),
            StreamRecord::with_timestamp(125, i64::MAX),
        ]
    );
}

#[test]
fn delta_trigger_passes_the_last_firing_value_before_the_current_value() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([20, 10, 31])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(DeltaTrigger::of(10.0, |previous: &i32, current: &i32| {
            f64::from(current - previous)
        }))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(61, i64::MAX)]
    );
}

#[test]
fn delta_trigger_keeps_a_separate_baseline_for_each_key() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([
            ('a', 10),
            ('b', 100),
            ('a', 15),
            ('b', 105),
            ('b', 111),
            ('a', 21),
        ])
        .key_by(|(key, _)| *key)
        .window(GlobalWindows::new())
        .trigger(DeltaTrigger::of(
            10.0,
            |previous: &(char, i32), current: &(char, i32)| {
                f64::from((current.1 - previous.1).abs())
            },
        ))
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('b', 316), i64::MAX),
            StreamRecord::with_timestamp(('a', 46), i64::MAX),
        ]
    );
}

#[test]
fn delta_trigger_keeps_a_separate_baseline_for_each_window() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(10, 1),
            StreamRecord::with_timestamp(100, 11),
            StreamRecord::with_timestamp(21, 2),
            StreamRecord::with_timestamp(111, 12),
        ])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(DeltaTrigger::of(10.0, |previous: &i32, current: &i32| {
            f64::from((current - previous).abs())
        }))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(31, 9),
            StreamRecord::with_timestamp(211, 19),
        ]
    );
}

#[test]
fn purging_delta_trigger_keeps_its_last_firing_value() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([10, 21, 12, 22])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(PurgingTrigger::of(DeltaTrigger::of(
            10.0,
            |previous: &i32, current: &i32| f64::from((current - previous).abs()),
        )))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(31, i64::MAX)]
    );
}

#[test]
fn delta_trigger_rejects_session_windows_that_need_state_merging() {
    let environment = ExecutionEnvironment::new();
    let keyed = environment
        .from_records([StreamRecord::with_timestamp(10, 0)])
        .key_by(|_| ());
    let session =
        keyed.window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap());

    assert!(matches!(
        session.trigger(DeltaTrigger::of(10.0, |previous: &i32, current: &i32| {
            f64::from((current - previous).abs())
        },)),
        Err(WindowConfigurationError::CustomTriggerOnMergingAssigner)
    ));
}

#[test]
fn purging_count_trigger_merges_session_counts_before_the_next_record() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(1, 0),
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(3, 10),
        ])
        .key_by(|_| ())
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .trigger(PurgingTrigger::of(CountTrigger::of(3)))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(6, 29)]
    );
}

#[test]
fn zero_count_fires_on_every_element() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(CountTrigger::of(0))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, i64::MAX),
            StreamRecord::with_timestamp(3, i64::MAX),
            StreamRecord::with_timestamp(6, i64::MAX),
        ]
    );
}

#[test]
fn zero_count_does_not_fire_without_elements() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection(std::iter::empty::<i32>())
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(CountTrigger::of(0))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert!(result.values().unwrap().is_empty());
}

#[test]
fn purging_count_trigger_emits_only_values_since_its_last_firing() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection(1..=7)
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(PurgingTrigger::of(CountTrigger::of(3)))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(6, i64::MAX),
            StreamRecord::with_timestamp(15, i64::MAX),
        ]
    );
}

struct EveryTwoElements {
    clear_calls: Arc<AtomicUsize>,
}

impl<W: Window> WindowTrigger<i32, W> for EveryTwoElements {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        let reached_limit = {
            let count = context
                .state::<u8>("every_two_count")
                .map_err(|error| error.to_string())?;
            *count += 1;
            *count == 2
        };
        if reached_limit {
            context.remove_state::<u8>("every_two_count");
        }
        Ok(if reached_limit {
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

    fn clear(&self, _window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context.remove_state::<u8>("every_two_count");
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[test]
fn purging_trigger_keeps_nested_trigger_state_rules() {
    let environment = ExecutionEnvironment::new();
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_collection(1..=5)
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(PurgingTrigger::of(EveryTwoElements {
            clear_calls: Arc::clone(&clear_calls),
        }))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(3, i64::MAX),
            StreamRecord::with_timestamp(7, i64::MAX),
        ]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 0);
}

struct PurgeThenFire {
    element_calls: Arc<AtomicUsize>,
    clear_calls: Arc<AtomicUsize>,
}

impl WindowTrigger<i32, flink_rs_streaming::GlobalWindow> for PurgeThenFire {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _window: flink_rs_streaming::GlobalWindow,
        _context: &mut TriggerContext<'_, flink_rs_streaming::GlobalWindow>,
    ) -> Result<TriggerResult, String> {
        Ok(match self.element_calls.fetch_add(1, Ordering::Relaxed) {
            0 => TriggerResult::Purge,
            1 => TriggerResult::Fire,
            _ => TriggerResult::FireAndPurge,
        })
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_streaming::GlobalWindow,
        _context: &mut TriggerContext<'_, flink_rs_streaming::GlobalWindow>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn clear(
        &self,
        _window: flink_rs_streaming::GlobalWindow,
        _context: &mut TriggerContext<'_, flink_rs_streaming::GlobalWindow>,
    ) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[test]
fn purging_trigger_maps_firing_results_and_forwards_purge() {
    let environment = ExecutionEnvironment::new();
    let element_calls = Arc::new(AtomicUsize::new(0));
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_collection([1, 2, 3])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(PurgingTrigger::of(PurgeThenFire {
            element_calls,
            clear_calls: Arc::clone(&clear_calls),
        }))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2, i64::MAX),
            StreamRecord::with_timestamp(3, i64::MAX),
        ]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 0);
}

struct TimerTrigger {
    clear_calls: Arc<AtomicUsize>,
}

impl WindowTrigger<i32> for TimerTrigger {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        context.register_event_time_timer(5);
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        _window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(if timestamp == 5 {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn clear(
        &self,
        _window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[test]
fn purging_trigger_wraps_event_time_fires() {
    let environment = ExecutionEnvironment::new();
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_records([StreamRecord::with_timestamp(7, 1)])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(PurgingTrigger::of(TimerTrigger {
            clear_calls: Arc::clone(&clear_calls),
        }))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(7, 9)]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
}

struct ProcessingTimerTrigger {
    clear_calls: Arc<AtomicUsize>,
}

impl WindowTrigger<i32> for ProcessingTimerTrigger {
    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        context.register_processing_time_timer(context.current_processing_time());
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn on_processing_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Fire)
    }

    fn clear(
        &self,
        _window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[test]
fn purging_trigger_wraps_processing_time_fires() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 101);
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_records([StreamRecord::with_timestamp(7, 1)])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(PurgingTrigger::of(ProcessingTimerTrigger {
            clear_calls: Arc::clone(&clear_calls),
        }))
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(7, 9)]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn purging_trigger_preserves_nested_trigger_capabilities() {
    let nested = CountTrigger::of(4);
    let trigger = PurgingTrigger::of(nested);

    assert_eq!(trigger.nested_trigger().max_count(), 4);
    assert!(!<PurgingTrigger<CountTrigger> as WindowTrigger<
        i32,
        flink_rs_streaming::GlobalWindow,
    >>::requires_processing_time_updates(&trigger));
    assert!(<PurgingTrigger<CountTrigger> as WindowTrigger<
        i32,
        flink_rs_streaming::GlobalWindow,
    >>::can_merge(&trigger));
}

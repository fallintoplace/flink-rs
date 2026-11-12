// SPDX-License-Identifier: MIT OR Apache-2.0
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_rs_streaming::{
    AggregateFunction, EventTimeWindowAssigner, ExecutionEnvironment, GlobalWindow, GlobalWindows,
    OutputTag, PollingSource, PollingSourcePoll, ProcessingTimeWindowAssigner, StreamElement,
    StreamRecord, TriggerContext, TriggerResult, Watermark, WatermarkStatus, Window,
    WindowAssigner, WindowError, WindowStagger, WindowTimeDomain, WindowTrigger,
};

struct CountTrigger {
    every: usize,
    purge: bool,
}

impl<T, W: Window> WindowTrigger<T, W> for CountTrigger {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(&self, _window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context
            .merge_state::<usize, _>("count", |left, right| left + right)
            .map_err(|error| error.to_string())
    }

    fn on_element(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        let count = context
            .state::<usize>("count")
            .map_err(|error| error.to_string())?;
        *count += 1;
        Ok(if *count % self.every != 0 {
            TriggerResult::Continue
        } else if self.purge {
            TriggerResult::FireAndPurge
        } else {
            TriggerResult::Fire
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
}

struct EndAtMax {
    clear_calls: Arc<AtomicUsize>,
    cancel_on_second: bool,
}

impl WindowTrigger<i32, GlobalWindow> for EndAtMax {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        window: GlobalWindow,
        context: &mut TriggerContext<'_, GlobalWindow>,
    ) -> Result<TriggerResult, String> {
        let count = context
            .state::<usize>("count")
            .map_err(|error| error.to_string())?;
        *count += 1;
        if self.cancel_on_second && *count == 2 {
            context.delete_event_time_timer(window.max_timestamp());
        } else {
            context.register_event_time_timer(window.max_timestamp());
        }
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: GlobalWindow,
        _context: &mut TriggerContext<'_, GlobalWindow>,
    ) -> Result<TriggerResult, String> {
        Ok(if timestamp == window.max_timestamp() {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn clear(
        &self,
        _window: GlobalWindow,
        _context: &mut TriggerContext<'_, GlobalWindow>,
    ) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[test]
fn global_assignment_uses_one_identity_for_all_timestamps() {
    let assigner = GlobalWindows::new();
    for timestamp in [None, Some(i64::MIN), Some(0), Some(i64::MAX)] {
        let windows = assigner.assign_windows(&1, timestamp).unwrap();
        assert_eq!(windows, vec![GlobalWindow::new()]);
        assert_eq!(Window::max_timestamp(&windows[0]), i64::MAX);
    }
    assert_eq!(
        <GlobalWindows as EventTimeWindowAssigner<i32, GlobalWindow>>::time_domain(&assigner),
        WindowTimeDomain::Global
    );
}

#[test]
fn end_of_stream_trigger_emits_each_key_once_at_max_timestamp() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([('a', 2), ('b', 7), ('a', 3)])
        .key_by(|(key, _)| *key)
        .window(GlobalWindows::with_end_of_stream_trigger())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    for _ in 0..2 {
        environment.execute().unwrap();
        assert_eq!(
            result.values().unwrap(),
            vec![
                StreamRecord::with_timestamp(('a', 5), i64::MAX),
                StreamRecord::with_timestamp(('b', 7), i64::MAX)
            ]
        );
    }
}

#[test]
fn end_of_stream_trigger_does_not_emit_for_empty_input() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection(Vec::<i32>::new())
        .key_by(|_| ())
        .window(GlobalWindows::with_end_of_stream_trigger())
        .reduce(|left, right| left + right)
        .collect();

    environment.execute().unwrap();

    assert!(result.values().unwrap().is_empty());
}

#[test]
fn global_state_survives_terminal_watermarks_without_late_side_outputs() {
    for watermark in [i64::MAX - 1, i64::MAX] {
        let environment = ExecutionEnvironment::new();
        let late_tag = OutputTag::<i32>::new("late");
        let window = environment
            .from_elements([
                StreamElement::Record(StreamRecord::with_timestamp(1, 0)),
                StreamElement::Watermark(Watermark::new(watermark)),
                StreamElement::Record(StreamRecord::with_timestamp(2, i64::MIN)),
                StreamElement::Record(StreamRecord::with_timestamp(3, i64::MAX)),
            ])
            .key_by(|_| ())
            .window(GlobalWindows::new())
            .allowed_lateness(Duration::from_millis(20))
            .unwrap()
            .side_output_late_data(&late_tag)
            .trigger(CountTrigger {
                every: 3,
                purge: false,
            })
            .unwrap()
            .reduce(|left, right| left + right);
        let window_node = window.node_id();
        let result = window.collect_records();
        let late = window.get_side_output(&late_tag).collect();

        let report = environment.execute().unwrap();

        assert_eq!(
            result.values().unwrap(),
            vec![StreamRecord::with_timestamp(6, i64::MAX)]
        );
        assert!(late.values().unwrap().is_empty());
        assert_eq!(
            report
                .metrics_for(window_node)
                .unwrap()
                .late_records_dropped(),
            0
        );
    }
}

#[test]
fn explicit_end_of_stream_timer_is_not_cancelled_by_implicit_cleanup() {
    let environment = ExecutionEnvironment::new();
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_collection([1, 2, 3])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(EndAtMax {
            clear_calls: Arc::clone(&clear_calls),
            cancel_on_second: false,
        })
        .unwrap()
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(6, i64::MAX)]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn global_trigger_can_cancel_its_terminal_timer() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(EndAtMax {
            clear_calls: Arc::new(AtomicUsize::new(0)),
            cancel_on_second: true,
        })
        .unwrap()
        .reduce(|left, right| left + right)
        .collect();

    environment.execute().unwrap();

    assert!(result.values().unwrap().is_empty());
}

#[test]
fn global_results_use_max_timestamp_and_keep_contents_after_firing() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(CountTrigger {
            every: 1,
            purge: false,
        })
        .unwrap()
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, i64::MAX),
            StreamRecord::with_timestamp(3, i64::MAX)
        ]
    );
}

#[test]
fn global_purge_clears_contents_and_keeps_trigger_state() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3, 4])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(CountTrigger {
            every: 2,
            purge: true,
        })
        .unwrap()
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(3, i64::MAX),
            StreamRecord::with_timestamp(7, i64::MAX)
        ]
    );
}

#[test]
fn end_of_stream_waits_for_all_union_inputs() {
    let environment = ExecutionEnvironment::new();
    let left = environment.from_collection([1, 2]);
    let right = environment.from_record_source(|| [3, 4, 5].map(StreamRecord::new));
    let result = left
        .union([right])
        .unwrap()
        .key_by(|_| ())
        .window(GlobalWindows::with_end_of_stream_trigger())
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(15, i64::MAX)]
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
fn global_aggregation_uses_the_accumulator_and_output_types() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3])
        .key_by(|_| ())
        .window(GlobalWindows::with_end_of_stream_trigger())
        .aggregate(Sum)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(6_i64, i64::MAX)]
    );
}

#[test]
fn global_default_trigger_retains_the_never_policy_without_clock_access() {
    for assigner in [GlobalWindows::new(), GlobalWindows::default()] {
        let environment = ExecutionEnvironment::with_processing_time_provider(|| {
            panic!("global windows without processing-time triggers must not sample the clock")
        });
        let result = environment
            .from_collection([1, 2, 3])
            .key_by(|_| ())
            .window(assigner)
            .reduce(|left, right| left + right)
            .collect();

        environment.execute().unwrap();

        assert!(result.values().unwrap().is_empty());
    }
}

#[test]
fn global_end_of_stream_trigger_does_not_access_the_processing_clock() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| {
        panic!("event-time terminal trigger must not sample the processing clock")
    });
    let result = environment
        .from_collection([1, 2, 3])
        .key_by(|_| ())
        .window(GlobalWindows::with_end_of_stream_trigger())
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(6, i64::MAX)]
    );
}

struct ElementSource {
    elements: VecDeque<StreamElement<i32>>,
}

impl PollingSource<i32> for ElementSource {
    fn poll_next(&mut self, _max_wait: Option<Duration>) -> Result<PollingSourcePoll<i32>, String> {
        Ok(self
            .elements
            .pop_front()
            .map_or(PollingSourcePoll::Finished, PollingSourcePoll::Event))
    }
}

#[test]
fn polling_source_completion_fires_global_window_after_idle() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_polling_source(|| ElementSource {
            elements: VecDeque::from([
                StreamElement::Record(StreamRecord::new(1)),
                StreamElement::WatermarkStatus(WatermarkStatus::Idle),
                StreamElement::Record(StreamRecord::new(2)),
                StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            ]),
        })
        .key_by(|_| ())
        .window(GlobalWindows::with_end_of_stream_trigger())
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(3, i64::MAX)]
    );
}

struct ProcessingTimer {
    timestamp: Option<i64>,
    clear_calls: Arc<AtomicUsize>,
}

impl WindowTrigger<i32, GlobalWindow> for ProcessingTimer {
    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _window: GlobalWindow,
        context: &mut TriggerContext<'_, GlobalWindow>,
    ) -> Result<TriggerResult, String> {
        let timestamp = self
            .timestamp
            .unwrap_or_else(|| context.current_processing_time() + 5);
        context.register_processing_time_timer(timestamp);
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: GlobalWindow,
        _context: &mut TriggerContext<'_, GlobalWindow>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn on_processing_time(
        &self,
        _timestamp: i64,
        _window: GlobalWindow,
        _context: &mut TriggerContext<'_, GlobalWindow>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Fire)
    }

    fn clear(
        &self,
        _window: GlobalWindow,
        _context: &mut TriggerContext<'_, GlobalWindow>,
    ) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct WaitingSource {
    phase: u8,
    clock: Arc<AtomicI64>,
}

impl PollingSource<i32> for WaitingSource {
    fn poll_next(&mut self, max_wait: Option<Duration>) -> Result<PollingSourcePoll<i32>, String> {
        self.phase += 1;
        Ok(match self.phase {
            1 => PollingSourcePoll::Event(StreamElement::Record(StreamRecord::new(4))),
            2 => {
                let wait = max_wait.ok_or("processing timer must provide a finite wait")?;
                self.clock
                    .fetch_add(i64::try_from(wait.as_millis()).unwrap(), Ordering::Relaxed);
                PollingSourcePoll::Pending
            }
            _ => PollingSourcePoll::Finished,
        })
    }
}

#[test]
fn global_processing_time_timers_fire_during_polling_waits_without_cleanup() {
    let clock = Arc::new(AtomicI64::new(100));
    let sampled_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        sampled_clock.load(Ordering::Relaxed)
    });
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_polling_source(move || WaitingSource {
            phase: 0,
            clock: Arc::clone(&clock),
        })
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(ProcessingTimer {
            timestamp: None,
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(4, i64::MAX)]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn explicit_global_processing_timer_at_max_cleans_up_its_window() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| i64::MAX);
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_collection([1, 2])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(ProcessingTimer {
            timestamp: Some(i64::MAX),
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, i64::MAX),
            StreamRecord::with_timestamp(2, i64::MAX)
        ]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 2);
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct BucketWindow(u8);

impl Window for BucketWindow {
    fn max_timestamp(&self) -> i64 {
        100 + i64::from(self.0)
    }

    fn merge(&self, other: &Self) -> Option<Self> {
        Some(Self(self.0.min(other.0)))
    }
}

struct BucketAssigner;

impl EventTimeWindowAssigner<i32, BucketWindow> for BucketAssigner {
    fn assign_windows(
        &self,
        value: &i32,
        _timestamp: Option<i64>,
    ) -> Result<Vec<BucketWindow>, WindowError> {
        Ok(vec![BucketWindow((value % 2) as u8)])
    }
}

#[test]
fn custom_window_types_keep_independent_state_and_event_timers() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3, 4])
        .key_by(|_| ())
        .window(BucketAssigner)
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(6, 100),
            StreamRecord::with_timestamp(4, 101)
        ]
    );
}

struct ProcessingBucketAssigner;

impl WindowAssigner<i32, BucketWindow> for ProcessingBucketAssigner {
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }

    fn assign_windows_at(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _processing_time: i64,
        _stagger_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
    ) -> Result<Vec<BucketWindow>, WindowError> {
        Ok(vec![BucketWindow(0)])
    }
}

impl ProcessingTimeWindowAssigner<i32, BucketWindow> for ProcessingBucketAssigner {}

#[test]
fn custom_processing_window_types_keep_boundary_records_and_cleanup() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 100);
    let result = environment
        .from_collection([1, 2])
        .key_by(|_| ())
        .processing_time_window(ProcessingBucketAssigner)
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 100),
            StreamRecord::with_timestamp(2, 100)
        ]
    );
}

struct CancelTerminalTimer {
    fired: Arc<Mutex<Vec<i64>>>,
    clear_calls: Arc<AtomicUsize>,
    event_time: bool,
}

impl<W: Window> WindowTrigger<i32, W> for CancelTerminalTimer {
    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        if self.event_time {
            context.register_event_time_timer(5);
            context.register_event_time_timer(i64::MAX);
        } else {
            context.register_processing_time_timer(5);
            context.register_processing_time_timer(i64::MAX);
        }
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        if self.event_time {
            self.fired.lock().unwrap().push(timestamp);
            if timestamp == 5 {
                context.delete_event_time_timer(i64::MAX);
            }
        }
        Ok(TriggerResult::Continue)
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        if !self.event_time {
            self.fired.lock().unwrap().push(timestamp);
            if timestamp == 5 {
                context.delete_processing_time_timer(i64::MAX);
            }
        }
        Ok(TriggerResult::Continue)
    }

    fn clear(&self, _window: W, _context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[test]
fn cancelled_global_terminal_processing_timer_does_not_fire_or_clear_state() {
    let clock_calls = AtomicUsize::new(0);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        if clock_calls.fetch_add(1, Ordering::Relaxed) == 0 {
            0
        } else {
            i64::MAX
        }
    });
    let fired = Arc::new(Mutex::new(Vec::new()));
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_collection([1])
        .key_by(|_| ())
        .window(GlobalWindows::new())
        .trigger(CancelTerminalTimer {
            event_time: false,
            fired: Arc::clone(&fired),
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|left, right| left + right)
        .collect();

    environment.execute().unwrap();

    assert!(result.values().unwrap().is_empty());
    assert_eq!(*fired.lock().unwrap(), vec![5]);
    assert_eq!(clear_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn cancelled_event_timer_at_saturated_cleanup_does_not_fire_or_clear_state() {
    let environment = ExecutionEnvironment::new();
    let fired = Arc::new(Mutex::new(Vec::new()));
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(1, 1)),
            StreamElement::Watermark(Watermark::MAX),
        ])
        .key_by(|_| ())
        .window(flink_rs_streaming::TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis((i64::MAX - 9) as u64))
        .unwrap()
        .trigger(CancelTerminalTimer {
            event_time: true,
            fired: Arc::clone(&fired),
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|left, right| left + right)
        .collect();

    environment.execute().unwrap();

    assert!(result.values().unwrap().is_empty());
    assert_eq!(*fired.lock().unwrap(), vec![5]);
    assert_eq!(clear_calls.load(Ordering::Relaxed), 0);
}

struct MergingBuckets {
    domain: WindowTimeDomain,
}

impl EventTimeWindowAssigner<i32, BucketWindow> for MergingBuckets {
    fn time_domain(&self) -> WindowTimeDomain {
        self.domain
    }

    fn assign_windows(
        &self,
        value: &i32,
        timestamp: Option<i64>,
    ) -> Result<Vec<BucketWindow>, WindowError> {
        BucketAssigner.assign_windows(value, timestamp)
    }

    fn is_merging(&self) -> bool {
        true
    }
}

#[test]
fn custom_window_types_merge_accumulators_and_move_event_timers() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3])
        .key_by(|_| ())
        .window(MergingBuckets {
            domain: WindowTimeDomain::EventTime,
        })
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(6, 100)]
    );
}

#[test]
fn global_default_trigger_supports_custom_merging_window_types() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3])
        .key_by(|_| ())
        .window(MergingBuckets {
            domain: WindowTimeDomain::Global,
        })
        .reduce(|left, right| left + right)
        .collect();

    environment.execute().unwrap();

    assert!(result.values().unwrap().is_empty());
}

#[test]
fn custom_merging_window_types_preserve_named_trigger_state() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3])
        .key_by(|_| ())
        .window(MergingBuckets {
            domain: WindowTimeDomain::Global,
        })
        .trigger(CountTrigger {
            every: 3,
            purge: false,
        })
        .unwrap()
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![StreamRecord::with_timestamp(6, 100)]
    );
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
struct OwnedWindow {
    label: String,
    bucket: u8,
}

impl Window for OwnedWindow {
    fn max_timestamp(&self) -> i64 {
        100 + i64::from(self.bucket)
    }

    fn merge(&self, other: &Self) -> Option<Self> {
        (self.label == other.label).then(|| Self {
            label: self.label.clone(),
            bucket: self.bucket.min(other.bucket),
        })
    }
}

struct OwnedAssigner {
    merging: bool,
}

impl EventTimeWindowAssigner<i32, OwnedWindow> for OwnedAssigner {
    fn assign_windows(
        &self,
        value: &i32,
        _timestamp: Option<i64>,
    ) -> Result<Vec<OwnedWindow>, WindowError> {
        Ok(vec![OwnedWindow {
            label: "bucket".to_owned(),
            bucket: (value % 2) as u8,
        }])
    }

    fn is_merging(&self) -> bool {
        self.merging
    }
}

struct OwnedTrigger {
    counts: Arc<Mutex<Vec<usize>>>,
    clears: Arc<AtomicUsize>,
}

impl WindowTrigger<i32, OwnedWindow> for OwnedTrigger {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }
    fn can_merge(&self) -> bool {
        true
    }

    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        window: OwnedWindow,
        context: &mut TriggerContext<'_, OwnedWindow>,
    ) -> Result<TriggerResult, String> {
        assert_eq!(context.window_ref(), &window);
        assert_eq!(context.window(), window);
        *context
            .state::<usize>("count")
            .map_err(|error| error.to_string())? += 1;
        context.register_event_time_timer(window.max_timestamp());
        Ok(TriggerResult::Continue)
    }

    fn on_merge(
        &self,
        window: OwnedWindow,
        context: &mut TriggerContext<'_, OwnedWindow>,
    ) -> Result<(), String> {
        assert_eq!(context.window_ref(), &window);
        context
            .merge_state::<usize, _>("count", |left, right| left + right)
            .map_err(|error| error.to_string())?;
        context.register_event_time_timer(window.max_timestamp());
        Ok(())
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: OwnedWindow,
        context: &mut TriggerContext<'_, OwnedWindow>,
    ) -> Result<TriggerResult, String> {
        assert_eq!(context.window_ref(), &window);
        if timestamp == window.max_timestamp() {
            self.counts.lock().unwrap().push(
                *context
                    .state::<usize>("count")
                    .map_err(|error| error.to_string())?,
            );
            Ok(TriggerResult::Fire)
        } else {
            Ok(TriggerResult::Continue)
        }
    }

    fn clear(
        &self,
        window: OwnedWindow,
        context: &mut TriggerContext<'_, OwnedWindow>,
    ) -> Result<(), String> {
        assert_eq!(context.window_ref(), &window);
        self.clears.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[test]
fn owned_window_identities_support_state_timers_cleanup_and_merging() {
    for merging in [false, true] {
        let environment = ExecutionEnvironment::new();
        let counts = Arc::new(Mutex::new(Vec::new()));
        let clears = Arc::new(AtomicUsize::new(0));
        let result = environment
            .from_collection([1, 2, 3])
            .key_by(|_| ())
            .window(OwnedAssigner { merging })
            .trigger(OwnedTrigger {
                counts: Arc::clone(&counts),
                clears: Arc::clone(&clears),
            })
            .unwrap()
            .reduce(|left, right| left + right)
            .collect_records();

        environment.execute().unwrap();

        if merging {
            assert_eq!(
                result.values().unwrap(),
                vec![StreamRecord::with_timestamp(6, 100)]
            );
            assert_eq!(*counts.lock().unwrap(), vec![3]);
        } else {
            assert_eq!(
                result.values().unwrap(),
                vec![
                    StreamRecord::with_timestamp(2, 100),
                    StreamRecord::with_timestamp(4, 101)
                ]
            );
            assert_eq!(*counts.lock().unwrap(), vec![1, 2]);
        }
        assert_eq!(clears.load(Ordering::Relaxed), 2);
    }
}

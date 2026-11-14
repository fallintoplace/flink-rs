// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::Duration;

use flink_rs_streaming::{
    AggregateFunction, DataStream, EventTimeSessionWindows, EventTimeWindowAssigner,
    ExecutionEnvironment, ExecutionError, GlobalWindows, GraphValidationError,
    KeyGroupPartitioning, MAX_KEY_GROUP_COUNT, OperatorStage, OutputTag, PollingSource,
    PollingSourcePoll, ProcessingTimeSessionWindows, ProcessingTimeWindowAssigner,
    RichAggregateFunction, RichFilterFunction, RichFlatMapFunction, RichMapFunction,
    RichReduceFunction, RichSourceFunction, SinkFunction, SlidingEventTimeWindows,
    SlidingProcessingTimeWindows, SourceContext, StreamBuildError, StreamElement, StreamNodeKind,
    StreamRecord, TriggerContext, TriggerResult, TryAggregateFunction, TumblingEventTimeWindows,
    TumblingProcessingTimeWindows, Watermark, WatermarkStatus, WindowAssigner,
    WindowConfigurationError, WindowError, WindowTimeDomain, WindowTrigger,
};

struct EveryTwoElements;

struct RecordingRichBoundedSource {
    lifecycle: Arc<Mutex<Vec<&'static str>>>,
}

impl RichSourceFunction<i32> for RecordingRichBoundedSource {
    fn open(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("open");
        Ok(())
    }

    fn run(&mut self, context: &mut SourceContext<i32>) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("run");
        context.collect(3);
        context.collect_with_timestamp(4, 44);
        Ok(())
    }

    fn close(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("close");
        Ok(())
    }
}

struct FailingRichBoundedSource {
    fail_open: bool,
    lifecycle: Arc<Mutex<Vec<&'static str>>>,
}

impl RichSourceFunction<i32> for FailingRichBoundedSource {
    fn open(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("open");
        if self.fail_open {
            Err("source open failed".to_owned())
        } else {
            Ok(())
        }
    }

    fn run(&mut self, _context: &mut SourceContext<i32>) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("run");
        Err("source run failed".to_owned())
    }

    fn close(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("close");
        Err("source close failed".to_owned())
    }
}

struct NearbyStartMergingAssigner;

impl EventTimeWindowAssigner<(char, i32)> for NearbyStartMergingAssigner {
    fn assign_windows(
        &self,
        _value: &(char, i32),
        timestamp: Option<i64>,
    ) -> Result<Vec<flink_rs_core::TimeWindow>, WindowError> {
        let Some(timestamp) = timestamp.filter(|timestamp| *timestamp != i64::MIN) else {
            return Err(WindowError::MissingTimestamp);
        };
        let end = timestamp
            .checked_add(2)
            .ok_or(WindowError::ArithmeticOverflow)?;
        Ok(vec![flink_rs_core::TimeWindow::new(timestamp, end)?])
    }

    fn is_merging(&self) -> bool {
        true
    }

    fn merge_window(
        &self,
        candidate: flink_rs_core::TimeWindow,
        existing: flink_rs_core::TimeWindow,
    ) -> Option<flink_rs_core::TimeWindow> {
        (candidate.start().abs_diff(existing.start()) <= 3).then(|| candidate.cover(existing))
    }
}

struct BackdatingMergingAssigner;

impl EventTimeWindowAssigner<(char, i32)> for BackdatingMergingAssigner {
    fn assign_windows(
        &self,
        _value: &(char, i32),
        timestamp: Option<i64>,
    ) -> Result<Vec<flink_rs_core::TimeWindow>, WindowError> {
        let Some(timestamp) = timestamp.filter(|timestamp| *timestamp != i64::MIN) else {
            return Err(WindowError::MissingTimestamp);
        };
        let end = timestamp
            .checked_add(10)
            .ok_or(WindowError::ArithmeticOverflow)?;
        Ok(vec![flink_rs_core::TimeWindow::new(timestamp, end)?])
    }

    fn is_merging(&self) -> bool {
        true
    }

    fn merge_window(
        &self,
        candidate: flink_rs_core::TimeWindow,
        existing: flink_rs_core::TimeWindow,
    ) -> Option<flink_rs_core::TimeWindow> {
        let starts_backdated_merge = candidate.start() == 30 && existing.start() == 10;
        let includes_next_existing_window = candidate.start() == 0 && existing.start() == 20;
        (starts_backdated_merge || includes_next_existing_window)
            .then(|| flink_rs_core::TimeWindow::new(0, 2).unwrap())
    }
}

struct BackdatingProcessingTimeMergingAssigner;

impl WindowAssigner<(char, i32)> for BackdatingProcessingTimeMergingAssigner {
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }

    fn assign_windows_at(
        &self,
        _value: &(char, i32),
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: flink_rs_streaming::WindowStagger,
        _random_sample: u64,
    ) -> Result<Vec<flink_rs_core::TimeWindow>, WindowError> {
        let end = current_processing_time
            .checked_add(1_000_000)
            .ok_or(WindowError::ArithmeticOverflow)?;
        Ok(vec![flink_rs_core::TimeWindow::new(
            current_processing_time,
            end,
        )?])
    }

    fn is_merging(&self) -> bool {
        true
    }

    fn merge_window(
        &self,
        _candidate: flink_rs_core::TimeWindow,
        _existing: flink_rs_core::TimeWindow,
    ) -> Option<flink_rs_core::TimeWindow> {
        Some(flink_rs_core::TimeWindow::new(i64::MIN, i64::MIN + 1).unwrap())
    }
}

impl ProcessingTimeWindowAssigner<(char, i32)> for BackdatingProcessingTimeMergingAssigner {}

impl<W: flink_rs_core::Window> WindowTrigger<(char, i32), W> for EveryTwoElements {
    fn on_element(
        &self,
        _value: &(char, i32),
        _timestamp: Option<i64>,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        let count = context
            .state::<usize>("count")
            .map_err(|error| error.to_string())?;
        *count += 1;
        Ok(if *count % 2 == 0 {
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
}

struct TimerTrigger {
    timer_timestamp: i64,
    register_on_timestamp: Option<i64>,
    clear_calls: Arc<AtomicUsize>,
}

impl WindowTrigger<(char, i32)> for TimerTrigger {
    fn on_element(
        &self,
        _value: &(char, i32),
        timestamp: Option<i64>,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        if self
            .register_on_timestamp
            .is_none_or(|expected| timestamp == Some(expected))
        {
            context.register_event_time_timer(self.timer_timestamp);
        }
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        assert!(context.current_watermark() >= timestamp);
        Ok(if timestamp == self.timer_timestamp {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn clear(
        &self,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        context.delete_event_time_timer(5);
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct CascadingEventTimeTrigger {
    fired_timestamps: Arc<Mutex<Vec<i64>>>,
}

impl WindowTrigger<(char, i32)> for CascadingEventTimeTrigger {
    fn on_element(
        &self,
        _value: &(char, i32),
        _timestamp: Option<i64>,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        context.register_event_time_timer(5);
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        self.fired_timestamps.lock().unwrap().push(timestamp);
        if timestamp == 5 {
            context.register_event_time_timer(7);
        }
        if timestamp == 7 {
            assert_eq!(context.current_watermark(), 9);
            return Ok(TriggerResult::Fire);
        }
        Ok(TriggerResult::Continue)
    }
}

struct ProcessingTimeTrigger {
    timer_delay: i64,
    cancel_on_second_element: bool,
    processing_result: TriggerResult,
    event_time_result: TriggerResult,
    fire_calls: Arc<AtomicUsize>,
    clear_calls: Arc<AtomicUsize>,
    advance_clock_on_clear: Option<Arc<AtomicI64>>,
}

struct CleanupTimerTrigger {
    processing_calls: Arc<AtomicUsize>,
    clear_calls: Arc<AtomicUsize>,
}

impl WindowTrigger<(char, i32)> for CleanupTimerTrigger {
    fn on_element(
        &self,
        _value: &(char, i32),
        _timestamp: Option<i64>,
        window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let timer = window.max_timestamp();
        context.register_processing_time_timer(timer);
        context.delete_processing_time_timer(timer);
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        assert_eq!(timestamp, window.max_timestamp());
        assert!(context.current_processing_time() >= timestamp);
        self.processing_calls.fetch_add(1, Ordering::Relaxed);
        Ok(TriggerResult::Fire)
    }

    fn clear(
        &self,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct ProcessingWindowLatenessTrigger {
    processing_calls: Arc<AtomicUsize>,
    clear_calls: Arc<AtomicUsize>,
}

impl WindowTrigger<(char, i32)> for ProcessingWindowLatenessTrigger {
    fn on_element(
        &self,
        _value: &(char, i32),
        _timestamp: Option<i64>,
        window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        context.register_processing_time_timer(window.max_timestamp());
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        assert!(context.current_processing_time() >= timestamp);
        self.processing_calls.fetch_add(1, Ordering::Relaxed);
        Ok(if timestamp == window.max_timestamp() {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn clear(
        &self,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

enum PollingAction<T> {
    Event(StreamElement<T>),
    PendingAfterWait,
    EventAfterWait(StreamElement<T>),
    Failed(String),
    Finished,
}

#[derive(Clone)]
struct ScriptedPollingSource<T> {
    actions: Arc<Mutex<std::collections::VecDeque<PollingAction<T>>>>,
    clock: Arc<AtomicI64>,
    waits: Arc<Mutex<Vec<Option<Duration>>>>,
}

impl<T> ScriptedPollingSource<T> {
    fn new(actions: impl IntoIterator<Item = PollingAction<T>>, clock: Arc<AtomicI64>) -> Self {
        Self {
            actions: Arc::new(Mutex::new(actions.into_iter().collect())),
            clock,
            waits: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl<T: Send + 'static> PollingSource<T> for ScriptedPollingSource<T> {
    fn poll_next(&mut self, max_wait: Option<Duration>) -> Result<PollingSourcePoll<T>, String> {
        self.waits.lock().unwrap().push(max_wait);
        let action = self
            .actions
            .lock()
            .map_err(|error| error.to_string())?
            .pop_front()
            .unwrap_or(PollingAction::Finished);
        match action {
            PollingAction::Event(event) => Ok(PollingSourcePoll::Event(event)),
            PollingAction::PendingAfterWait => {
                let waited = max_wait.ok_or_else(|| {
                    "script requested a timeout when none was scheduled".to_owned()
                })?;
                if waited.is_zero() {
                    self.actions
                        .lock()
                        .map_err(|error| error.to_string())?
                        .push_front(PollingAction::PendingAfterWait);
                    return Ok(PollingSourcePoll::Pending);
                }
                self.clock.fetch_add(
                    i64::try_from(waited.as_millis()).unwrap_or(i64::MAX),
                    Ordering::Relaxed,
                );
                Ok(PollingSourcePoll::Pending)
            }
            PollingAction::EventAfterWait(event) => {
                let waited = max_wait.ok_or_else(|| {
                    "script requested a timeout when none was scheduled".to_owned()
                })?;
                if waited.is_zero() {
                    self.actions
                        .lock()
                        .map_err(|error| error.to_string())?
                        .push_front(PollingAction::EventAfterWait(event));
                    return Ok(PollingSourcePoll::Pending);
                }
                self.clock.fetch_add(
                    i64::try_from(waited.as_millis()).unwrap_or(i64::MAX),
                    Ordering::Relaxed,
                );
                Ok(PollingSourcePoll::Event(event))
            }
            PollingAction::Failed(message) => Err(message),
            PollingAction::Finished => Ok(PollingSourcePoll::Finished),
        }
    }
}

#[derive(Clone)]
struct CloseTrackingPollingSource {
    close_calls: Arc<AtomicUsize>,
    poll_error: Option<&'static str>,
    close_error: Option<&'static str>,
}

impl PollingSource<i32> for CloseTrackingPollingSource {
    fn poll_next(
        &mut self,
        _max_wait: Option<std::time::Duration>,
    ) -> Result<PollingSourcePoll<i32>, String> {
        match self.poll_error {
            Some(message) => Err(message.to_owned()),
            None => Ok(PollingSourcePoll::Finished),
        }
    }

    fn close(&mut self) -> Result<(), String> {
        self.close_calls.fetch_add(1, Ordering::Relaxed);
        match self.close_error {
            Some(message) => Err(message.to_owned()),
            None => Ok(()),
        }
    }
}

#[derive(Clone)]
struct LifecycleRichMap {
    calls: usize,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl RichMapFunction<i32, i32> for LifecycleRichMap {
    fn open(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("map.open");
        Ok(())
    }

    fn map(&mut self, value: &i32) -> Result<i32, String> {
        self.events.lock().unwrap().push("map.process");
        self.calls += 1;
        Ok(value + self.calls as i32)
    }

    fn close(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("map.close");
        Ok(())
    }
}

#[derive(Clone)]
struct DuplicateRichFlatMap {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl RichFlatMapFunction<i32, i32> for DuplicateRichFlatMap {
    fn open(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("flat_map.open");
        Ok(())
    }

    fn flat_map(&mut self, value: &i32) -> Result<Vec<i32>, String> {
        self.events.lock().unwrap().push("flat_map.process");
        Ok(vec![*value, *value + 1])
    }

    fn close(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("flat_map.close");
        Ok(())
    }
}

#[derive(Clone)]
struct EvenRichFilter {
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl RichFilterFunction<i32> for EvenRichFilter {
    fn open(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("filter.open");
        Ok(())
    }

    fn filter(&mut self, value: &i32) -> Result<bool, String> {
        self.events.lock().unwrap().push("filter.process");
        Ok(value % 2 == 0)
    }

    fn close(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("filter.close");
        Ok(())
    }
}

impl WindowTrigger<(char, i32)> for ProcessingTimeTrigger {
    fn on_element(
        &self,
        _value: &(char, i32),
        _timestamp: Option<i64>,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let element_count = {
            let count = context
                .state::<usize>("element_count")
                .map_err(|error| error.to_string())?;
            *count += 1;
            *count
        };

        if element_count == 1 {
            let timestamp = context
                .current_processing_time()
                .saturating_add(self.timer_delay);
            context.register_processing_time_timer(timestamp);
            *context
                .state::<i64>("timer_timestamp")
                .map_err(|error| error.to_string())? = timestamp;
        } else if self.cancel_on_second_element && element_count == 2 {
            let timestamp = *context
                .state::<i64>("timer_timestamp")
                .map_err(|error| error.to_string())?;
            context.delete_processing_time_timer(timestamp);
        }

        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(self.event_time_result)
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        assert!(context.current_processing_time() >= timestamp);
        self.fire_calls.fetch_add(1, Ordering::Relaxed);
        Ok(self.processing_result)
    }

    fn clear(
        &self,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        if let Some(clock) = &self.advance_clock_on_clear {
            clock.store(500, Ordering::Relaxed);
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum FailingTriggerCallback {
    Element,
    EventTime,
    ProcessingTime,
    Merge,
    Clear,
}

struct FailingWindowTrigger(FailingTriggerCallback);

impl WindowTrigger<(char, i32)> for FailingWindowTrigger {
    fn on_element(
        &self,
        _value: &(char, i32),
        _timestamp: Option<i64>,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        if self.0 == FailingTriggerCallback::Element {
            return Err("element callback failed".to_owned());
        }
        if self.0 == FailingTriggerCallback::ProcessingTime {
            let timestamp = context.current_processing_time().saturating_add(5);
            context.register_processing_time_timer(timestamp);
        }
        Ok(TriggerResult::Continue)
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(
        &self,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        if self.0 == FailingTriggerCallback::Merge {
            Err("merge callback failed".to_owned())
        } else {
            Ok(())
        }
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        if self.0 == FailingTriggerCallback::EventTime {
            Err("event-time callback failed".to_owned())
        } else {
            Ok(TriggerResult::Continue)
        }
    }

    fn on_processing_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        if self.0 == FailingTriggerCallback::ProcessingTime {
            Err("processing-time callback failed".to_owned())
        } else {
            Ok(TriggerResult::Continue)
        }
    }

    fn clear(
        &self,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        if self.0 == FailingTriggerCallback::Clear {
            Err("clear callback failed".to_owned())
        } else {
            Ok(())
        }
    }
}

struct PurgeThenFire;

impl WindowTrigger<(char, i32)> for PurgeThenFire {
    fn on_element(
        &self,
        _value: &(char, i32),
        _timestamp: Option<i64>,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let count = context
            .state::<usize>("count")
            .map_err(|error| error.to_string())?;
        *count += 1;
        Ok(match *count {
            2 => TriggerResult::Purge,
            4 => TriggerResult::FireAndPurge,
            _ => TriggerResult::Continue,
        })
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }
}

struct MismatchedStateTypes;

impl WindowTrigger<(char, i32)> for MismatchedStateTypes {
    fn on_element(
        &self,
        _value: &(char, i32),
        _timestamp: Option<i64>,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        context
            .state::<usize>("shared")
            .map_err(|error| error.to_string())?;
        context
            .state::<String>("shared")
            .map_err(|error| error.to_string())?;
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }
}

struct MergeTimerTrigger {
    clear_calls: Arc<AtomicUsize>,
    merge_calls: Arc<AtomicUsize>,
}

impl WindowTrigger<(char, i32)> for MergeTimerTrigger {
    fn on_element(
        &self,
        _value: &(char, i32),
        timestamp: Option<i64>,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        *context
            .state::<usize>("count")
            .map_err(|error| error.to_string())? += 1;

        let timer_timestamp = {
            let timer = context
                .state::<Option<i64>>("timer")
                .map_err(|error| error.to_string())?;
            if timer.is_none() {
                let timer_timestamp = timestamp
                    .ok_or_else(|| "session record is missing its timestamp".to_owned())?
                    .saturating_add(15);
                *timer = Some(timer_timestamp);
                Some(timer_timestamp)
            } else {
                None
            }
        };
        if let Some(timer_timestamp) = timer_timestamp {
            context.register_event_time_timer(timer_timestamp);
        }
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let timer = *context
            .state::<Option<i64>>("timer")
            .map_err(|error| error.to_string())?;
        if timer == Some(timestamp) {
            let count = *context
                .state::<usize>("count")
                .map_err(|error| error.to_string())?;
            context.remove_state::<Option<i64>>("timer");
            return Ok(if count == 3 {
                TriggerResult::Fire
            } else {
                TriggerResult::Continue
            });
        }
        Ok(TriggerResult::Continue)
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(
        &self,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        self.merge_calls.fetch_add(1, Ordering::Relaxed);
        context
            .merge_state::<usize, _>("count", |left, right| left + right)
            .map_err(|error| error.to_string())?;
        context
            .merge_state::<Option<i64>, _>("timer", |left, right| match (left, right) {
                (Some(left), Some(right)) => Some(left.min(right)),
                (Some(timestamp), None) | (None, Some(timestamp)) => Some(timestamp),
                (None, None) => None,
            })
            .map_err(|error| error.to_string())?;
        let timer = *context
            .state::<Option<i64>>("timer")
            .map_err(|error| error.to_string())?;
        if let Some(timer) = timer {
            context.register_event_time_timer(timer);
        }
        Ok(())
    }

    fn clear(
        &self,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        self.clear_calls.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

struct MergingProcessingTimeTrigger {
    fired_timestamps: Arc<Mutex<Vec<i64>>>,
}

impl WindowTrigger<(char, i32)> for MergingProcessingTimeTrigger {
    fn on_element(
        &self,
        _value: &(char, i32),
        _timestamp: Option<i64>,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let current_processing_time = context.current_processing_time();
        let timer_timestamp = {
            let timer = context
                .state::<Option<i64>>("processing_timer")
                .map_err(|error| error.to_string())?;
            if timer.is_none() {
                let timestamp = current_processing_time.saturating_add(5);
                *timer = Some(timestamp);
                Some(timestamp)
            } else {
                None
            }
        };
        if let Some(timestamp) = timer_timestamp {
            context.register_processing_time_timer(timestamp);
        }
        Ok(TriggerResult::Continue)
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(
        &self,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        let timestamp = context.current_processing_time().saturating_add(7);
        *context
            .state::<Option<i64>>("processing_timer")
            .map_err(|error| error.to_string())? = Some(timestamp);
        context.register_processing_time_timer(timestamp);
        Ok(())
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        self.fired_timestamps
            .lock()
            .map_err(|error| error.to_string())?
            .push(timestamp);
        Ok(TriggerResult::Fire)
    }

    fn clear(
        &self,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        let timer_timestamp = *context
            .state::<Option<i64>>("processing_timer")
            .map_err(|error| error.to_string())?;
        if let Some(timestamp) = timer_timestamp {
            context.delete_processing_time_timer(timestamp);
        }
        Ok(())
    }
}

struct MismatchedMergeStateTypes;

impl WindowTrigger<(char, i32)> for MismatchedMergeStateTypes {
    fn on_element(
        &self,
        value: &(char, i32),
        _timestamp: Option<i64>,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        if value.1 == 2 {
            context
                .state::<String>("shared")
                .map_err(|error| error.to_string())?;
        } else {
            context
                .state::<usize>("shared")
                .map_err(|error| error.to_string())?;
        }
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: flink_rs_core::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(
        &self,
        _window: flink_rs_core::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        context
            .merge_state::<usize, _>("shared", |left, right| left + right)
            .map_err(|error| error.to_string())
    }
}

#[test]
fn bounded_source_map_filter_flat_map_and_collect_run_in_order() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection([1, 2, 3, 4])
        .map(|value| value * 10)
        .filter(|value| value % 20 == 0)
        .flat_map(|value| [*value, *value + 1])
        .collect();

    let report = environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![20, 21, 40, 41]);
    assert_eq!(report.node_metrics().len(), 5);
    assert_eq!(
        report
            .metrics_for(collected.node_id())
            .unwrap()
            .records_in(),
        4
    );
    assert_eq!(
        report
            .metrics_for(collected.node_id())
            .unwrap()
            .records_out(),
        0
    );
    assert_eq!(
        report
            .node_metrics()
            .iter()
            .map(|metrics| (metrics.records_in(), metrics.records_out()))
            .collect::<Vec<_>>(),
        vec![(0, 4), (4, 4), (4, 2), (2, 4), (4, 0)]
    );
}

#[test]
fn rich_map_has_per_execution_state_and_lifecycle() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let collected = environment
        .from_collection([10, 20])
        .map_rich(move || LifecycleRichMap {
            calls: 0,
            events: Arc::clone(&factory_events),
        })
        .collect();

    environment.execute().unwrap();
    assert_eq!(collected.values().unwrap(), vec![11, 22]);
    environment.execute().unwrap();
    assert_eq!(collected.values().unwrap(), vec![11, 22]);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "map.open",
            "map.process",
            "map.process",
            "map.close",
            "map.open",
            "map.process",
            "map.process",
            "map.close",
        ]
    );
}

#[test]
fn rich_keyed_reducer_has_per_execution_state_and_lifecycle() {
    struct StatefulReducer {
        reductions: usize,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl RichReduceFunction<(char, i32)> for StatefulReducer {
        fn open(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("reduce.open");
            Ok(())
        }

        fn reduce(
            &mut self,
            previous: &(char, i32),
            current: &(char, i32),
        ) -> Result<(char, i32), String> {
            self.reductions += 1;
            self.events.lock().unwrap().push("reduce.process");
            Ok((previous.0, previous.1 + current.1 + self.reductions as i32))
        }

        fn close(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("reduce.close");
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let reducer_factory_calls = Arc::clone(&factory_calls);
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 1), 10)),
            StreamElement::Record(StreamRecord::with_timestamp(('b', 10), 20)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 2), 30)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 3), 40)),
            StreamElement::Record(StreamRecord::with_timestamp(('b', 20), 50)),
        ])
        .key_by(|(key, _)| *key)
        .reduce_rich(move || {
            reducer_factory_calls.fetch_add(1, Ordering::SeqCst);
            StatefulReducer {
                reductions: 0,
                events: Arc::clone(&factory_events),
            }
        })
        .collect_records();
    let expected = vec![
        StreamRecord::with_timestamp(('a', 1), 10),
        StreamRecord::with_timestamp(('b', 10), 20),
        StreamRecord::with_timestamp(('a', 4), 30),
        StreamRecord::with_timestamp(('a', 9), 40),
        StreamRecord::with_timestamp(('b', 33), 50),
    ];

    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 1);
    assert_eq!(collected.values().unwrap(), expected);
    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 2);
    assert_eq!(collected.values().unwrap(), expected);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "reduce.open",
            "reduce.process",
            "reduce.process",
            "reduce.process",
            "reduce.close",
            "reduce.open",
            "reduce.process",
            "reduce.process",
            "reduce.process",
            "reduce.close",
        ]
    );
}

#[test]
fn rich_keyed_reducer_runs_in_polling_graphs() {
    struct SumReducer {
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl RichReduceFunction<(char, i32)> for SumReducer {
        fn open(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("reduce.open");
            Ok(())
        }

        fn reduce(
            &mut self,
            previous: &(char, i32),
            current: &(char, i32),
        ) -> Result<(char, i32), String> {
            self.events.lock().unwrap().push("reduce.process");
            Ok((previous.0, previous.1 + current.1))
        }

        fn close(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("reduce.close");
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(('a', 1)))),
            PollingAction::Event(StreamElement::Record(StreamRecord::new(('a', 2)))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let events = Arc::new(Mutex::new(Vec::new()));
    let reducer_events = Arc::clone(&events);
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .reduce_rich(move || SumReducer {
            events: Arc::clone(&reducer_events),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::new(('a', 1)), StreamRecord::new(('a', 3))]
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec!["reduce.open", "reduce.process", "reduce.close"]
    );
}

#[test]
fn rich_keyed_reducer_closes_and_reports_process_and_close_failures() {
    struct FailingReducer {
        close_calls: Arc<AtomicUsize>,
    }

    impl RichReduceFunction<(char, i32)> for FailingReducer {
        fn reduce(
            &mut self,
            _previous: &(char, i32),
            _current: &(char, i32),
        ) -> Result<(char, i32), String> {
            Err("rich keyed reduce failed".to_owned())
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Err("rich keyed reduce close failed".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let reducer_close_calls = Arc::clone(&close_calls);
    environment
        .from_collection([('a', 1), ('a', 2)])
        .key_by(|(key, _)| *key)
        .reduce_rich(move || FailingReducer {
            close_calls: Arc::clone(&reducer_close_calls),
        })
        .collect();

    let Err(ExecutionError::MultipleFailures {
        primary,
        additional,
    }) = environment.execute()
    else {
        panic!("expected rich keyed reducer and close failures");
    };
    assert!(matches!(
        *primary,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            ref message,
            ..
        } if message == "rich keyed reduce failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            stage: OperatorStage::Close,
            message,
            ..
        }] if message == "rich keyed reduce close failed"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn rich_window_reducer_has_per_execution_state_and_lifecycle() {
    struct StatefulReducer {
        reductions: usize,
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl RichReduceFunction<(char, i32)> for StatefulReducer {
        fn open(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("window.open");
            Ok(())
        }

        fn reduce(
            &mut self,
            previous: &(char, i32),
            current: &(char, i32),
        ) -> Result<(char, i32), String> {
            self.reductions += 1;
            self.events.lock().unwrap().push("window.reduce");
            Ok((previous.0, previous.1 + current.1 + self.reductions as i32))
        }

        fn close(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("window.close");
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let reducer_factory_calls = Arc::clone(&factory_calls);
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 1), 1)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 2), 2)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 11), 11)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 12), 12)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce_rich(move || {
            reducer_factory_calls.fetch_add(1, Ordering::SeqCst);
            StatefulReducer {
                reductions: 0,
                events: Arc::clone(&factory_events),
            }
        })
        .collect_records();
    let expected = vec![
        StreamRecord::with_timestamp(('a', 4), 9),
        StreamRecord::with_timestamp(('a', 25), 19),
    ];

    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 1);
    assert_eq!(collected.values().unwrap(), expected);
    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 2);
    assert_eq!(collected.values().unwrap(), expected);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "window.open",
            "window.reduce",
            "window.reduce",
            "window.close",
            "window.open",
            "window.reduce",
            "window.reduce",
            "window.close",
        ]
    );
}

#[test]
fn rich_window_reducer_runs_in_polling_graphs() {
    struct SumReducer {
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl RichReduceFunction<(char, i32)> for SumReducer {
        fn open(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("window.open");
            Ok(())
        }

        fn reduce(
            &mut self,
            previous: &(char, i32),
            current: &(char, i32),
        ) -> Result<(char, i32), String> {
            self.events.lock().unwrap().push("window.reduce");
            Ok((previous.0, previous.1 + current.1))
        }

        fn close(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("window.close");
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('a', 1),
                1,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('a', 2),
                2,
            ))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let events = Arc::new(Mutex::new(Vec::new()));
    let reducer_events = Arc::clone(&events);
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce_rich(move || SumReducer {
            events: Arc::clone(&reducer_events),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('a', 3), 9)]
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec!["window.open", "window.reduce", "window.close"]
    );
}

#[test]
fn rich_window_reducer_closes_and_reports_process_and_close_failures() {
    struct FailingReducer {
        close_calls: Arc<AtomicUsize>,
    }

    impl RichReduceFunction<(char, i32)> for FailingReducer {
        fn reduce(
            &mut self,
            _previous: &(char, i32),
            _current: &(char, i32),
        ) -> Result<(char, i32), String> {
            Err("rich window reduce failed".to_owned())
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Err("rich window reduce close failed".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let reducer_close_calls = Arc::clone(&close_calls);
    environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 1), 1)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 2), 2)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce_rich(move || FailingReducer {
            close_calls: Arc::clone(&reducer_close_calls),
        })
        .collect();

    let Err(ExecutionError::MultipleFailures {
        primary,
        additional,
    }) = environment.execute()
    else {
        panic!("expected rich window reducer and close failures");
    };
    assert!(matches!(
        *primary,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            ref message,
            ..
        } if message == "rich window reduce failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            stage: OperatorStage::Close,
            message,
            ..
        }] if message == "rich window reduce close failed"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn rich_window_reducer_panic_still_runs_close() {
    struct PanickingReducer {
        close_calls: Arc<AtomicUsize>,
    }

    impl RichReduceFunction<(char, i32)> for PanickingReducer {
        fn reduce(
            &mut self,
            _previous: &(char, i32),
            _current: &(char, i32),
        ) -> Result<(char, i32), String> {
            panic!("rich window reducer panicked");
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let reducer_close_calls = Arc::clone(&close_calls);
    environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 1), 1)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 2), 2)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce_rich(move || PanickingReducer {
            close_calls: Arc::clone(&reducer_close_calls),
        })
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message == "rich window reducer panicked"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn rich_transforms_process_bounded_records_with_lifecycle_hooks() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let map_events = Arc::clone(&events);
    let flat_map_events = Arc::clone(&events);
    let filter_events = Arc::clone(&events);
    let collected = environment
        .from_collection([1, 2])
        .map_rich(move || LifecycleRichMap {
            calls: 0,
            events: Arc::clone(&map_events),
        })
        .flat_map_rich(move || DuplicateRichFlatMap {
            events: Arc::clone(&flat_map_events),
        })
        .filter_rich(move || EvenRichFilter {
            events: Arc::clone(&filter_events),
        })
        .collect();

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![2, 4]);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "map.open",
            "flat_map.open",
            "filter.open",
            "map.process",
            "flat_map.process",
            "filter.process",
            "filter.process",
            "map.process",
            "flat_map.process",
            "filter.process",
            "filter.process",
            "filter.close",
            "flat_map.close",
            "map.close",
        ]
    );
}

#[test]
fn rich_transforms_preserve_polling_records_and_close_in_reverse_order() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(1, 10))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(2, 20))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let events = Arc::new(Mutex::new(Vec::new()));
    let map_events = Arc::clone(&events);
    let flat_map_events = Arc::clone(&events);
    let filter_events = Arc::clone(&events);
    let transformed = environment
        .from_polling_source(move || source_factory.clone())
        .map_rich(move || LifecycleRichMap {
            calls: 0,
            events: Arc::clone(&map_events),
        })
        .flat_map_rich(move || DuplicateRichFlatMap {
            events: Arc::clone(&flat_map_events),
        })
        .filter_rich(move || EvenRichFilter {
            events: Arc::clone(&filter_events),
        });
    let collected = transformed.collect_records();
    let windowed = transformed
        .key_by(|_| "all")
        .window(TumblingEventTimeWindows::new(100, 0).unwrap())
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2, 10),
            StreamRecord::with_timestamp(4, 20),
        ]
    );
    assert_eq!(
        windowed.values().unwrap(),
        vec![StreamRecord::with_timestamp(6, 99)]
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "map.open",
            "flat_map.open",
            "filter.open",
            "map.process",
            "flat_map.process",
            "filter.process",
            "filter.process",
            "map.process",
            "flat_map.process",
            "filter.process",
            "filter.process",
            "filter.close",
            "flat_map.close",
            "map.close",
        ]
    );
}

#[test]
fn rich_map_closes_and_reports_its_error_when_record_processing_fails() {
    struct FailingRichMap {
        close_calls: Arc<AtomicUsize>,
    }

    impl RichMapFunction<i32, i32> for FailingRichMap {
        fn map(&mut self, value: &i32) -> Result<i32, String> {
            if *value == 2 {
                Err("rich map failed".to_owned())
            } else {
                Ok(*value)
            }
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Err("rich map close failed".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let factory_close_calls = Arc::clone(&close_calls);
    environment
        .from_collection([1, 2])
        .map_rich(move || FailingRichMap {
            close_calls: Arc::clone(&factory_close_calls),
        })
        .collect();

    let Err(ExecutionError::MultipleFailures {
        primary,
        additional,
    }) = environment.execute()
    else {
        panic!("expected rich map processing and close failures");
    };
    assert!(matches!(
        *primary,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            ref message,
            ..
        } if message == "rich map failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            stage: OperatorStage::Close,
            message,
            ..
        }] if message == "rich map close failed"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn rich_map_reports_close_failure_after_successful_processing() {
    struct CloseFailureMap;

    impl RichMapFunction<i32, i32> for CloseFailureMap {
        fn map(&mut self, value: &i32) -> Result<i32, String> {
            Ok(*value)
        }

        fn close(&mut self) -> Result<(), String> {
            Err("rich map close failed".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let mapped = environment
        .from_collection([1])
        .map_rich(|| CloseFailureMap);
    let mapped_node = mapped.node_id();
    mapped.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }) if node_id == mapped_node && message == "rich map close failed"
    ));
}

#[test]
fn rich_map_panic_reports_the_failing_record_and_still_closes() {
    struct PanickingMap {
        close_calls: Arc<AtomicUsize>,
    }

    impl RichMapFunction<i32, i32> for PanickingMap {
        fn map(&mut self, value: &i32) -> Result<i32, String> {
            if *value == 2 {
                panic!("rich mapper panicked");
            }
            Ok(*value)
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let factory_close_calls = Arc::clone(&close_calls);
    environment
        .from_collection([1, 2])
        .map_rich(move || PanickingMap {
            close_calls: Arc::clone(&factory_close_calls),
        })
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message == "rich mapper panicked"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_rich_process_failure_closes_sink_operator_and_source() {
    struct OneRecordSource {
        yielded: bool,
        close_calls: Arc<AtomicUsize>,
    }

    impl PollingSource<i32> for OneRecordSource {
        fn poll_next(
            &mut self,
            _max_wait: Option<std::time::Duration>,
        ) -> Result<PollingSourcePoll<i32>, String> {
            if self.yielded {
                Ok(PollingSourcePoll::Finished)
            } else {
                self.yielded = true;
                Ok(PollingSourcePoll::Event(StreamElement::Record(
                    StreamRecord::new(1),
                )))
            }
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Err("source close failed".to_owned())
        }
    }

    struct FailingRichMap {
        close_calls: Arc<AtomicUsize>,
    }

    impl RichMapFunction<i32, i32> for FailingRichMap {
        fn map(&mut self, _value: &i32) -> Result<i32, String> {
            Err("rich map failed".to_owned())
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Err("rich map close failed".to_owned())
        }
    }

    struct ClosingSink {
        close_calls: Arc<AtomicUsize>,
        invoke_calls: Arc<AtomicUsize>,
    }

    impl SinkFunction<i32> for ClosingSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            self.invoke_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Err("sink close failed".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source_close_calls = Arc::new(AtomicUsize::new(0));
    let source_factory_close_calls = Arc::clone(&source_close_calls);
    let source = environment.from_polling_source(move || OneRecordSource {
        yielded: false,
        close_calls: Arc::clone(&source_factory_close_calls),
    });
    let source_node = source.node_id();
    let map_close_calls = Arc::new(AtomicUsize::new(0));
    let factory_map_close_calls = Arc::clone(&map_close_calls);
    let mapped = source.map_rich(move || FailingRichMap {
        close_calls: Arc::clone(&factory_map_close_calls),
    });
    let map_node = mapped.node_id();
    let sink_close_calls = Arc::new(AtomicUsize::new(0));
    let sink_invoke_calls = Arc::new(AtomicUsize::new(0));
    let sink = mapped.sink_function(ClosingSink {
        close_calls: Arc::clone(&sink_close_calls),
        invoke_calls: Arc::clone(&sink_invoke_calls),
    });
    let sink_node = sink.node_id();

    let Err(ExecutionError::MultipleFailures {
        primary,
        additional,
    }) = environment.execute()
    else {
        panic!("expected rich map processing and cleanup failures");
    };
    assert!(matches!(
        *primary,
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            ref message,
            ..
        } if node_id == map_node && message == "rich map failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [
            ExecutionError::OperatorFailed {
                node_id: sink_id,
                stage: OperatorStage::Close,
                message: sink_message,
                ..
            },
            ExecutionError::OperatorFailed {
                node_id: map_id,
                stage: OperatorStage::Close,
                message: map_message,
                ..
            },
            ExecutionError::OperatorFailed {
                node_id: source_id,
                stage: OperatorStage::Close,
                message: source_message,
                ..
            },
        ] if *sink_id == sink_node
            && sink_message == "sink close failed"
            && *map_id == map_node
            && map_message == "rich map close failed"
            && *source_id == source_node
            && source_message == "source close failed"
    ));
    assert_eq!(sink_invoke_calls.load(Ordering::Relaxed), 0);
    assert_eq!(sink_close_calls.load(Ordering::Relaxed), 1);
    assert_eq!(map_close_calls.load(Ordering::Relaxed), 1);
    assert_eq!(source_close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_rich_open_failure_closes_opened_operators_and_source() {
    struct OpenTrackingSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for OpenTrackingSink {
        fn open(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }
    }

    struct OpenFailureFilter {
        events: Arc<Mutex<Vec<&'static str>>>,
    }

    impl RichFilterFunction<i32> for OpenFailureFilter {
        fn open(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("filter.open");
            Err("filter open failed".to_owned())
        }

        fn filter(&mut self, _value: &i32) -> Result<bool, String> {
            unreachable!("filter is not called after open fails")
        }

        fn close(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("filter.close");
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source_close_calls = Arc::new(AtomicUsize::new(0));
    let source_factory = CloseTrackingPollingSource {
        close_calls: Arc::clone(&source_close_calls),
        poll_error: None,
        close_error: None,
    };
    let events = Arc::new(Mutex::new(Vec::new()));
    let map_events = Arc::clone(&events);
    let filter_events = Arc::clone(&events);
    let input = environment.from_polling_source(move || source_factory.clone());
    let mapped = input.map_rich(move || LifecycleRichMap {
        calls: 0,
        events: Arc::clone(&map_events),
    });
    let filtered = mapped.filter_rich(move || OpenFailureFilter {
        events: Arc::clone(&filter_events),
    });
    let failing_node = filtered.node_id();
    let sink_open_calls = Arc::new(AtomicUsize::new(0));
    filtered.sink_function(OpenTrackingSink(Arc::clone(&sink_open_calls)));

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Open,
            message,
            ..
        }) if node_id == failing_node && message == "filter open failed"
    ));
    assert_eq!(
        *events.lock().unwrap(),
        vec!["map.open", "filter.open", "map.close"]
    );
    assert_eq!(source_close_calls.load(Ordering::Relaxed), 1);
    assert_eq!(sink_open_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn polling_source_lifecycle_opens_before_operators_and_closes_after_completion() {
    struct LifecycleSource {
        events: Arc<Mutex<Vec<&'static str>>>,
        yielded: bool,
    }

    impl PollingSource<i32> for LifecycleSource {
        fn open(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("source.open");
            Ok(())
        }

        fn poll_next(
            &mut self,
            _max_wait: Option<std::time::Duration>,
        ) -> Result<PollingSourcePoll<i32>, String> {
            self.events.lock().unwrap().push("source.poll");
            if self.yielded {
                Ok(PollingSourcePoll::Finished)
            } else {
                self.yielded = true;
                Ok(PollingSourcePoll::Event(StreamElement::Record(
                    StreamRecord::new(1),
                )))
            }
        }

        fn close(&mut self) -> Result<(), String> {
            self.events.lock().unwrap().push("source.close");
            Ok(())
        }
    }

    struct LifecycleSink(Arc<Mutex<Vec<&'static str>>>);

    impl SinkFunction<i32> for LifecycleSink {
        fn open(&self) -> Result<(), String> {
            self.0.lock().unwrap().push("sink.open");
            Ok(())
        }

        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            self.0.lock().unwrap().push("sink.invoke");
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            self.0.lock().unwrap().push("sink.close");
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let source_events = Arc::clone(&events);
    let source = environment.from_polling_source(move || LifecycleSource {
        events: Arc::clone(&source_events),
        yielded: false,
    });
    let map_events = Arc::clone(&events);
    let mapped = source.map_rich(move || LifecycleRichMap {
        calls: 0,
        events: Arc::clone(&map_events),
    });
    mapped.sink_function(LifecycleSink(Arc::clone(&events)));

    environment.execute().unwrap();

    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "source.open",
            "map.open",
            "sink.open",
            "source.poll",
            "map.process",
            "sink.invoke",
            "source.poll",
            "source.close",
            "sink.close",
            "map.close",
        ]
    );
}

#[test]
fn rich_bounded_sources_run_hooks_per_execution_and_preserve_record_timestamps() {
    let environment = ExecutionEnvironment::new();
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let source_lifecycle = Arc::clone(&lifecycle);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let source_factory_calls = Arc::clone(&factory_calls);
    let collected = environment
        .from_rich_bounded_source(move || {
            source_factory_calls.fetch_add(1, Ordering::SeqCst);
            RecordingRichBoundedSource {
                lifecycle: Arc::clone(&source_lifecycle),
            }
        })
        .collect_records();

    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::new(3), StreamRecord::with_timestamp(4, 44)]
    );

    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::new(3), StreamRecord::with_timestamp(4, 44)]
    );
    assert_eq!(
        *lifecycle.lock().unwrap(),
        vec!["open", "run", "close", "open", "run", "close"]
    );
}

#[test]
fn rich_bounded_sources_run_in_mixed_polling_graphs_after_all_sources_open() {
    struct LifecyclePollingSource {
        lifecycle: Arc<Mutex<Vec<&'static str>>>,
        yielded: bool,
    }

    impl PollingSource<i32> for LifecyclePollingSource {
        fn open(&mut self) -> Result<(), String> {
            self.lifecycle.lock().unwrap().push("polling.open");
            Ok(())
        }

        fn poll_next(
            &mut self,
            _max_wait: Option<Duration>,
        ) -> Result<PollingSourcePoll<i32>, String> {
            self.lifecycle.lock().unwrap().push("polling.poll");
            if self.yielded {
                Ok(PollingSourcePoll::Finished)
            } else {
                self.yielded = true;
                Ok(PollingSourcePoll::Event(StreamElement::Record(
                    StreamRecord::new(1),
                )))
            }
        }

        fn close(&mut self) -> Result<(), String> {
            self.lifecycle.lock().unwrap().push("polling.close");
            Ok(())
        }
    }

    struct LifecycleMap {
        lifecycle: Arc<Mutex<Vec<&'static str>>>,
    }

    impl RichMapFunction<i32, i32> for LifecycleMap {
        fn open(&mut self) -> Result<(), String> {
            self.lifecycle.lock().unwrap().push("map.open");
            Ok(())
        }

        fn map(&mut self, value: &i32) -> Result<i32, String> {
            self.lifecycle.lock().unwrap().push("map.process");
            Ok(*value)
        }

        fn close(&mut self) -> Result<(), String> {
            self.lifecycle.lock().unwrap().push("map.close");
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let polling_lifecycle = Arc::clone(&lifecycle);
    let polling = environment.from_polling_source(move || LifecyclePollingSource {
        lifecycle: Arc::clone(&polling_lifecycle),
        yielded: false,
    });
    let rich_lifecycle = Arc::clone(&lifecycle);
    let rich = environment.from_rich_bounded_source(move || RecordingRichBoundedSource {
        lifecycle: Arc::clone(&rich_lifecycle),
    });
    let map_lifecycle = Arc::clone(&lifecycle);
    let collected = polling
        .union([rich])
        .unwrap()
        .map_rich(move || LifecycleMap {
            lifecycle: Arc::clone(&map_lifecycle),
        })
        .collect();

    environment.execute().unwrap();

    let mut values = collected.values().unwrap();
    values.sort_unstable();
    assert_eq!(values, vec![1, 3, 4]);
    let lifecycle = lifecycle.lock().unwrap();
    let position = |event| {
        lifecycle
            .iter()
            .position(|actual| *actual == event)
            .unwrap()
    };
    assert!(position("polling.open") < position("map.open"));
    assert!(position("open") < position("map.open"));
    assert!(position("map.open") < position("run"));
    assert!(position("run") < position("close"));
    assert!(position("close") < position("map.process"));
    assert!(position("map.process") < position("map.close"));
    assert!(lifecycle.contains(&"polling.close"));
}

#[test]
fn rich_bounded_source_context_watermarks_control_event_time_windows() {
    struct WatermarkSource;

    impl RichSourceFunction<(char, i32)> for WatermarkSource {
        fn run(&mut self, context: &mut SourceContext<(char, i32)>) -> Result<(), String> {
            context.collect_with_timestamp(('x', 2), 1);
            context.collect_element(StreamElement::Watermark(Watermark::new(9)));
            context.collect_with_timestamp(('x', 3), 8);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_rich_bounded_source(|| WatermarkSource)
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 9)]
    );
}

#[test]
fn rich_bounded_sources_close_when_open_or_run_fails() {
    let open_environment = ExecutionEnvironment::new();
    let open_lifecycle = Arc::new(Mutex::new(Vec::new()));
    let source_lifecycle = Arc::clone(&open_lifecycle);
    open_environment
        .from_rich_bounded_source(move || FailingRichBoundedSource {
            fail_open: true,
            lifecycle: Arc::clone(&source_lifecycle),
        })
        .collect();
    let error = open_environment.execute().unwrap_err();
    assert!(matches!(
        error,
        ExecutionError::MultipleFailures { ref primary, ref additional }
            if matches!(**primary, ExecutionError::OperatorFailed {
                stage: OperatorStage::Open,
                ref message,
                ..
            } if message == "source open failed")
                && matches!(additional.as_slice(), [ExecutionError::OperatorFailed {
                    stage: OperatorStage::Close,
                    message,
                    ..
                }] if message == "source close failed")
    ));
    assert_eq!(*open_lifecycle.lock().unwrap(), vec!["open", "close"]);

    let run_environment = ExecutionEnvironment::new();
    let run_lifecycle = Arc::new(Mutex::new(Vec::new()));
    let source_lifecycle = Arc::clone(&run_lifecycle);
    run_environment
        .from_rich_bounded_source(move || FailingRichBoundedSource {
            fail_open: false,
            lifecycle: Arc::clone(&source_lifecycle),
        })
        .collect();
    let error = run_environment.execute().unwrap_err();
    assert!(matches!(
        error,
        ExecutionError::MultipleFailures { ref primary, ref additional }
            if matches!(**primary, ExecutionError::OperatorFailed {
                stage: OperatorStage::Process,
                ref message,
                ..
            } if message == "source run failed")
                && matches!(additional.as_slice(), [ExecutionError::OperatorFailed {
                    stage: OperatorStage::Close,
                    message,
                    ..
                }] if message == "source close failed")
    ));
    assert_eq!(*run_lifecycle.lock().unwrap(), vec!["open", "run", "close"]);
}

#[test]
fn polling_source_open_failure_stops_execution_and_reports_close_failure() {
    struct OpenFailureSource {
        open_calls: Arc<AtomicUsize>,
        poll_calls: Arc<AtomicUsize>,
        close_calls: Arc<AtomicUsize>,
    }

    impl PollingSource<i32> for OpenFailureSource {
        fn open(&mut self) -> Result<(), String> {
            self.open_calls.fetch_add(1, Ordering::Relaxed);
            Err("source open failed".to_owned())
        }

        fn poll_next(
            &mut self,
            _max_wait: Option<std::time::Duration>,
        ) -> Result<PollingSourcePoll<i32>, String> {
            self.poll_calls.fetch_add(1, Ordering::Relaxed);
            Ok(PollingSourcePoll::Finished)
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Err("source close failed".to_owned())
        }
    }

    struct OpenTrackingSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for OpenTrackingSink {
        fn open(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let open_calls = Arc::new(AtomicUsize::new(0));
    let poll_calls = Arc::new(AtomicUsize::new(0));
    let close_calls = Arc::new(AtomicUsize::new(0));
    let source = environment.from_polling_source({
        let open_calls = Arc::clone(&open_calls);
        let poll_calls = Arc::clone(&poll_calls);
        let close_calls = Arc::clone(&close_calls);
        move || OpenFailureSource {
            open_calls: Arc::clone(&open_calls),
            poll_calls: Arc::clone(&poll_calls),
            close_calls: Arc::clone(&close_calls),
        }
    });
    let source_node = source.node_id();
    let sink_open_calls = Arc::new(AtomicUsize::new(0));
    source.sink_function(OpenTrackingSink(Arc::clone(&sink_open_calls)));

    let Err(ExecutionError::MultipleFailures {
        primary,
        additional,
    }) = environment.execute()
    else {
        panic!("expected source open and close failures");
    };
    assert!(matches!(
        *primary,
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Open,
            ref message,
            ..
        } if node_id == source_node && message == "source open failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }] if *node_id == source_node && message == "source close failed"
    ));
    assert_eq!(open_calls.load(Ordering::Relaxed), 1);
    assert_eq!(poll_calls.load(Ordering::Relaxed), 0);
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
    assert_eq!(sink_open_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn polling_source_open_failure_closes_sources_opened_earlier() {
    #[derive(Clone)]
    struct TrackingSource {
        fail_open: bool,
        open_calls: Arc<AtomicUsize>,
        poll_calls: Arc<AtomicUsize>,
        close_calls: Arc<AtomicUsize>,
    }

    impl PollingSource<i32> for TrackingSource {
        fn open(&mut self) -> Result<(), String> {
            self.open_calls.fetch_add(1, Ordering::Relaxed);
            if self.fail_open {
                Err("second source open failed".to_owned())
            } else {
                Ok(())
            }
        }

        fn poll_next(
            &mut self,
            _max_wait: Option<std::time::Duration>,
        ) -> Result<PollingSourcePoll<i32>, String> {
            self.poll_calls.fetch_add(1, Ordering::Relaxed);
            Ok(PollingSourcePoll::Finished)
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    fn source(
        environment: &ExecutionEnvironment,
        fail_open: bool,
        open_calls: Arc<AtomicUsize>,
        poll_calls: Arc<AtomicUsize>,
        close_calls: Arc<AtomicUsize>,
    ) -> flink_rs_streaming::DataStream<i32> {
        environment.from_polling_source(move || TrackingSource {
            fail_open,
            open_calls: Arc::clone(&open_calls),
            poll_calls: Arc::clone(&poll_calls),
            close_calls: Arc::clone(&close_calls),
        })
    }

    let environment = ExecutionEnvironment::new();
    let first_open_calls = Arc::new(AtomicUsize::new(0));
    let first_poll_calls = Arc::new(AtomicUsize::new(0));
    let first_close_calls = Arc::new(AtomicUsize::new(0));
    let first = source(
        &environment,
        false,
        Arc::clone(&first_open_calls),
        Arc::clone(&first_poll_calls),
        Arc::clone(&first_close_calls),
    );
    let second_open_calls = Arc::new(AtomicUsize::new(0));
    let second_poll_calls = Arc::new(AtomicUsize::new(0));
    let second_close_calls = Arc::new(AtomicUsize::new(0));
    let second = source(
        &environment,
        true,
        Arc::clone(&second_open_calls),
        Arc::clone(&second_poll_calls),
        Arc::clone(&second_close_calls),
    );
    let second_node = second.node_id();
    first.union([second]).unwrap().collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Open,
            message,
            ..
        }) if node_id == second_node && message == "second source open failed"
    ));
    assert_eq!(first_open_calls.load(Ordering::Relaxed), 1);
    assert_eq!(first_poll_calls.load(Ordering::Relaxed), 0);
    assert_eq!(first_close_calls.load(Ordering::Relaxed), 1);
    assert_eq!(second_open_calls.load(Ordering::Relaxed), 1);
    assert_eq!(second_poll_calls.load(Ordering::Relaxed), 0);
    assert_eq!(second_close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn records_keep_present_missing_and_sentinel_timestamps_through_transforms() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(2, 10),
            StreamRecord::new(3),
            StreamRecord::with_timestamp(4, i64::MIN),
        ])
        .map(|value| value * 10)
        .filter(|value| *value != 30)
        .flat_map(|value| [*value, *value + 1])
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(20, 10),
            StreamRecord::with_timestamp(21, 10),
            StreamRecord::with_timestamp(40, i64::MIN),
            StreamRecord::with_timestamp(41, i64::MIN),
        ]
    );
}

#[test]
fn timestamp_aware_sink_receives_missing_timestamp_as_none() {
    let environment = ExecutionEnvironment::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink_seen = Arc::clone(&seen);
    environment
        .from_records([StreamRecord::with_timestamp("a", 7), StreamRecord::new("b")])
        .sink_with_timestamp(move |value, timestamp| {
            sink_seen
                .lock()
                .unwrap()
                .push(((*value).to_owned(), timestamp));
            Ok::<(), std::convert::Infallible>(())
        });

    environment.execute().unwrap();

    assert_eq!(
        *seen.lock().unwrap(),
        vec![("a".to_owned(), Some(7)), ("b".to_owned(), None)]
    );
}

#[test]
fn union_round_robins_inputs_and_keeps_timestamps() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_records([StreamRecord::with_timestamp("first", 1)]);
    let second = environment.from_records([StreamRecord::with_timestamp("second", 2)]);
    let third = environment.from_records([StreamRecord::new("third")]);
    let collected = first.union([second, third]).unwrap().collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("first", 1),
            StreamRecord::with_timestamp("second", 2),
            StreamRecord::new("third"),
        ]
    );
}

#[test]
fn union_rebalances_records_when_input_parallelism_differs() {
    struct SubtaskMap(usize);

    impl RichMapFunction<i32, (i32, usize)> for SubtaskMap {
        fn map(&mut self, value: &i32) -> Result<(i32, usize), String> {
            Ok((*value, self.0))
        }
    }

    let environment = ExecutionEnvironment::new();
    let partitioned = environment
        .from_collection([('a', 1), ('b', 2), ('c', 3)])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups(KeyGroupPartitioning::new(3, 3).unwrap(), |key| *key as i32)
        .map(|(_, value)| *value);
    let two_subtask_partitioning = KeyGroupPartitioning::new(2, 3).unwrap();
    let keys_by_subtask = (0..two_subtask_partitioning.parallelism())
        .map(|subtask| {
            (b'd'..=b'z')
                .map(char::from)
                .find(|key| two_subtask_partitioning.subtask_for_hash(*key as i32) == subtask)
                .unwrap()
        })
        .collect::<Vec<_>>();
    let two_subtasks = environment
        .from_collection([
            (keys_by_subtask[0], 200),
            (keys_by_subtask[1], 201),
            (keys_by_subtask[0], 202),
            (keys_by_subtask[1], 203),
        ])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups(two_subtask_partitioning, |key| *key as i32)
        .map(|(_, value)| *value);
    let single_subtask = environment.from_collection([100, 101, 102]);
    let next_subtask = Arc::new(AtomicUsize::new(0));
    let factory_subtask = Arc::clone(&next_subtask);
    let collected = partitioned
        .union([two_subtasks, single_subtask])
        .unwrap()
        .map_rich(move || SubtaskMap(factory_subtask.fetch_add(1, Ordering::SeqCst)))
        .collect_records();

    environment.execute().unwrap();

    let single_subtask_outputs = collected
        .values()
        .unwrap()
        .into_iter()
        .filter(|record| (100..103).contains(&record.value().0))
        .map(|record| (record.value().0, record.value().1))
        .collect::<Vec<_>>();
    assert_eq!(single_subtask_outputs, vec![(100, 0), (101, 1), (102, 2)]);

    let two_subtask_outputs = collected
        .values()
        .unwrap()
        .into_iter()
        .filter(|record| (200..204).contains(&record.value().0))
        .map(|record| (record.value().0, record.value().1))
        .collect::<Vec<_>>();
    assert_eq!(
        two_subtask_outputs,
        vec![(200, 0), (201, 0), (202, 1), (203, 1)]
    );
}

#[test]
fn subpartitioned_source_waits_for_each_subpartition_watermark() {
    let environment = ExecutionEnvironment::new();
    let source = environment
        .from_subpartitioned_elements(
            vec![2, 7],
            [
                (
                    2,
                    StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 1)),
                ),
                (2, StreamElement::Watermark(Watermark::new(9))),
                (
                    7,
                    StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 2)),
                ),
                (7, StreamElement::Watermark(Watermark::new(20))),
                (
                    2,
                    StreamElement::Record(StreamRecord::with_timestamp(('x', 4), 3)),
                ),
            ],
        )
        .unwrap();
    let window_node = source
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node_id = window_node.node_id();
    let collected = window_node.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 5), 9)]
    );
    assert_eq!(
        report
            .metrics_for(window_node_id)
            .unwrap()
            .late_records_dropped(),
        1
    );
}

#[test]
fn subpartitioned_source_sends_the_final_watermark_to_every_subpartition() {
    let environment = ExecutionEnvironment::new();
    let source = environment
        .from_subpartitioned_elements(
            vec![2, 7],
            [
                (
                    2,
                    StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 1)),
                ),
                (
                    7,
                    StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 2)),
                ),
            ],
        )
        .unwrap();
    let collected = source
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();
    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 5), 9)]
    );
}

#[test]
fn subpartitioned_source_rejects_invalid_topology_and_shared_statuses() {
    let environment = ExecutionEnvironment::new();

    assert!(matches!(
        environment.from_subpartitioned_elements::<i32, _>(
            vec![],
            std::iter::empty::<(usize, StreamElement<i32>)>(),
        ),
        Err(StreamBuildError::WatermarkValve(
            flink_rs_streaming::WatermarkValveError::EmptyInputChannel { channel_index: 0 }
        ))
    ));
    assert!(matches!(
        environment.from_subpartitioned_elements::<i32, _>(
            vec![2, 2],
            std::iter::empty::<(usize, StreamElement<i32>)>(),
        ),
        Err(StreamBuildError::WatermarkValve(
            flink_rs_streaming::WatermarkValveError::DuplicateSubpartitionIndex {
                channel_index: 0,
                subpartition_index: 2
            }
        ))
    ));
    assert!(matches!(
        environment.from_subpartitioned_elements(
            vec![2, 7],
            [(3, StreamElement::Record(StreamRecord::new(1)))],
        ),
        Err(StreamBuildError::WatermarkValve(
            flink_rs_streaming::WatermarkValveError::InvalidSubpartitionIndex {
                channel_index: 0,
                subpartition_index: 3
            }
        ))
    ));
    let status_source = environment
        .from_subpartitioned_elements::<i32, _>(
            vec![2, 7],
            [(2, StreamElement::WatermarkStatus(WatermarkStatus::Idle))],
        )
        .unwrap();
    status_source.collect();
    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            operator,
            message,
            ..
        }) if operator == "CollectionSource"
            && message.contains("watermark status events are unsupported")
    ));
}

#[test]
fn single_subpartition_source_keeps_watermark_status_support() {
    let environment = ExecutionEnvironment::new();
    let source = environment
        .from_subpartitioned_elements(
            vec![9],
            [
                (
                    9,
                    StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 1)),
                ),
                (9, StreamElement::WatermarkStatus(WatermarkStatus::Idle)),
                (9, StreamElement::Watermark(Watermark::new(20))),
            ],
        )
        .unwrap();
    let collected = source
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 9)]
    );
}

#[test]
fn union_with_a_repeated_input_duplicates_its_records() {
    let environment = ExecutionEnvironment::new();
    let source = environment.from_collection([7, 8]);
    let collected = source
        .union([source.clone(), source.clone()])
        .unwrap()
        .collect();

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![7, 7, 7, 8, 8, 8]);
}

#[test]
fn union_without_other_inputs_returns_the_same_stream_node() {
    let environment = ExecutionEnvironment::new();
    let source = environment.from_collection([1]);
    let merged = source.union([]).unwrap();

    assert_eq!(source.node_id(), merged.node_id());
}

#[test]
fn union_rejects_streams_from_another_environment() {
    let left_environment = ExecutionEnvironment::new();
    let right_environment = ExecutionEnvironment::new();
    let left = left_environment.from_collection([1]);
    let right = right_environment.from_collection([2]);

    assert!(left.union([right]).is_err());
}

#[test]
fn shared_upstream_transform_runs_once_for_multiple_branches() {
    let environment = ExecutionEnvironment::new();
    let map_calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&map_calls);
    let mapped = environment.from_collection([1, 2, 3]).map(move |value| {
        count.fetch_add(1, Ordering::Relaxed);
        value * 10
    });
    let multiples_of_twenty = mapped.filter(|value| value % 20 == 0).collect();
    let other_values = mapped.filter(|value| value % 20 != 0).collect();

    assert_eq!(map_calls.load(Ordering::Relaxed), 0);
    environment.execute().unwrap();

    assert_eq!(map_calls.load(Ordering::Relaxed), 3);
    assert_eq!(multiples_of_twenty.values().unwrap(), vec![20]);
    assert_eq!(other_values.values().unwrap(), vec![10, 30]);
}

#[test]
fn plan_and_execution_ignore_transformations_that_do_not_reach_a_sink() {
    let environment = ExecutionEnvironment::new();
    let unused = environment.from_collection([99]).map(|value| value + 1);
    let active = environment.from_collection([1, 2]);
    let collected = active.collect();

    let plan = environment.execution_plan().unwrap();
    let report = environment.execute().unwrap();

    assert_eq!(plan.graph().nodes().len(), 2);
    assert_eq!(plan.graph().edges().len(), 1);
    assert!(
        plan.graph()
            .nodes()
            .iter()
            .all(|node| node.id() != unused.node_id())
    );
    assert!(report.metrics_for(unused.node_id()).is_none());
    assert_eq!(collected.values().unwrap(), vec![1, 2]);
}

#[test]
fn execution_plan_is_deterministic_and_describes_input_ports() {
    let environment = ExecutionEnvironment::new();
    let left = environment.from_collection([1]);
    let right = environment.from_collection([2]);
    let collected = left.union([right]).unwrap().collect();

    let first = environment.execution_plan().unwrap();
    let second = environment.execution_plan().unwrap();

    assert_eq!(first, second);
    assert_eq!(first.graph().nodes()[2].kind(), StreamNodeKind::Union);
    assert_eq!(
        first
            .graph()
            .edges()
            .iter()
            .filter(|edge| edge.target() == collected.node_id())
            .count(),
        1
    );
    assert!(first.to_string().contains("input 1"));
}

#[test]
fn execution_without_a_sink_returns_a_validation_error() {
    let environment = ExecutionEnvironment::new();
    let _unused = environment.from_collection([1, 2, 3]);

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::InvalidGraph(GraphValidationError::NoSinks))
    ));
}

#[test]
fn empty_collection_is_a_valid_bounded_source() {
    let environment = ExecutionEnvironment::new();
    let collected = environment.from_collection::<i32, _>([]).collect();

    let report = environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
    assert_eq!(report.node_metrics()[0].records_out(), 0);
    assert_eq!(report.node_metrics()[1].records_in(), 0);
}

#[test]
fn source_values_do_not_need_to_implement_clone() {
    struct NotClone(String);

    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection([NotClone("a".to_owned()), NotClone("b".to_owned())])
        .map(|value| value.0.clone())
        .collect();

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec!["a", "b"]);
}

#[test]
fn collecting_again_clears_values_from_the_previous_execution() {
    let environment = ExecutionEnvironment::new();
    let collected = environment.from_collection([1, 2]).collect();

    environment.execute().unwrap();
    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![1, 2]);
}

#[test]
fn try_map_errors_identify_the_operator_and_record_index() {
    let environment = ExecutionEnvironment::new();
    let mapped = environment.from_collection([2, 0, 1]).try_map(|value| {
        if *value == 0 {
            Err("division by zero")
        } else {
            Ok(10 / value)
        }
    });
    let map_node = mapped.node_id();
    let collected = mapped.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == map_node && message == "division by zero"
    ));
    assert_eq!(collected.values().unwrap(), vec![5]);
}

#[test]
fn try_flat_map_and_try_filter_preserve_timestamps_and_empty_outputs() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(1, 10),
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(3, 30),
        ])
        .try_flat_map(|value| match *value {
            1 => Ok::<_, &'static str>(vec![10, 11]),
            2 => Ok(vec![]),
            _ => Ok(vec![30]),
        })
        .try_filter(|value| Ok::<_, &'static str>(*value != 11))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(10, 10),
            StreamRecord::with_timestamp(30, 30),
        ]
    );
}

#[test]
fn try_flat_map_and_try_filter_run_with_polling_sources() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(1, 10))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(2, 20))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .try_flat_map(|value| Ok::<_, &'static str>(vec![*value, *value + 10]))
        .try_filter(|value| Ok::<_, &'static str>(*value % 2 == 0))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(12, 20),
        ]
    );
}

#[test]
fn try_flat_map_errors_identify_the_operator_and_record_index() {
    let environment = ExecutionEnvironment::new();
    let expanded = environment
        .from_collection([1, 2, 3])
        .try_flat_map(|value| {
            if *value == 2 {
                Err("cannot expand this value")
            } else {
                Ok([*value, *value])
            }
        });
    let node_id = expanded.node_id();
    expanded.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if failed_node == node_id && message == "cannot expand this value"
    ));
}

#[test]
fn try_filter_errors_identify_the_operator_and_record_index() {
    let environment = ExecutionEnvironment::new();
    let filtered = environment.from_collection([1, 2, 3]).try_filter(|value| {
        if *value == 2 {
            Err("cannot inspect this value")
        } else {
            Ok(true)
        }
    });
    let node_id = filtered.node_id();
    filtered.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if failed_node == node_id && message == "cannot inspect this value"
    ));
}

#[test]
fn mapper_panics_are_returned_as_operator_failures() {
    let environment = ExecutionEnvironment::new();
    let mapped = environment
        .from_collection([1])
        .map(|_| -> i32 { panic!("bad record") });
    let map_node = mapped.node_id();
    mapped.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == map_node && message == "bad record"
    ));
}

#[derive(Clone)]
struct RecordingSink {
    events: Arc<Mutex<Vec<String>>>,
    fail_on_value: Option<i32>,
}

impl SinkFunction<i32> for RecordingSink {
    fn open(&self) -> Result<(), String> {
        self.events.lock().unwrap().push("open".to_owned());
        Ok(())
    }

    fn invoke(&self, value: &i32, timestamp: Option<i64>) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("record:{value}:{timestamp:?}"));
        if self.fail_on_value == Some(*value) {
            Err(format!("rejected {value}"))
        } else {
            Ok(())
        }
    }

    fn close(&self) -> Result<(), String> {
        self.events.lock().unwrap().push("close".to_owned());
        Ok(())
    }
}

#[test]
fn sink_lifecycle_runs_once_around_its_records() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    environment
        .from_records([StreamRecord::with_timestamp(3, 17), StreamRecord::new(4)])
        .sink_function(RecordingSink {
            events: Arc::clone(&events),
            fail_on_value: None,
        });

    environment.execute().unwrap();

    assert_eq!(
        *events.lock().unwrap(),
        vec!["open", "record:3:Some(17)", "record:4:None", "close"]
    );
}

#[test]
fn sink_close_runs_after_a_record_failure() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let sink = environment.from_collection([7, 8]);
    let sink_node = sink
        .sink_function(RecordingSink {
            events: Arc::clone(&events),
            fail_on_value: Some(7),
        })
        .node_id();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == sink_node && message == "rejected 7"
    ));
    assert_eq!(
        *events.lock().unwrap(),
        vec!["open", "record:7:None", "close"]
    );
}

#[test]
fn sink_process_and_close_failures_are_both_reported() {
    struct ProcessAndCloseFailureSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for ProcessAndCloseFailureSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Err("cannot process".to_owned())
        }

        fn close(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err("cannot close".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let sink_closes = Arc::new(AtomicUsize::new(0));
    let source = environment.from_collection([1]);
    let sink_node = source
        .sink_function(ProcessAndCloseFailureSink(Arc::clone(&sink_closes)))
        .node_id();

    let error = environment.execute().unwrap_err();

    let ExecutionError::MultipleFailures {
        primary,
        additional,
    } = &error
    else {
        panic!("expected the process and close failures to be reported");
    };
    assert!(matches!(
        primary.as_ref(),
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        } if *node_id == sink_node && message == "cannot process"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }] if *node_id == sink_node && message == "cannot close"
    ));
    assert!(error.to_string().contains("cannot process"));
    assert!(error.to_string().contains("cannot close"));
    assert_eq!(sink_closes.load(Ordering::Relaxed), 1);
}

#[test]
fn sink_open_failure_stops_before_records_and_close() {
    struct OpenFailureSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for OpenFailureSink {
        fn open(&self) -> Result<(), String> {
            Err("cannot open".to_owned())
        }

        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let source = environment.from_collection([1]);
    let sink_node = source
        .sink_function(OpenFailureSink(Arc::clone(&calls)))
        .node_id();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Open,
            message,
            ..
        }) if node_id == sink_node && message == "cannot open"
    ));
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[test]
fn sink_close_failure_is_returned_after_successful_records() {
    struct CloseFailureSink;

    impl SinkFunction<i32> for CloseFailureSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            Err("cannot close".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source = environment.from_collection([1]);
    let sink_node = source.sink_function(CloseFailureSink).node_id();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }) if node_id == sink_node && message == "cannot close"
    ));
}

#[test]
fn for_each_supports_mutable_state_without_cloning_records() {
    let environment = ExecutionEnvironment::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink_seen = Arc::clone(&seen);
    environment
        .from_collection([1, 2, 3])
        .for_each(move |value| sink_seen.lock().unwrap().push(*value));

    environment.execute().unwrap();

    assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);
}

#[test]
fn keyed_reduce_emits_the_running_value_for_each_key() {
    let environment = ExecutionEnvironment::new();
    let keyed = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 1), 10),
            StreamRecord::with_timestamp(('b', 10), 20),
            StreamRecord::with_timestamp(('a', 3), 30),
            StreamRecord::with_timestamp(('a', 5), 40),
        ])
        .key_by(|(key, _)| *key);
    let reduced = keyed.reduce(|previous, current| (previous.0, previous.1 + current.1));
    let collected = reduced.collect_records();
    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 1), 10),
            StreamRecord::with_timestamp(('b', 10), 20),
            StreamRecord::with_timestamp(('a', 4), 30),
            StreamRecord::with_timestamp(('a', 9), 40),
        ]
    );
    assert_eq!(
        report.plan().graph().nodes()[1].kind(),
        StreamNodeKind::KeyBy
    );
    assert_eq!(
        report.plan().graph().nodes()[2].kind(),
        StreamNodeKind::Reduce
    );
    assert_eq!(
        report.metrics_for(reduced.node_id()).unwrap().records_in(),
        4
    );
    assert_eq!(
        report.metrics_for(reduced.node_id()).unwrap().records_out(),
        4
    );
}

fn assert_keyed_transform_failure<T>(
    environment: ExecutionEnvironment,
    stream: DataStream<T>,
    expected_operator: &str,
    expected_record_index: usize,
    expected_message: &str,
) where
    T: Send + Sync + 'static,
{
    stream.sink(|_| Ok::<(), std::convert::Infallible>(()));
    let expected_node = environment
        .execution_plan()
        .unwrap()
        .graph()
        .nodes()
        .iter()
        .find(|node| node.name() == expected_operator)
        .unwrap_or_else(|| panic!("missing {expected_operator} node"))
        .id();

    let result = environment.execute();
    assert!(
        matches!(
            &result,
            Err(ExecutionError::OperatorFailed {
                node_id: failed_node,
                stage: OperatorStage::Process,
                record_index: Some(record_index),
                operator,
                message,
                ..
            }) if *failed_node == expected_node
                && operator == expected_operator
                && *record_index == expected_record_index
                && message == expected_message
        ),
        "unexpected keyed transform result: {result:?}"
    );
}

#[test]
fn keyed_stream_value_transforms_preserve_timestamps() {
    let environment = ExecutionEnvironment::new();
    let keyed = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 1), 10),
            StreamRecord::with_timestamp(('b', 2), 20),
            StreamRecord::with_timestamp(('a', 3), 30),
        ])
        .key_by(|(key, _)| *key);
    let mapped = keyed.clone().map(|(_, value)| value * 2).collect_records();
    let flat_mapped = keyed
        .clone()
        .flat_map(|(_, value)| [*value, *value + 10])
        .collect_records();
    let filtered = keyed.filter(|(_, value)| value % 2 == 1).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2, 10),
            StreamRecord::with_timestamp(4, 20),
            StreamRecord::with_timestamp(6, 30),
        ]
    );
    assert_eq!(
        flat_mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 10),
            StreamRecord::with_timestamp(11, 10),
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(12, 20),
            StreamRecord::with_timestamp(3, 30),
            StreamRecord::with_timestamp(13, 30),
        ]
    );
    assert_eq!(
        filtered.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 1), 10),
            StreamRecord::with_timestamp(('a', 3), 30),
        ]
    );
}

#[test]
fn keyed_value_transforms_accept_non_hashable_keys() {
    struct NonHashableKey;

    let environment = ExecutionEnvironment::new();
    let keyed = environment
        .from_collection([1, 2])
        .key_by(|_| NonHashableKey);
    let mapped = keyed.clone().map(|value| value * 2).collect();
    let try_mapped = keyed
        .clone()
        .try_map(|value| Ok::<_, std::convert::Infallible>(value * 3))
        .collect();
    let map_events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&map_events);
    let rich_mapped = keyed
        .clone()
        .map_rich(move || LifecycleRichMap {
            calls: 0,
            events: Arc::clone(&factory_events),
        })
        .collect();
    let flat_mapped = keyed
        .clone()
        .flat_map(|value| [*value, *value + 10])
        .collect();
    let try_flat_mapped = keyed
        .clone()
        .try_flat_map(|value| Ok::<_, std::convert::Infallible>([*value * 2]))
        .collect();
    let flat_map_events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&flat_map_events);
    let rich_flat_mapped = keyed
        .clone()
        .flat_map_rich(move || DuplicateRichFlatMap {
            events: Arc::clone(&factory_events),
        })
        .collect();
    let filtered = keyed.clone().filter(|value| value % 2 == 1).collect();
    let try_filtered = keyed
        .clone()
        .try_filter(|value| Ok::<_, std::convert::Infallible>(value % 2 == 0))
        .collect();
    let filter_events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&filter_events);
    let rich_filtered = keyed
        .filter_rich(move || EvenRichFilter {
            events: Arc::clone(&factory_events),
        })
        .collect();

    environment.execute().unwrap();

    assert_eq!(mapped.values().unwrap(), vec![2, 4]);
    assert_eq!(try_mapped.values().unwrap(), vec![3, 6]);
    assert_eq!(rich_mapped.values().unwrap(), vec![2, 4]);
    assert_eq!(flat_mapped.values().unwrap(), vec![1, 11, 2, 12]);
    assert_eq!(try_flat_mapped.values().unwrap(), vec![2, 4]);
    assert_eq!(rich_flat_mapped.values().unwrap(), vec![1, 2, 2, 3]);
    assert_eq!(filtered.values().unwrap(), vec![1]);
    assert_eq!(try_filtered.values().unwrap(), vec![2]);
    assert_eq!(rich_filtered.values().unwrap(), vec![2]);
}

#[test]
fn keyed_filters_preserve_watermarks_for_downstream_windows() {
    let environment = ExecutionEnvironment::new();
    let filtered = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('b', 2), 11)),
            StreamElement::Watermark(Watermark::new(19)),
        ])
        .key_by(|(key, _)| *key)
        .filter(|(_, value)| *value == 1)
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        filtered.values().unwrap(),
        vec![StreamRecord::with_timestamp(('a', 1), 9)]
    );
}

#[test]
fn keyed_stream_fallible_transforms_report_record_errors() {
    let map_environment = ExecutionEnvironment::new();
    let map = map_environment
        .from_collection([1, 2])
        .key_by(|value| value % 2)
        .try_map(|value| {
            if *value == 2 {
                Err("keyed map failed")
            } else {
                Ok(*value)
            }
        });
    assert_keyed_transform_failure(map_environment, map, "Map", 1, "keyed map failed");

    let flat_map_environment = ExecutionEnvironment::new();
    let flat_map = flat_map_environment
        .from_collection([1, 2])
        .key_by(|value| value % 2)
        .try_flat_map(|value| {
            if *value == 2 {
                Err("keyed flat-map failed")
            } else {
                Ok(vec![*value])
            }
        });
    assert_keyed_transform_failure(
        flat_map_environment,
        flat_map,
        "FlatMap",
        1,
        "keyed flat-map failed",
    );

    let filter_environment = ExecutionEnvironment::new();
    let filter = filter_environment
        .from_collection([1, 2])
        .key_by(|value| value % 2)
        .try_filter(|value| {
            if *value == 2 {
                Err("keyed filter failed")
            } else {
                Ok(true)
            }
        });
    assert_keyed_transform_failure(
        filter_environment,
        filter,
        "Filter",
        1,
        "keyed filter failed",
    );
}

#[test]
fn keyed_rich_transforms_run_their_lifecycle_hooks() {
    let map_environment = ExecutionEnvironment::new();
    let map_events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&map_events);
    let mapped = map_environment
        .from_records([
            StreamRecord::with_timestamp(1, 10),
            StreamRecord::with_timestamp(3, 30),
        ])
        .key_by(|_| 0)
        .map_rich(move || LifecycleRichMap {
            calls: 0,
            events: Arc::clone(&factory_events),
        })
        .collect_records();

    map_environment.execute().unwrap();

    assert_eq!(
        mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2, 10),
            StreamRecord::with_timestamp(5, 30),
        ]
    );
    assert_eq!(
        *map_events.lock().unwrap(),
        vec!["map.open", "map.process", "map.process", "map.close"]
    );

    let flat_map_environment = ExecutionEnvironment::new();
    let flat_map_events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&flat_map_events);
    let flat_mapped = flat_map_environment
        .from_records([StreamRecord::with_timestamp(2, 20)])
        .key_by(|_| 0)
        .flat_map_rich(move || DuplicateRichFlatMap {
            events: Arc::clone(&factory_events),
        })
        .collect_records();

    flat_map_environment.execute().unwrap();

    assert_eq!(
        flat_mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(3, 20),
        ]
    );
    assert_eq!(
        *flat_map_events.lock().unwrap(),
        vec!["flat_map.open", "flat_map.process", "flat_map.close"]
    );

    let filter_environment = ExecutionEnvironment::new();
    let filter_events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&filter_events);
    let filtered = filter_environment
        .from_records([
            StreamRecord::with_timestamp(1, 10),
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(4, 40),
        ])
        .key_by(|_| 0)
        .filter_rich(move || EvenRichFilter {
            events: Arc::clone(&factory_events),
        })
        .collect_records();

    filter_environment.execute().unwrap();

    assert_eq!(
        filtered.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(4, 40),
        ]
    );
    assert_eq!(
        *filter_events.lock().unwrap(),
        vec![
            "filter.open",
            "filter.process",
            "filter.process",
            "filter.process",
            "filter.close",
        ]
    );
}

#[test]
fn keyed_rich_transforms_run_in_polling_graphs() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(1, 10))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(2, 20))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let keyed = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|_| "all");

    let map_events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&map_events);
    let mapped = keyed
        .clone()
        .map_rich(move || LifecycleRichMap {
            calls: 0,
            events: Arc::clone(&factory_events),
        })
        .collect_records();

    let flat_map_events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&flat_map_events);
    let flat_mapped = keyed
        .clone()
        .flat_map_rich(move || DuplicateRichFlatMap {
            events: Arc::clone(&factory_events),
        })
        .collect_records();

    let filter_events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&filter_events);
    let filtered = keyed
        .filter_rich(move || EvenRichFilter {
            events: Arc::clone(&factory_events),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2, 10),
            StreamRecord::with_timestamp(4, 20),
        ]
    );
    assert_eq!(
        flat_mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 10),
            StreamRecord::with_timestamp(2, 10),
            StreamRecord::with_timestamp(2, 20),
            StreamRecord::with_timestamp(3, 20),
        ]
    );
    assert_eq!(
        filtered.values().unwrap(),
        vec![StreamRecord::with_timestamp(2, 20)]
    );
    assert_eq!(
        *map_events.lock().unwrap(),
        vec!["map.open", "map.process", "map.process", "map.close"]
    );
    assert_eq!(
        *flat_map_events.lock().unwrap(),
        vec![
            "flat_map.open",
            "flat_map.process",
            "flat_map.process",
            "flat_map.close"
        ]
    );
    assert_eq!(
        *filter_events.lock().unwrap(),
        vec![
            "filter.open",
            "filter.process",
            "filter.process",
            "filter.close"
        ]
    );
}

#[test]
fn keyed_min_by_keeps_the_first_value_on_ties_per_key() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 5, "high"), 10),
            StreamRecord::with_timestamp(('b', 4, "other"), 20),
            StreamRecord::with_timestamp(('a', 2, "first min"), 30),
            StreamRecord::with_timestamp(('a', 2, "second min"), 40),
            StreamRecord::with_timestamp(('b', 3, "lower"), 50),
        ])
        .key_by(|(key, _, _)| *key)
        .min_by(|(_, value, _)| *value, true)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 5, "high"), 10),
            StreamRecord::with_timestamp(('b', 4, "other"), 20),
            StreamRecord::with_timestamp(('a', 2, "first min"), 30),
            StreamRecord::with_timestamp(('a', 2, "first min"), 40),
            StreamRecord::with_timestamp(('b', 3, "lower"), 50),
        ]
    );
}

#[test]
fn keyed_max_by_keeps_the_last_value_on_ties_per_key() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 1, "low"), 10),
            StreamRecord::with_timestamp(('b', 4, "other"), 20),
            StreamRecord::with_timestamp(('a', 7, "first max"), 30),
            StreamRecord::with_timestamp(('a', 7, "last max"), 40),
            StreamRecord::with_timestamp(('b', 2, "lower"), 50),
        ])
        .key_by(|(key, _, _)| *key)
        .max_by(|(_, value, _)| *value, false)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 1, "low"), 10),
            StreamRecord::with_timestamp(('b', 4, "other"), 20),
            StreamRecord::with_timestamp(('a', 7, "first max"), 30),
            StreamRecord::with_timestamp(('a', 7, "last max"), 40),
            StreamRecord::with_timestamp(('b', 4, "other"), 50),
        ]
    );
}

#[test]
fn keyed_min_by_can_keep_the_last_value_on_ties() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 2, "first min"), 10),
            StreamRecord::with_timestamp(('a', 2, "last min"), 20),
        ])
        .key_by(|(key, _, _)| *key)
        .min_by(|(_, value, _)| *value, false)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 2, "first min"), 10),
            StreamRecord::with_timestamp(('a', 2, "last min"), 20),
        ]
    );
}

#[test]
fn keyed_max_by_can_keep_the_first_value_on_ties() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 7, "first max"), 10),
            StreamRecord::with_timestamp(('a', 7, "last max"), 20),
        ])
        .key_by(|(key, _, _)| *key)
        .max_by(|(_, value, _)| *value, true)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 7, "first max"), 10),
            StreamRecord::with_timestamp(('a', 7, "first max"), 20),
        ]
    );
}

#[test]
fn fallible_keyed_extrema_report_selector_errors_with_record_context() {
    let min_environment = ExecutionEnvironment::new();
    let min = min_environment
        .from_collection([('a', 0), ('a', 2)])
        .key_by(|(key, _)| *key)
        .try_min_by(
            |(_, value)| {
                if *value == 0 {
                    Err("minimum selector failed")
                } else {
                    Ok(*value)
                }
            },
            true,
        );
    let min_node = min.node_id();
    min.collect();

    assert!(matches!(
        min_environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == min_node && message == "minimum selector failed"
    ));

    let max_environment = ExecutionEnvironment::new();
    let max = max_environment
        .from_collection([('a', 2), ('a', 0)])
        .key_by(|(key, _)| *key)
        .try_max_by(
            |(_, value)| {
                if *value == 0 {
                    Err("maximum selector failed")
                } else {
                    Ok(*value)
                }
            },
            false,
        );
    let max_node = max.node_id();
    max.collect();

    assert!(matches!(
        max_environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == max_node && message == "maximum selector failed"
    ));
}

#[test]
fn keyed_extrema_support_non_clone_values() {
    struct Value {
        key: char,
        score: i32,
        label: &'static str,
    }

    let environment = ExecutionEnvironment::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink_seen = Arc::clone(&seen);
    environment
        .from_collection([
            Value {
                key: 'x',
                score: 8,
                label: "high",
            },
            Value {
                key: 'y',
                score: 3,
                label: "other key",
            },
            Value {
                key: 'x',
                score: 1,
                label: "minimum",
            },
        ])
        .key_by(|value| value.key)
        .min_by(|value| value.score, true)
        .for_each(move |value| {
            sink_seen
                .lock()
                .unwrap()
                .push((value.key, value.score, value.label));
        });

    environment.execute().unwrap();

    assert_eq!(
        *seen.lock().unwrap(),
        vec![('x', 8, "high"), ('y', 3, "other key"), ('x', 1, "minimum")]
    );
}

#[test]
fn window_extrema_support_first_and_last_tie_policies() {
    let environment = ExecutionEnvironment::new();
    let records = vec![
        StreamRecord::with_timestamp(('x', 1, "first minimum"), 1),
        StreamRecord::with_timestamp(('y', 5, "other key"), 2),
        StreamRecord::with_timestamp(('x', 1, "last minimum"), 3),
        StreamRecord::with_timestamp(('x', 9, "first maximum"), 4),
        StreamRecord::with_timestamp(('x', 9, "last maximum"), 5),
        StreamRecord::with_timestamp(('x', 5, "middle"), 6),
    ];
    let first_minimum = environment
        .from_records(records.clone())
        .key_by(|(key, _, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .min_by(|(_, score, _)| *score, true)
        .collect_records();
    let last_minimum = environment
        .from_records(records.clone())
        .key_by(|(key, _, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .min_by(|(_, score, _)| *score, false)
        .collect_records();
    let first_maximum = environment
        .from_records(records.clone())
        .key_by(|(key, _, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .max_by(|(_, score, _)| *score, true)
        .collect_records();
    let last_maximum = environment
        .from_records(records)
        .key_by(|(key, _, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .max_by(|(_, score, _)| *score, false)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        first_minimum.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 1, "first minimum"), 9),
            StreamRecord::with_timestamp(('y', 5, "other key"), 9),
        ]
    );
    assert_eq!(
        last_minimum.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 1, "last minimum"), 9),
            StreamRecord::with_timestamp(('y', 5, "other key"), 9),
        ]
    );
    assert_eq!(
        first_maximum.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 9, "first maximum"), 9),
            StreamRecord::with_timestamp(('y', 5, "other key"), 9),
        ]
    );
    assert_eq!(
        last_maximum.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 9, "last maximum"), 9),
            StreamRecord::with_timestamp(('y', 5, "other key"), 9),
        ]
    );
}

#[test]
fn window_extrema_preserve_tie_order_when_sessions_merge() {
    let environment = ExecutionEnvironment::new();
    let records = vec![
        StreamRecord::with_timestamp(('x', 4, "first arrival"), 20),
        StreamRecord::with_timestamp(('x', 4, "second arrival"), 0),
        StreamRecord::with_timestamp(('x', 4, "last arrival"), 10),
    ];
    let first = environment
        .from_records(records.clone())
        .key_by(|(key, _, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .min_by(|(_, score, _)| *score, true)
        .collect_records();
    let last = environment
        .from_records(records)
        .key_by(|(key, _, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .max_by(|(_, score, _)| *score, false)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        first.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 4, "first arrival"), 29)]
    );
    assert_eq!(
        last.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 4, "last arrival"), 29)]
    );
}

#[test]
fn window_extrema_keep_independent_state_for_overlapping_windows() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 5, "early"), 4),
            StreamRecord::with_timestamp(('x', 1, "late"), 8),
        ])
        .key_by(|(key, _, _)| *key)
        .window(SlidingEventTimeWindows::new(10, 5, 0).unwrap())
        .min_by(|(_, score, _)| *score, true)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 5, "early"), 4),
            StreamRecord::with_timestamp(('x', 1, "late"), 9),
            StreamRecord::with_timestamp(('x', 1, "late"), 14),
        ]
    );
}

#[test]
fn fallible_window_extrema_report_selector_errors_with_record_context() {
    let min_environment = ExecutionEnvironment::new();
    let minimum = min_environment
        .from_records([
            StreamRecord::with_timestamp(('x', 5), 1),
            StreamRecord::with_timestamp(('x', 0), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .try_min_by(
            |(_, score)| {
                if *score == 0 {
                    Err("minimum selector failed")
                } else {
                    Ok(*score)
                }
            },
            true,
        );
    let minimum_node = minimum.node_id();
    minimum.collect_records();

    assert!(matches!(
        min_environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == minimum_node && message == "minimum selector failed"
    ));

    let max_environment = ExecutionEnvironment::new();
    let maximum = max_environment
        .from_records([
            StreamRecord::with_timestamp(('x', 5), 1),
            StreamRecord::with_timestamp(('x', 0), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .try_max_by(
            |(_, score)| {
                if *score == 0 {
                    Err("maximum selector failed")
                } else {
                    Ok(*score)
                }
            },
            false,
        );
    let maximum_node = maximum.node_id();
    maximum.collect_records();

    assert!(matches!(
        max_environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == maximum_node && message == "maximum selector failed"
    ));
}

#[test]
fn window_extrema_support_non_clone_values() {
    struct Value {
        key: char,
        score: i32,
        label: &'static str,
    }

    let environment = ExecutionEnvironment::new();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let sink_seen = Arc::clone(&seen);
    environment
        .from_records([
            StreamRecord::with_timestamp(
                Value {
                    key: 'x',
                    score: 8,
                    label: "high",
                },
                1,
            ),
            StreamRecord::with_timestamp(
                Value {
                    key: 'x',
                    score: 1,
                    label: "minimum",
                },
                2,
            ),
        ])
        .key_by(|value| value.key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .min_by(|value| value.score, true)
        .for_each(move |value| {
            sink_seen
                .lock()
                .unwrap()
                .push((value.key, value.score, value.label));
        });

    environment.execute().unwrap();

    assert_eq!(*seen.lock().unwrap(), vec![('x', 1, "minimum")]);
}

#[test]
fn window_extrema_run_in_polling_graphs() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 4, "first"),
                1,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 4, "last"),
                2,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(9))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .max_by(|(_, score, _)| *score, false)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 4, "last"), 9)]
    );
}

#[test]
fn window_extrema_run_in_processing_time_windows() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 5);
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 100),
            StreamRecord::with_timestamp(('x', 4), 200),
        ])
        .key_by(|(key, _)| *key)
        .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .trigger(EveryTwoElements)
        .unwrap()
        .max_by(|(_, score)| *score, false)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 4), 9)]
    );
}

#[derive(Default)]
struct AverageAccumulator {
    key: Option<char>,
    sum: i64,
    count: usize,
}

struct AverageAggregate {
    merge_calls: Arc<AtomicUsize>,
}

impl AggregateFunction<(char, i32), AverageAccumulator, (char, f64)> for AverageAggregate {
    fn create_accumulator(&self) -> AverageAccumulator {
        AverageAccumulator::default()
    }

    fn add(&self, value: &(char, i32), mut accumulator: AverageAccumulator) -> AverageAccumulator {
        accumulator.key = Some(value.0);
        accumulator.sum += i64::from(value.1);
        accumulator.count += 1;
        accumulator
    }

    fn get_result(&self, accumulator: &AverageAccumulator) -> (char, f64) {
        (
            accumulator.key.expect("an emitted window has a key"),
            accumulator.sum as f64 / accumulator.count as f64,
        )
    }

    fn merge(&self, left: AverageAccumulator, right: AverageAccumulator) -> AverageAccumulator {
        self.merge_calls.fetch_add(1, Ordering::Relaxed);
        AverageAccumulator {
            key: left.key.or(right.key),
            sum: left.sum + right.sum,
            count: left.count + right.count,
        }
    }
}

#[derive(Clone, Copy)]
enum AggregateFailure {
    NoFailure,
    Create,
    AddValue(i32),
    Merge,
    Result,
}

struct FallibleAverageAggregate {
    failure: AggregateFailure,
}

impl TryAggregateFunction<(char, i32), AverageAccumulator, (char, f64)>
    for FallibleAverageAggregate
{
    type Error = &'static str;

    fn create_accumulator(&self) -> Result<AverageAccumulator, Self::Error> {
        if matches!(self.failure, AggregateFailure::Create) {
            Err("aggregate create failed")
        } else {
            Ok(AverageAccumulator::default())
        }
    }

    fn add(
        &self,
        value: &(char, i32),
        mut accumulator: AverageAccumulator,
    ) -> Result<AverageAccumulator, Self::Error> {
        if matches!(self.failure, AggregateFailure::AddValue(expected) if value.1 == expected) {
            return Err("aggregate add failed");
        }
        accumulator.key = Some(value.0);
        accumulator.sum += i64::from(value.1);
        accumulator.count += 1;
        Ok(accumulator)
    }

    fn get_result(&self, accumulator: &AverageAccumulator) -> Result<(char, f64), Self::Error> {
        if matches!(self.failure, AggregateFailure::Result) {
            return Err("aggregate result failed");
        }
        Ok((
            accumulator.key.expect("an emitted window has a key"),
            accumulator.sum as f64 / accumulator.count as f64,
        ))
    }

    fn merge(
        &self,
        left: AverageAccumulator,
        right: AverageAccumulator,
    ) -> Result<AverageAccumulator, Self::Error> {
        if matches!(self.failure, AggregateFailure::Merge) {
            return Err("aggregate merge failed");
        }
        Ok(AverageAccumulator {
            key: left.key.or(right.key),
            sum: left.sum + right.sum,
            count: left.count + right.count,
        })
    }
}

fn assert_try_aggregate_failure<A>(
    assigner: A,
    failure: AggregateFailure,
    records: Vec<StreamRecord<(char, i32)>>,
    expected_record_index: Option<usize>,
    expected_message: &str,
) where
    A: EventTimeWindowAssigner<(char, i32)>,
{
    let environment = ExecutionEnvironment::new();
    let aggregate = environment
        .from_records(records)
        .key_by(|(key, _)| *key)
        .window(assigner)
        .try_aggregate(FallibleAverageAggregate { failure });
    let aggregate_node = aggregate.node_id();
    aggregate.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index,
            message,
            ..
        }) if node_id == aggregate_node
            && record_index == expected_record_index
            && message == expected_message
    ));
}

struct LifecycleAggregate {
    add_calls: usize,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl RichAggregateFunction<(char, i32), AverageAccumulator, (char, f64)> for LifecycleAggregate {
    fn open(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("aggregate.open");
        Ok(())
    }

    fn create_accumulator(&mut self) -> Result<AverageAccumulator, String> {
        self.events.lock().unwrap().push("aggregate.create");
        Ok(AverageAccumulator::default())
    }

    fn add(
        &mut self,
        value: &(char, i32),
        mut accumulator: AverageAccumulator,
    ) -> Result<AverageAccumulator, String> {
        self.add_calls += 1;
        self.events.lock().unwrap().push("aggregate.add");
        accumulator.key = Some(value.0);
        accumulator.sum += i64::from(value.1 + self.add_calls as i32);
        accumulator.count += 1;
        Ok(accumulator)
    }

    fn get_result(&mut self, accumulator: &AverageAccumulator) -> Result<(char, f64), String> {
        self.events.lock().unwrap().push("aggregate.result");
        Ok((
            accumulator.key.expect("an emitted window has a key"),
            accumulator.sum as f64 / accumulator.count as f64,
        ))
    }

    fn merge(
        &mut self,
        left: AverageAccumulator,
        right: AverageAccumulator,
    ) -> Result<AverageAccumulator, String> {
        self.events.lock().unwrap().push("aggregate.merge");
        Ok(AverageAccumulator {
            key: left.key.or(right.key),
            sum: left.sum + right.sum,
            count: left.count + right.count,
        })
    }

    fn close(&mut self) -> Result<(), String> {
        self.events.lock().unwrap().push("aggregate.close");
        Ok(())
    }
}

#[test]
fn window_aggregate_supports_distinct_accumulator_and_result_types() {
    let environment = ExecutionEnvironment::new();
    let merge_calls = Arc::new(AtomicUsize::new(0));
    let aggregate = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 4), 1),
            StreamRecord::with_timestamp(('b', 10), 2),
            StreamRecord::with_timestamp(('a', 6), 3),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .aggregate(AverageAggregate {
            merge_calls: Arc::clone(&merge_calls),
        });
    let aggregate_node = aggregate.node_id();
    let collected = aggregate.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 5.0), 9),
            StreamRecord::with_timestamp(('b', 10.0), 9),
        ]
    );
    assert_eq!(merge_calls.load(Ordering::Relaxed), 0);
    assert_eq!(
        report
            .plan()
            .graph()
            .nodes()
            .iter()
            .find(|node| node.id() == aggregate_node)
            .unwrap()
            .kind(),
        StreamNodeKind::WindowAggregate
    );

    environment.execute().unwrap();
    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 5.0), 9),
            StreamRecord::with_timestamp(('b', 10.0), 9),
        ]
    );
}

#[test]
fn window_aggregate_merges_accumulators_for_touching_sessions() {
    let environment = ExecutionEnvironment::new();
    let merge_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 4), 0),
            StreamRecord::with_timestamp(('x', 8), 20),
            StreamRecord::with_timestamp(('x', 6), 10),
        ])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .aggregate(AverageAggregate {
            merge_calls: Arc::clone(&merge_calls),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 6.0), 29)]
    );
    assert_eq!(merge_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn window_aggregate_runs_in_polling_graphs() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 4),
                2,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(9))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .aggregate(AverageAggregate {
            merge_calls: Arc::new(AtomicUsize::new(0)),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3.0), 9)]
    );
}

#[test]
fn window_aggregate_on_empty_input_emits_no_values() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection::<(char, i32), _>([])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .aggregate(AverageAggregate {
            merge_calls: Arc::new(AtomicUsize::new(0)),
        })
        .collect_records();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
}

#[test]
fn try_window_aggregate_reports_record_and_timer_failures() {
    assert_try_aggregate_failure(
        TumblingEventTimeWindows::new(10, 0).unwrap(),
        AggregateFailure::Create,
        vec![StreamRecord::with_timestamp(('x', 1), 1)],
        Some(0),
        "aggregate create failed",
    );
    assert_try_aggregate_failure(
        TumblingEventTimeWindows::new(10, 0).unwrap(),
        AggregateFailure::AddValue(2),
        vec![
            StreamRecord::with_timestamp(('x', 1), 1),
            StreamRecord::with_timestamp(('x', 2), 2),
        ],
        Some(1),
        "aggregate add failed",
    );
    assert_try_aggregate_failure(
        EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap(),
        AggregateFailure::Merge,
        vec![
            StreamRecord::with_timestamp(('x', 1), 0),
            StreamRecord::with_timestamp(('x', 2), 20),
            StreamRecord::with_timestamp(('x', 3), 10),
        ],
        Some(2),
        "aggregate merge failed",
    );
    assert_try_aggregate_failure(
        TumblingEventTimeWindows::new(10, 0).unwrap(),
        AggregateFailure::Result,
        vec![StreamRecord::with_timestamp(('x', 1), 1)],
        None,
        "aggregate result failed",
    );
}

#[test]
fn try_window_aggregate_runs_in_polling_graphs() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 4),
                2,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(9))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .try_aggregate(FallibleAverageAggregate {
            failure: AggregateFailure::NoFailure,
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3.0), 9)]
    );
}

#[test]
fn try_window_aggregate_reports_polling_timer_failures_without_record_index() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(9))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let aggregate = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .try_aggregate(FallibleAverageAggregate {
            failure: AggregateFailure::Result,
        });
    let aggregate_node = aggregate.node_id();
    aggregate.collect_records();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if node_id == aggregate_node && message == "aggregate result failed"
    ));
}

#[test]
fn processing_time_window_aggregate_emits_the_triggered_result_type() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 5);
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 100),
            StreamRecord::with_timestamp(('x', 4), 200),
        ])
        .key_by(|(key, _)| *key)
        .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .trigger(EveryTwoElements)
        .unwrap()
        .aggregate(AverageAggregate {
            merge_calls: Arc::new(AtomicUsize::new(0)),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3.0), 9)]
    );
}

#[test]
fn rich_window_aggregate_has_fresh_state_and_lifecycle_per_execution() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let aggregate_factory_calls = Arc::clone(&factory_calls);
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 4), 1),
            StreamRecord::with_timestamp(('x', 6), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .aggregate_rich(move || {
            aggregate_factory_calls.fetch_add(1, Ordering::SeqCst);
            LifecycleAggregate {
                add_calls: 0,
                events: Arc::clone(&factory_events),
            }
        })
        .collect_records();
    let expected = vec![StreamRecord::with_timestamp(('x', 6.5), 9)];

    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 1);
    assert_eq!(collected.values().unwrap(), expected);
    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 2);
    assert_eq!(collected.values().unwrap(), expected);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "aggregate.open",
            "aggregate.create",
            "aggregate.add",
            "aggregate.add",
            "aggregate.result",
            "aggregate.close",
            "aggregate.open",
            "aggregate.create",
            "aggregate.add",
            "aggregate.add",
            "aggregate.result",
            "aggregate.close",
        ]
    );
}

#[test]
fn rich_window_aggregate_runs_in_polling_graphs() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 4),
                2,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(9))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let events = Arc::new(Mutex::new(Vec::new()));
    let aggregate_events = Arc::clone(&events);
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .aggregate_rich(move || LifecycleAggregate {
            add_calls: 0,
            events: Arc::clone(&aggregate_events),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 4.5), 9)]
    );
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "aggregate.open",
            "aggregate.create",
            "aggregate.add",
            "aggregate.add",
            "aggregate.result",
            "aggregate.close",
        ]
    );
}

#[test]
fn rich_window_aggregate_closes_and_reports_process_and_close_failures() {
    struct FailingAggregate {
        close_calls: Arc<AtomicUsize>,
    }

    impl RichAggregateFunction<i32, i32, i32> for FailingAggregate {
        fn create_accumulator(&mut self) -> Result<i32, String> {
            Ok(0)
        }

        fn add(&mut self, value: &i32, accumulator: i32) -> Result<i32, String> {
            if *value == 2 {
                Err("rich aggregate add failed".to_owned())
            } else {
                Ok(accumulator + value)
            }
        }

        fn get_result(&mut self, accumulator: &i32) -> Result<i32, String> {
            Ok(*accumulator)
        }

        fn merge(&mut self, left: i32, right: i32) -> Result<i32, String> {
            Ok(left + right)
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Err("rich aggregate close failed".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let aggregate_close_calls = Arc::clone(&close_calls);
    let aggregate = environment
        .from_records([
            StreamRecord::with_timestamp(1, 1),
            StreamRecord::with_timestamp(2, 2),
        ])
        .key_by(|_| 0)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .aggregate_rich(move || FailingAggregate {
            close_calls: Arc::clone(&aggregate_close_calls),
        });
    let aggregate_node = aggregate.node_id();
    aggregate.collect();

    let Err(ExecutionError::MultipleFailures {
        primary,
        additional,
    }) = environment.execute()
    else {
        panic!("expected rich aggregate process and close failures");
    };
    assert!(matches!(
        *primary,
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            ref message,
            ..
        } if node_id == aggregate_node && message == "rich aggregate add failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            stage: OperatorStage::Close,
            message,
            ..
        }] if message == "rich aggregate close failed"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn rich_window_aggregate_panic_still_runs_close() {
    struct PanickingAggregate {
        close_calls: Arc<AtomicUsize>,
    }

    impl RichAggregateFunction<i32, i32, i32> for PanickingAggregate {
        fn create_accumulator(&mut self) -> Result<i32, String> {
            Ok(0)
        }

        fn add(&mut self, _value: &i32, _accumulator: i32) -> Result<i32, String> {
            panic!("rich aggregate panicked");
        }

        fn get_result(&mut self, accumulator: &i32) -> Result<i32, String> {
            Ok(*accumulator)
        }

        fn merge(&mut self, left: i32, right: i32) -> Result<i32, String> {
            Ok(left + right)
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let aggregate_close_calls = Arc::clone(&close_calls);
    environment
        .from_records([StreamRecord::with_timestamp(1, 1)])
        .key_by(|_| 0)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .aggregate_rich(move || PanickingAggregate {
            close_calls: Arc::clone(&aggregate_close_calls),
        })
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if message == "rich aggregate panicked"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn window_aggregate_panics_report_the_input_record_index() {
    struct PanickingAggregate;

    impl AggregateFunction<i32, i32, i32> for PanickingAggregate {
        fn create_accumulator(&self) -> i32 {
            0
        }

        fn add(&self, value: &i32, accumulator: i32) -> i32 {
            if *value == 2 {
                panic!("aggregate add failed");
            }
            accumulator + value
        }

        fn get_result(&self, accumulator: &i32) -> i32 {
            *accumulator
        }

        fn merge(&self, left: i32, right: i32) -> i32 {
            left + right
        }
    }

    let environment = ExecutionEnvironment::new();
    let aggregate = environment
        .from_records([
            StreamRecord::with_timestamp(1, 1),
            StreamRecord::with_timestamp(2, 2),
        ])
        .key_by(|_| 0)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .aggregate(PanickingAggregate);
    let aggregate_node = aggregate.node_id();
    aggregate.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == aggregate_node && message == "aggregate add failed"
    ));
}

#[test]
fn window_aggregate_merge_panics_report_the_merging_record() {
    struct PanickingMerge;

    impl AggregateFunction<(char, i32), i32, i32> for PanickingMerge {
        fn create_accumulator(&self) -> i32 {
            0
        }

        fn add(&self, value: &(char, i32), accumulator: i32) -> i32 {
            accumulator + value.1
        }

        fn get_result(&self, accumulator: &i32) -> i32 {
            *accumulator
        }

        fn merge(&self, _left: i32, _right: i32) -> i32 {
            panic!("aggregate merge failed");
        }
    }

    let environment = ExecutionEnvironment::new();
    let aggregate = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 0),
            StreamRecord::with_timestamp(('x', 2), 20),
            StreamRecord::with_timestamp(('x', 3), 10),
        ])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .aggregate(PanickingMerge);
    let aggregate_node = aggregate.node_id();
    aggregate.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(2),
            message,
            ..
        }) if node_id == aggregate_node && message == "aggregate merge failed"
    ));
}

#[test]
fn window_aggregate_result_panics_are_reported_during_timer_processing() {
    struct PanickingResult;

    impl AggregateFunction<i32, i32, i32> for PanickingResult {
        fn create_accumulator(&self) -> i32 {
            0
        }

        fn add(&self, value: &i32, accumulator: i32) -> i32 {
            accumulator + value
        }

        fn get_result(&self, _accumulator: &i32) -> i32 {
            panic!("aggregate result failed");
        }

        fn merge(&self, left: i32, right: i32) -> i32 {
            left + right
        }
    }

    let environment = ExecutionEnvironment::new();
    let aggregate = environment
        .from_records([StreamRecord::with_timestamp(1, 1)])
        .key_by(|_| 0)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .aggregate(PanickingResult);
    let aggregate_node = aggregate.node_id();
    aggregate.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if node_id == aggregate_node && message == "aggregate result failed"
    ));
}

#[test]
fn key_selectors_run_lazily_and_keyed_branches_keep_independent_state() {
    let environment = ExecutionEnvironment::new();
    let selector_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&selector_calls);
    let keyed = environment
        .from_collection([('a', 1), ('a', 2)])
        .key_by(move |(key, _)| {
            calls.fetch_add(1, Ordering::Relaxed);
            *key
        });
    let sum = keyed
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect();
    let max = keyed
        .reduce(|previous, current| (previous.0, previous.1.max(current.1)))
        .collect();

    assert_eq!(selector_calls.load(Ordering::Relaxed), 0);
    environment.execute().unwrap();

    assert_eq!(selector_calls.load(Ordering::Relaxed), 2);
    assert_eq!(sum.values().unwrap(), vec![('a', 1), ('a', 3)]);
    assert_eq!(max.values().unwrap(), vec![('a', 1), ('a', 2)]);
}

#[test]
fn keyed_reduce_resets_its_state_for_each_execution() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection([('x', 2), ('x', 3)])
        .key_by(|(key, _)| *key)
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect();

    environment.execute().unwrap();
    assert_eq!(collected.values().unwrap(), vec![('x', 2), ('x', 5)]);
    environment.execute().unwrap();
    assert_eq!(collected.values().unwrap(), vec![('x', 2), ('x', 5)]);
}

#[test]
fn fallible_key_selector_reports_the_failing_record() {
    let environment = ExecutionEnvironment::new();
    let keyed = environment.from_collection([-1, 2]).try_key_by(|value| {
        if *value < 0 {
            Err("negative key")
        } else {
            Ok(value % 2)
        }
    });
    let keyed_node = keyed.node_id();
    keyed.reduce(|previous, _current| *previous).collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == keyed_node && message == "negative key"
    ));
}

#[test]
fn fallible_window_reducer_reports_the_failing_record() {
    let environment = ExecutionEnvironment::new();
    let reduced = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 1),
            StreamRecord::with_timestamp(('x', 2), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .try_reduce(|_previous, _current| Err("window reducer failed"));
    let window_node = reduced.node_id();
    reduced.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == window_node && message == "window reducer failed"
    ));
}

#[test]
fn keyed_reduce_on_empty_input_emits_no_values() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection::<(char, i32), _>([])
        .key_by(|(key, _)| *key)
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
}

#[test]
fn fallible_keyed_reducer_reports_the_failing_record() {
    let environment = ExecutionEnvironment::new();
    let reduced = environment
        .from_collection([('x', i32::MAX), ('x', 1), ('y', 2)])
        .key_by(|(key, _)| *key)
        .try_reduce(|previous, current| {
            previous
                .1
                .checked_add(current.1)
                .map(|sum| (previous.0, sum))
                .ok_or("sum overflow")
        });
    let reduce_node = reduced.node_id();
    let collected = reduced.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == reduce_node && message == "sum overflow"
    ));
    assert_eq!(collected.values().unwrap(), vec![('x', i32::MAX)]);
}

#[test]
fn one_environment_rejects_overlapping_executions() {
    struct BlockingSink {
        entered: Arc<Barrier>,
        release: Arc<Barrier>,
    }

    impl SinkFunction<i32> for BlockingSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            self.entered.wait();
            self.release.wait();
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let entered = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    environment
        .from_collection([1])
        .sink_function(BlockingSink {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        });

    let background_environment = environment.clone();
    let background = thread::spawn(move || background_environment.execute());
    entered.wait();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::ExecutionAlreadyRunning)
    ));
    release.wait();
    assert!(background.join().unwrap().is_ok());
}

#[test]
fn bounded_sources_emit_a_final_watermark_and_fire_tumbling_windows() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 1),
            StreamRecord::with_timestamp(('x', 3), 9),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 5), 9)]
    );
}

#[test]
fn controls_pass_through_map_filter_flat_map_key_by_and_keyed_reduce() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 9)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 100), 5)),
        ])
        .map(|value| *value)
        .filter(|_| true)
        .flat_map(|value| [*value])
        .key_by(|(key, _)| *key)
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 1), 9)]
    );
    assert!(
        report
            .plan()
            .graph()
            .nodes()
            .iter()
            .any(|node| node.kind() == StreamNodeKind::WindowReduce)
    );
}

#[test]
fn windows_fire_at_max_timestamp_and_drop_records_that_are_already_late() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 1)),
            StreamElement::Watermark(Watermark::new(8)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 8)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 100), 8)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = windowed.node_id();
    let collected = windowed.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 5), 9)]
    );
    assert_eq!(
        report
            .metrics_for(window_node)
            .unwrap()
            .late_records_dropped(),
        1
    );
}

#[test]
fn sliding_windows_keep_late_records_for_unexpired_assignments() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 7)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 10), 8)),
        ])
        .key_by(|(key, _)| *key)
        .window(SlidingEventTimeWindows::new(10, 5, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 1), 9),
            StreamRecord::with_timestamp(('x', 11), 14),
        ]
    );
}

#[test]
fn union_waits_for_every_active_input_before_firing_windows() {
    let environment = ExecutionEnvironment::new();
    let left = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
        StreamElement::Watermark(Watermark::new(9)),
        StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 3)),
        StreamElement::Watermark(Watermark::new(19)),
    ]);
    let right = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 2)),
        StreamElement::Watermark(Watermark::new(4)),
        StreamElement::Record(StreamRecord::with_timestamp(('x', 4), 11)),
        StreamElement::Watermark(Watermark::new(19)),
    ]);
    let collected = left
        .union([right])
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 6), 9),
            StreamRecord::with_timestamp(('x', 4), 19),
        ]
    );
}

#[test]
fn idle_union_input_does_not_hold_back_window_firing() {
    let environment = ExecutionEnvironment::new();
    let idle = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
        StreamElement::WatermarkStatus(WatermarkStatus::Idle),
    ]);
    let active = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 2)),
        StreamElement::Watermark(Watermark::new(9)),
    ]);
    let collected = idle
        .union([active])
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3), 9)]
    );
}

#[test]
fn source_ignores_watermarks_while_idle_and_reactivates_before_completion() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::WatermarkStatus(WatermarkStatus::Active),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 8)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3), 9)]
    );
}

#[test]
fn tumbling_window_boundaries_and_negative_timestamps_sort_by_timer_time() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 10),
            StreamRecord::with_timestamp(('x', 2), -1),
            StreamRecord::with_timestamp(('x', 3), 9),
            StreamRecord::with_timestamp(('x', 4), 0),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 2), -1),
            StreamRecord::with_timestamp(('x', 7), 9),
            StreamRecord::with_timestamp(('x', 1), 19),
        ]
    );
}

#[test]
fn tumbling_windows_apply_nonzero_offset_to_boundaries() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 11),
            StreamRecord::with_timestamp(('x', 2), 12),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 2).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 1), 11),
            StreamRecord::with_timestamp(('x', 2), 21),
        ]
    );
}

#[test]
fn sliding_assigner_can_emit_no_window_when_size_is_smaller_than_slide() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 1),
            StreamRecord::with_timestamp(('x', 100), 6),
        ])
        .key_by(|(key, _)| *key)
        .window(SlidingEventTimeWindows::new(5, 10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 1), 4)]
    );
}

#[test]
fn window_results_use_first_seen_key_order_for_equal_timers() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('b', 2), 1),
            StreamRecord::with_timestamp(('a', 3), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('b', 2), 9),
            StreamRecord::with_timestamp(('a', 3), 9),
        ]
    );
}

#[test]
fn event_time_window_errors_report_missing_sentinel_and_overflow_timestamps() {
    let cases = [None, Some(i64::MIN), Some(i64::MAX)];
    for timestamp in cases {
        let environment = ExecutionEnvironment::new();
        let record = match timestamp {
            Some(timestamp) => StreamRecord::with_timestamp(('x', 1), timestamp),
            None => StreamRecord::new(('x', 1)),
        };
        let keyed = environment
            .from_records([record])
            .key_by(|(key, _)| *key)
            .window(TumblingEventTimeWindows::new(10, 0).unwrap())
            .reduce(|previous, _| *previous);
        let window_node = keyed.node_id();
        keyed.collect();

        assert!(matches!(
            environment.execute(),
            Err(ExecutionError::OperatorFailed {
                node_id,
                record_index: Some(0),
                ..
            }) if node_id == window_node
        ));
    }
}

#[test]
fn empty_window_input_emits_no_results_and_repeated_execution_resets_state() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 1),
            StreamRecord::with_timestamp(('x', 3), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();
    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 5), 9)]
    );
    environment.execute().unwrap();
    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 5), 9)]
    );

    let empty = ExecutionEnvironment::new();
    let no_windows = empty
        .from_records::<(char, i32), _>([])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, _| *previous)
        .collect();
    empty.execute().unwrap();
    assert!(no_windows.values().unwrap().is_empty());
}

#[test]
fn fallible_window_reducer_reports_record_index_across_watermarks() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', i32::MAX), 1)),
            StreamElement::Watermark(Watermark::new(5)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 2)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .try_reduce(|previous, current| {
            previous
                .1
                .checked_add(current.1)
                .map(|sum| (previous.0, sum))
                .ok_or("sum overflow")
        });
    let window_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            record_index: Some(1),
            message,
            ..
        }) if node_id == window_node && message == "sum overflow"
    ));
}

#[test]
fn control_events_do_not_count_as_records_in_node_metrics() {
    let environment = ExecutionEnvironment::new();
    let source = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(7, 1)),
        StreamElement::Watermark(Watermark::new(1)),
        StreamElement::WatermarkStatus(WatermarkStatus::Idle),
    ]);
    let source_node = source.node_id();
    let mapped = source.map(|value| value * 2);
    let mapped_node = mapped.node_id();
    let collected = mapped.collect();

    let report = environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![14]);
    assert_eq!(report.metrics_for(source_node).unwrap().records_out(), 1);
    assert_eq!(report.metrics_for(mapped_node).unwrap().records_in(), 1);
    assert_eq!(report.metrics_for(mapped_node).unwrap().records_out(), 1);
}

#[test]
fn allowed_lateness_refires_windows_for_accepted_late_records() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 2)),
            StreamElement::Watermark(Watermark::new(13)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 4), 3)),
            StreamElement::Watermark(Watermark::new(14)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 100), 4)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = windowed.node_id();
    let collected = windowed.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 2), 9),
            StreamRecord::with_timestamp(('x', 5), 9),
            StreamRecord::with_timestamp(('x', 9), 9),
        ]
    );
    assert_eq!(
        report
            .metrics_for(window_node)
            .unwrap()
            .late_records_dropped(),
        1
    );
}

#[test]
fn too_late_records_are_available_from_a_typed_side_output() {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<(char, i32)>::new("late-records");
    let main = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(14)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 99), 2)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = main.node_id();
    let main_results = main.collect_records();
    let late_stream = main.get_side_output(&late_tag);
    let late_node = late_stream.node_id();
    let late_results = late_stream.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        main_results.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 1), 9)]
    );
    assert_eq!(
        late_results.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 99), 2)]
    );
    assert_eq!(report.metrics_for(window_node).unwrap().records_out(), 1);
    assert_eq!(
        report
            .metrics_for(window_node)
            .unwrap()
            .late_records_dropped(),
        0
    );
    assert_eq!(report.metrics_for(late_node).unwrap().records_in(), 1);
    assert_eq!(report.metrics_for(late_node).unwrap().records_out(), 1);

    let replay_environment = ExecutionEnvironment::new();
    let replay_late_tag = OutputTag::<(char, i32)>::new("late-records");
    let replay_source = replay_environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(14)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 99), 2)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .side_output_late_data(&replay_late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let replayed_late = replay_source
        .get_side_output(&replay_late_tag)
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect();

    replay_environment.execute().unwrap();

    assert!(replayed_late.values().unwrap().is_empty());
}

#[test]
fn sliding_window_side_output_only_receives_records_late_for_every_window() {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<(char, i32)>::new("late-records");
    let main = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 7)),
            StreamElement::Watermark(Watermark::new(14)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 10), 8)),
            StreamElement::Watermark(Watermark::new(19)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 100), 7)),
        ])
        .key_by(|(key, _)| *key)
        .window(SlidingEventTimeWindows::new(10, 5, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let main_results = main.collect_records();
    let late_results = main.get_side_output(&late_tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main_results.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 1), 9),
            StreamRecord::with_timestamp(('x', 1), 14),
            StreamRecord::with_timestamp(('x', 11), 14),
        ]
    );
    assert_eq!(
        late_results.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 100), 7)]
    );
}

#[test]
fn allowed_lateness_uses_whole_milliseconds_and_rejects_unrepresentable_durations() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(10)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 100), 1)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_nanos(1_999_999))
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 1), 9)]
    );

    let too_large = Duration::from_millis(i64::MAX as u64 + 1);
    let empty = ExecutionEnvironment::new();
    let keyed = empty
        .from_records::<(char, i32), _>([])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap());
    assert!(matches!(
        keyed.allowed_lateness(too_large),
        Err(WindowConfigurationError::AllowedLatenessOutOfRange { .. })
    ));
}

#[test]
fn saturated_cleanup_time_does_not_wrap_past_max_watermark() {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<(char, i32)>::new("late-records");
    let main = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::MAX),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 99), 1)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(i64::MAX as u64))
        .unwrap()
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let main_results = main.collect_records();
    let late_results = main.get_side_output(&late_tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main_results.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 1), 9)]
    );
    assert_eq!(
        late_results.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 99), 1)]
    );
}

#[test]
fn cleanup_at_max_watermark_clears_trigger_state() {
    for allowed_lateness_millis in [1, 2] {
        let environment = ExecutionEnvironment::new();
        let clear_calls = Arc::new(AtomicUsize::new(0));
        let collected = environment
            .from_elements([
                StreamElement::Record(StreamRecord::with_timestamp(('x', 1), i64::MAX - 2)),
                StreamElement::Watermark(Watermark::MAX),
            ])
            .key_by(|(key, _)| *key)
            .window(TumblingEventTimeWindows::new(10, 7).unwrap())
            .allowed_lateness(Duration::from_millis(allowed_lateness_millis))
            .unwrap()
            .trigger(TimerTrigger {
                timer_timestamp: i64::MAX,
                register_on_timestamp: None,
                clear_calls: Arc::clone(&clear_calls),
            })
            .unwrap()
            .reduce(|previous, current| (previous.0, previous.1 + current.1))
            .collect_records();

        environment.execute().unwrap();

        assert_eq!(
            collected.values().unwrap(),
            vec![StreamRecord::with_timestamp(('x', 1), i64::MAX - 1)]
        );
        assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
    }
}

#[test]
fn max_cleanup_time_is_not_scheduled_without_an_existing_max_timer() {
    let environment = ExecutionEnvironment::new();
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), i64::MAX - 2)),
            StreamElement::Watermark(Watermark::MAX),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 7).unwrap())
        .allowed_lateness(Duration::from_millis(1))
        .unwrap()
        .trigger(TimerTrigger {
            timer_timestamp: i64::MAX,
            register_on_timestamp: Some(i64::MIN),
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
    assert_eq!(clear_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn fixed_gap_sessions_merge_touching_windows_per_key_and_keep_gaps_separate() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 0)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 20)),
            StreamElement::Record(StreamRecord::with_timestamp(('y', 4), 10)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 10)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 5), 31)),
        ])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('y', 4), 19),
            StreamRecord::with_timestamp(('x', 6), 29),
            StreamRecord::with_timestamp(('x', 5), 40),
        ]
    );
}

#[test]
fn key_group_partitioning_keeps_keyed_reduce_and_session_state_with_the_owner() {
    struct SumReducer;

    impl RichReduceFunction<(char, i32)> for SumReducer {
        fn reduce(
            &mut self,
            previous: &(char, i32),
            current: &(char, i32),
        ) -> Result<(char, i32), String> {
            Ok((previous.0, previous.1 + current.1))
        }
    }

    let environment = ExecutionEnvironment::new();
    let partitioned = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 1), 0)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 3), 20)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 2), 10)),
            StreamElement::Record(StreamRecord::with_timestamp(('b', 4), 0)),
        ])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups(KeyGroupPartitioning::new(3, 10).unwrap(), |key| *key as i32);
    let partition_node = partitioned.node_id();
    let reduced = partitioned
        .clone()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();
    let rich_reduced = partitioned
        .clone()
        .reduce_rich(|| SumReducer)
        .collect_records();
    let minima = partitioned
        .clone()
        .min_by(|(_, value)| *value, true)
        .collect_records();
    let session_results = partitioned
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();
    let plan = environment.execution_plan().unwrap();
    let partition_node = plan
        .graph()
        .nodes()
        .iter()
        .find(|node| node.id() == partition_node)
        .unwrap();

    assert_eq!(partition_node.kind(), StreamNodeKind::KeyGroupPartition);
    assert_eq!(partition_node.name(), "KeyGroupPartition(p=3, max=10)");

    environment.execute().unwrap();

    assert_eq!(
        reduced.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 1), 0),
            StreamRecord::with_timestamp(('a', 4), 20),
            StreamRecord::with_timestamp(('a', 6), 10),
            StreamRecord::with_timestamp(('b', 4), 0),
        ]
    );
    assert_eq!(rich_reduced.values().unwrap(), reduced.values().unwrap());
    assert_eq!(
        minima.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 1), 0),
            StreamRecord::with_timestamp(('a', 1), 20),
            StreamRecord::with_timestamp(('a', 1), 10),
            StreamRecord::with_timestamp(('b', 4), 0),
        ]
    );
    assert_eq!(
        session_results.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 6), 29),
            StreamRecord::with_timestamp(('b', 4), 9),
        ]
    );
}

#[test]
fn key_group_partitioning_runs_rich_operators_per_subtask_and_preserves_routes() {
    struct SubtaskReducer {
        subtask: usize,
        opens: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
    }

    impl RichReduceFunction<(char, i32)> for SubtaskReducer {
        fn open(&mut self) -> Result<(), String> {
            self.opens.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn reduce(
            &mut self,
            previous: &(char, i32),
            _current: &(char, i32),
        ) -> Result<(char, i32), String> {
            Ok((previous.0, self.subtask as i32))
        }

        fn close(&mut self) -> Result<(), String> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    struct SubtaskMap {
        subtask: usize,
        opens: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
    }

    impl RichMapFunction<(char, i32), (char, usize)> for SubtaskMap {
        fn open(&mut self) -> Result<(), String> {
            self.opens.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn map(&mut self, value: &(char, i32)) -> Result<(char, usize), String> {
            Ok((value.0, self.subtask))
        }

        fn close(&mut self) -> Result<(), String> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let partitioning = KeyGroupPartitioning::new(2, 2).unwrap();
    let keys_by_subtask = (0..partitioning.parallelism())
        .map(|subtask| {
            (b'a'..=b'z')
                .map(char::from)
                .find(|key| partitioning.subtask_for_hash(*key as i32) == subtask)
                .expect("each configured subtask owns at least one key")
        })
        .collect::<Vec<_>>();
    let environment = ExecutionEnvironment::new();
    let partitioned = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp((keys_by_subtask[0], 1), 0)),
            StreamElement::Record(StreamRecord::with_timestamp((keys_by_subtask[1], 1), 0)),
            StreamElement::Record(StreamRecord::with_timestamp((keys_by_subtask[0], 2), 1)),
            StreamElement::Record(StreamRecord::with_timestamp((keys_by_subtask[1], 2), 1)),
        ])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups(partitioning, |key| *key as i32);

    let reducer_opens = Arc::new(AtomicUsize::new(0));
    let reducer_closes = Arc::new(AtomicUsize::new(0));
    let reducer_ids = Arc::new(AtomicUsize::new(0));
    let factory_opens = Arc::clone(&reducer_opens);
    let factory_closes = Arc::clone(&reducer_closes);
    let factory_ids = Arc::clone(&reducer_ids);
    let reduced = partitioned
        .clone()
        .reduce_rich(move || SubtaskReducer {
            subtask: factory_ids.fetch_add(1, Ordering::SeqCst),
            opens: Arc::clone(&factory_opens),
            closes: Arc::clone(&factory_closes),
        })
        .collect_records();

    let map_opens = Arc::new(AtomicUsize::new(0));
    let map_closes = Arc::new(AtomicUsize::new(0));
    let map_ids = Arc::new(AtomicUsize::new(0));
    let factory_opens = Arc::clone(&map_opens);
    let factory_closes = Arc::clone(&map_closes);
    let factory_ids = Arc::clone(&map_ids);
    let mapped = partitioned
        .map(|value| *value)
        .flat_map(|value| [*value])
        .filter(|_| true)
        .map_rich(move || SubtaskMap {
            subtask: factory_ids.fetch_add(1, Ordering::SeqCst),
            opens: Arc::clone(&factory_opens),
            closes: Arc::clone(&factory_closes),
        })
        .collect_records();
    let windows = partitioned
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        reduced.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((keys_by_subtask[0], 1), 0),
            StreamRecord::with_timestamp((keys_by_subtask[1], 1), 0),
            StreamRecord::with_timestamp((keys_by_subtask[0], 0), 1),
            StreamRecord::with_timestamp((keys_by_subtask[1], 1), 1),
        ]
    );
    assert_eq!(
        mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((keys_by_subtask[0], 0), 0),
            StreamRecord::with_timestamp((keys_by_subtask[1], 1), 0),
            StreamRecord::with_timestamp((keys_by_subtask[0], 0), 1),
            StreamRecord::with_timestamp((keys_by_subtask[1], 1), 1),
        ]
    );
    assert_eq!(
        windows.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((keys_by_subtask[0], 3), 9),
            StreamRecord::with_timestamp((keys_by_subtask[1], 3), 9),
        ]
    );
    assert_eq!(reducer_ids.load(Ordering::SeqCst), 2);
    assert_eq!(reducer_opens.load(Ordering::SeqCst), 2);
    assert_eq!(reducer_closes.load(Ordering::SeqCst), 2);
    assert_eq!(map_ids.load(Ordering::SeqCst), 2);
    assert_eq!(map_opens.load(Ordering::SeqCst), 2);
    assert_eq!(map_closes.load(Ordering::SeqCst), 2);
}

#[test]
fn key_group_subtasks_close_opened_instances_when_a_later_open_panics() {
    struct SubtaskMap {
        subtask: usize,
        closes: Arc<AtomicUsize>,
    }

    impl RichMapFunction<(char, i32), i32> for SubtaskMap {
        fn open(&mut self) -> Result<(), String> {
            if self.subtask == 1 {
                panic!("subtask open panicked");
            }
            Ok(())
        }

        fn map(&mut self, value: &(char, i32)) -> Result<i32, String> {
            Ok(value.1)
        }

        fn close(&mut self) -> Result<(), String> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(2, 2).unwrap();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let factory_close_calls = Arc::clone(&close_calls);
    let subtask_ids = Arc::new(AtomicUsize::new(0));
    let factory_subtask_ids = Arc::clone(&subtask_ids);
    let map = environment
        .from_collection(Vec::<(char, i32)>::new())
        .key_by(|(key, _)| *key)
        .partition_by_key_groups(partitioning, |key| *key as i32)
        .map_rich(move || SubtaskMap {
            subtask: factory_subtask_ids.fetch_add(1, Ordering::SeqCst),
            closes: Arc::clone(&factory_close_calls),
        });
    let node_id = map.node_id();
    map.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Open,
            message,
            ..
        }) if failed_node == node_id && message == "subtask open panicked"
    ));
    assert_eq!(close_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn key_group_subtasks_close_every_open_instance_when_one_close_panics() {
    struct SubtaskMap {
        subtask: usize,
        closes: Arc<AtomicUsize>,
    }

    impl RichMapFunction<(char, i32), i32> for SubtaskMap {
        fn map(&mut self, value: &(char, i32)) -> Result<i32, String> {
            Ok(value.1)
        }

        fn close(&mut self) -> Result<(), String> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            if self.subtask == 1 {
                panic!("subtask close panicked");
            }
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(2, 2).unwrap();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let factory_close_calls = Arc::clone(&close_calls);
    let subtask_ids = Arc::new(AtomicUsize::new(0));
    let factory_subtask_ids = Arc::clone(&subtask_ids);
    let map = environment
        .from_collection(Vec::<(char, i32)>::new())
        .key_by(|(key, _)| *key)
        .partition_by_key_groups(partitioning, |key| *key as i32)
        .map_rich(move || SubtaskMap {
            subtask: factory_subtask_ids.fetch_add(1, Ordering::SeqCst),
            closes: Arc::clone(&factory_close_calls),
        });
    let node_id = map.node_id();
    map.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Close,
            message,
            ..
        }) if failed_node == node_id && message == "subtask close panicked"
    ));
    assert_eq!(close_calls.load(Ordering::SeqCst), 2);
}

#[test]
fn custom_window_assigner_controls_its_pairwise_merge_policy() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 0),
            StreamRecord::with_timestamp(('x', 2), 3),
        ])
        .key_by(|(key, _)| *key)
        .window(NearbyStartMergingAssigner)
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3), 4)]
    );
}

#[test]
fn custom_window_merging_rejects_a_result_that_is_already_late() {
    let environment = ExecutionEnvironment::new();
    let window = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 10)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 20)),
            StreamElement::Watermark(Watermark::new(15)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 30)),
        ])
        .key_by(|(key, _)| *key)
        .window(BackdatingMergingAssigner)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = window.node_id();
    window.collect();

    let execution_result = environment.execute();
    assert!(
        matches!(
            execution_result.as_ref(),
            Err(ExecutionError::OperatorFailed {
                node_id,
                stage: OperatorStage::Process,
                record_index: Some(2),
                message,
                ..
            }) if *node_id == window_node && message.contains("merged event-time window")
        ),
        "unexpected result: {execution_result:?}"
    );
}

#[test]
fn custom_processing_time_window_merging_rejects_a_result_that_is_expired() {
    let environment = ExecutionEnvironment::new();
    let window = environment
        .from_collection([('x', 1), ('x', 2)])
        .key_by(|(key, _)| *key)
        .processing_time_window(BackdatingProcessingTimeMergingAssigner)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = window.node_id();
    window.collect();

    let execution_result = environment.execute();
    assert!(
        matches!(
            execution_result.as_ref(),
            Err(ExecutionError::OperatorFailed {
                node_id,
                stage: OperatorStage::Process,
                record_index: Some(1),
                message,
                ..
            }) if *node_id == window_node && message.contains("merged processing-time window")
        ),
        "unexpected result: {execution_result:?}"
    );
}

#[test]
fn fixed_gap_sessions_merge_late_data_until_cleanup_and_side_output_after_cleanup() {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<(char, i32)>::new("late-sessions");
    let main = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 0)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 20)),
            StreamElement::Watermark(Watermark::new(29)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 10)),
            StreamElement::Watermark(Watermark::new(58)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 4), 15)),
            StreamElement::Watermark(Watermark::new(59)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 5), 10)),
        ])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .allowed_lateness(Duration::from_millis(30))
        .unwrap()
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = main.node_id();
    let main_results = main.collect_records();
    let late_results = main.get_side_output(&late_tag).collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        main_results.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 1), 9),
            StreamRecord::with_timestamp(('x', 3), 29),
            StreamRecord::with_timestamp(('x', 6), 29),
            StreamRecord::with_timestamp(('x', 10), 29),
        ]
    );
    assert_eq!(
        late_results.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 5), 10)]
    );
    assert_eq!(
        report
            .metrics_for(window_node)
            .unwrap()
            .late_records_dropped(),
        0
    );
}

#[test]
fn fixed_gap_sessions_reject_invalid_gaps_and_timestamp_overflow() {
    assert_eq!(
        EventTimeSessionWindows::with_gap(Duration::ZERO),
        Err(WindowConfigurationError::InvalidSessionGap)
    );
    assert_eq!(
        EventTimeSessionWindows::with_gap(Duration::from_nanos(999_999)),
        Err(WindowConfigurationError::InvalidSessionGap)
    );
    assert!(matches!(
        EventTimeSessionWindows::with_gap(Duration::from_millis(i64::MAX as u64 + 1)),
        Err(WindowConfigurationError::SessionGapOutOfRange { .. })
    ));

    let windows = EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap();
    assert_eq!(windows.gap_millis(), 10);
    assert_eq!(
        windows.assign_window(None),
        Err(WindowError::MissingTimestamp)
    );
    assert_eq!(
        windows.assign_window(Some(i64::MIN)),
        Err(WindowError::MissingTimestamp)
    );
    assert_eq!(
        windows.assign_window(Some(i64::MAX - 10)),
        Ok(flink_rs_core::TimeWindow::new(i64::MAX - 10, i64::MAX).unwrap())
    );
    assert_eq!(
        windows.assign_window(Some(i64::MAX - 9)),
        Err(WindowError::ArithmeticOverflow)
    );
}

#[test]
fn dynamic_gap_sessions_assign_from_each_value_and_merge_overlapping_sessions() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1, 10), 0)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 3, 5), 12)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2, 3), 10)),
        ])
        .key_by(|(key, _, _)| *key)
        .window_with_dynamic_session_gap(|record| Duration::from_millis(record.2 as u64))
        .reduce(|previous, current| (previous.0, previous.1 + current.1, previous.2))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 6, 10), 16)]
    );
}

#[test]
fn custom_session_triggers_merge_named_state_and_re_register_timers() {
    let environment = ExecutionEnvironment::new();
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let merge_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 0)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 20)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 10)),
            StreamElement::Watermark(Watermark::new(15)),
        ])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .trigger(MergeTimerTrigger {
            clear_calls: Arc::clone(&clear_calls),
            merge_calls: Arc::clone(&merge_calls),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 6), 29)]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 3);
    assert_eq!(merge_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn session_merge_re_registers_processing_timer_without_stale_source_timers() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 1),
                0,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                20,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 3),
                10,
            ))),
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let waits = Arc::clone(&source.waits);
    let source_factory = source.clone();
    let fired_timestamps = Arc::new(Mutex::new(Vec::new()));
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .trigger(MergingProcessingTimeTrigger {
            fired_timestamps: Arc::clone(&fired_timestamps),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 6), 29)]
    );
    assert_eq!(*fired_timestamps.lock().unwrap(), vec![7]);
    assert!(
        waits
            .lock()
            .unwrap()
            .contains(&Some(Duration::from_millis(7)))
    );
}

#[test]
fn trigger_merge_errors_report_the_record_that_combined_the_windows() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 0),
            StreamRecord::with_timestamp(('x', 2), 20),
            StreamRecord::with_timestamp(('x', 3), 10),
        ])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .trigger(FailingWindowTrigger(FailingTriggerCallback::Merge))
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(2),
            message,
            ..
        }) if node_id == window_node && message == "merge callback failed"
    ));
}

#[test]
fn late_session_records_do_not_merge_or_clear_existing_windows() {
    let environment = ExecutionEnvironment::new();
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let merge_calls = Arc::new(AtomicUsize::new(0));
    let windowed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), i64::MAX - 20)),
            StreamElement::Watermark(Watermark::MAX),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), i64::MAX - 15)),
        ])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .allowed_lateness(Duration::from_millis(20))
        .unwrap()
        .trigger(MergeTimerTrigger {
            clear_calls: Arc::clone(&clear_calls),
            merge_calls: Arc::clone(&merge_calls),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = windowed.node_id();
    let collected = windowed.collect_records();

    let report = environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
    assert_eq!(
        report
            .metrics_for(window_node)
            .unwrap()
            .late_records_dropped(),
        1
    );
    assert_eq!(merge_calls.load(Ordering::Relaxed), 0);
    assert_eq!(clear_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn custom_session_trigger_state_merge_rejects_conflicting_types() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 0),
            StreamRecord::with_timestamp(('x', 2), 20),
            StreamRecord::with_timestamp(('x', 3), 10),
        ])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap())
        .trigger(MismatchedMergeStateTypes)
        .unwrap()
        .reduce(|previous, _| *previous);
    let window_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            record_index: Some(2),
            message,
            ..
        }) if node_id == window_node && message.contains("trigger state \"shared\"")
    ));
}

#[test]
fn dynamic_gap_sessions_reject_invalid_gaps_and_timestamp_overflow() {
    let windows = EventTimeSessionWindows::with_dynamic_gap(|gap: &Duration| *gap);

    assert_eq!(
        windows.assign_window(&Duration::ZERO, Some(1)),
        Err(WindowError::InvalidSize { size: 0 })
    );
    assert_eq!(
        windows.assign_window(&Duration::from_nanos(999_999), Some(1)),
        Err(WindowError::InvalidSize { size: 0 })
    );
    assert_eq!(
        windows.assign_window(&Duration::from_millis(i64::MAX as u64 + 1), Some(1)),
        Err(WindowError::ArithmeticOverflow)
    );
    assert_eq!(
        windows.assign_window(&Duration::from_millis(10), None),
        Err(WindowError::MissingTimestamp)
    );
    assert_eq!(
        windows.assign_window(&Duration::from_millis(10), Some(i64::MAX - 9)),
        Err(WindowError::ArithmeticOverflow)
    );
}

#[test]
fn processing_time_sessions_reject_invalid_gaps_and_time_overflow() {
    assert_eq!(
        WindowConfigurationError::InvalidSessionGap.to_string(),
        "session gap must be at least one millisecond"
    );
    assert_eq!(
        WindowConfigurationError::SessionGapOutOfRange { milliseconds: 10 }.to_string(),
        "session gap 10ms exceeds the i64 time range"
    );
    assert_eq!(
        ProcessingTimeSessionWindows::with_gap(Duration::ZERO),
        Err(WindowConfigurationError::InvalidSessionGap)
    );
    assert_eq!(
        ProcessingTimeSessionWindows::with_gap(Duration::from_nanos(999_999)),
        Err(WindowConfigurationError::InvalidSessionGap)
    );
    assert!(matches!(
        ProcessingTimeSessionWindows::with_gap(Duration::from_millis(i64::MAX as u64 + 1)),
        Err(WindowConfigurationError::SessionGapOutOfRange { .. })
    ));

    let windows = ProcessingTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap();
    assert_eq!(windows.gap_millis(), 10);
    assert_eq!(
        windows.assign_window(i64::MIN),
        Ok(flink_rs_core::TimeWindow::new(i64::MIN, i64::MIN + 10).unwrap())
    );
    assert_eq!(
        windows.assign_window(i64::MAX - 10),
        Ok(flink_rs_core::TimeWindow::new(i64::MAX - 10, i64::MAX).unwrap())
    );
    assert_eq!(
        windows.assign_window(i64::MAX - 9),
        Err(WindowError::ArithmeticOverflow)
    );

    let dynamic = ProcessingTimeSessionWindows::with_dynamic_gap(|gap: &Duration| *gap);
    assert_eq!(
        dynamic.assign_window(&Duration::ZERO, 1),
        Err(WindowError::InvalidSize { size: 0 })
    );
    assert_eq!(
        dynamic.assign_window(&Duration::from_nanos(999_999), 1),
        Err(WindowError::InvalidSize { size: 0 })
    );
    assert_eq!(
        dynamic.assign_window(&Duration::from_millis(i64::MAX as u64 + 1), 1),
        Err(WindowError::ArithmeticOverflow)
    );
    assert_eq!(
        dynamic.assign_window(&Duration::from_millis(10), i64::MAX - 9),
        Err(WindowError::ArithmeticOverflow)
    );
}

#[test]
fn custom_count_triggers_keep_state_per_window_and_fire_without_purging() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 1),
            StreamRecord::with_timestamp(('x', 3), 2),
            StreamRecord::with_timestamp(('x', 4), 3),
            StreamRecord::with_timestamp(('x', 5), 4),
            StreamRecord::with_timestamp(('x', 6), 11),
            StreamRecord::with_timestamp(('x', 7), 12),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(EveryTwoElements)
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 5), 9),
            StreamRecord::with_timestamp(('x', 14), 9),
            StreamRecord::with_timestamp(('x', 13), 19),
        ]
    );
}

#[test]
fn custom_event_time_timers_fire_and_clear_trigger_state_on_cleanup() {
    let environment = ExecutionEnvironment::new();
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 1)),
            StreamElement::Watermark(Watermark::new(4)),
            StreamElement::Watermark(Watermark::new(5)),
            StreamElement::Watermark(Watermark::new(14)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .trigger(TimerTrigger {
            timer_timestamp: 5,
            register_on_timestamp: None,
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 9)]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn timers_registered_behind_a_watermark_fire_on_the_next_watermark() {
    let environment = ExecutionEnvironment::new();
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 1)),
            StreamElement::Watermark(Watermark::new(4)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 3), 2)),
            StreamElement::Watermark(Watermark::new(4)),
            StreamElement::Watermark(Watermark::new(14)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .trigger(TimerTrigger {
            timer_timestamp: 3,
            register_on_timestamp: Some(2),
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 5), 9)]
    );
    assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn event_time_timers_registered_during_a_callback_fire_at_the_same_watermark() {
    let environment = ExecutionEnvironment::new();
    let fired_timestamps = Arc::new(Mutex::new(Vec::new()));
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 1)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(CascadingEventTimeTrigger {
            fired_timestamps: Arc::clone(&fired_timestamps),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(fired_timestamps.lock().unwrap().as_slice(), &[5, 7, 9]);
    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 9)]
    );
}

#[test]
fn custom_processing_time_timers_fire_when_the_clock_reaches_them() {
    let clock = Arc::new(AtomicI64::new(100));
    let clock_calls = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock_calls.fetch_add(1, Ordering::Relaxed)
    });
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 1),
            StreamRecord::with_timestamp(('x', 3), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 2,
            cancel_on_second_element: false,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 9)]
    );
    assert_eq!(fire_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn bounded_processing_time_windows_use_the_operator_clock_and_do_not_wait() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 105);
    let collected = environment
        .from_records([StreamRecord::with_timestamp(('x', 2), 1)])
        .key_by(|(key, _)| *key)
        .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    // The source's final MAX watermark must not fire a processing-time window,
    // and bounded execution does not wait for its future timer deadline.
    assert!(collected.values().unwrap().is_empty());
}

#[test]
fn processing_time_sessions_merge_overlapping_assignments_per_key() {
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let environment_clock_calls = Arc::clone(&clock_calls);
    let environment =
        ExecutionEnvironment::with_processing_time_provider(move || match environment_clock_calls
            .fetch_add(1, Ordering::Relaxed)
        {
            0 | 1 => 100,
            2 | 3 => 103,
            4 | 5 => 200,
            _ => 300,
        });
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 1),
            StreamRecord::with_timestamp(('x', 3), 2),
            StreamRecord::with_timestamp(('y', 4), 3),
        ])
        .key_by(|(key, _)| *key)
        .processing_time_window(
            ProcessingTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap(),
        )
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 5), 112),
            StreamRecord::with_timestamp(('y', 4), 209),
        ]
    );
}

#[test]
fn dynamic_processing_time_sessions_use_each_value_gap() {
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let environment_clock_calls = Arc::clone(&clock_calls);
    let environment =
        ExecutionEnvironment::with_processing_time_provider(move || match environment_clock_calls
            .fetch_add(1, Ordering::Relaxed)
        {
            0 | 1 => 100,
            2 | 3 => 105,
            _ => 200,
        });
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2, 10), 1),
            StreamRecord::with_timestamp(('x', 3, 20), 2),
        ])
        .key_by(|(key, _, _)| *key)
        .processing_time_window(ProcessingTimeSessionWindows::with_dynamic_gap(
            |record: &(char, i32, u64)| Duration::from_millis(record.2),
        ))
        .reduce(|previous, current| (previous.0, previous.1 + current.1, previous.2))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 5, 10), 124)]
    );
}

#[test]
fn sliding_processing_windows_fire_from_the_clock_after_a_watermark() {
    let clock = Arc::new(AtomicI64::new(105));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(('x', 2)))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(i64::MAX))),
            PollingAction::Event(StreamElement::WatermarkStatus(WatermarkStatus::Idle)),
            PollingAction::PendingAfterWait,
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let waits = Arc::clone(&source.waits);
    let source_factory = source.clone();
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .processing_time_window(SlidingProcessingTimeWindows::new(10, 5, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 2), 109),
            StreamRecord::with_timestamp(('x', 2), 114),
        ]
    );
    assert!(
        waits
            .lock()
            .unwrap()
            .contains(&Some(Duration::from_millis(4)))
    );
    assert!(
        waits
            .lock()
            .unwrap()
            .contains(&Some(Duration::from_millis(5)))
    );
}

#[test]
fn processing_window_cleanup_survives_cancellation_of_a_same_time_user_timer() {
    let clock = Arc::new(AtomicI64::new(105));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(('x', 2)))),
            PollingAction::Event(StreamElement::Record(StreamRecord::new(('y', 3)))),
            PollingAction::Event(StreamElement::WatermarkStatus(WatermarkStatus::Idle)),
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let source_factory = source.clone();
    let processing_calls = Arc::new(AtomicUsize::new(0));
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .trigger(CleanupTimerTrigger {
            processing_calls: Arc::clone(&processing_calls),
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 2), 109),
            StreamRecord::with_timestamp(('y', 3), 109),
        ]
    );
    assert_eq!(processing_calls.load(Ordering::Relaxed), 2);
    assert_eq!(clear_calls.load(Ordering::Relaxed), 2);
}

#[test]
fn processing_window_allowed_lateness_does_not_delay_cleanup() {
    let clock = Arc::new(AtomicI64::new(105));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(('x', 2)))),
            PollingAction::Event(StreamElement::WatermarkStatus(WatermarkStatus::Idle)),
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let source_factory = source.clone();
    let processing_calls = Arc::new(AtomicUsize::new(0));
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(3))
        .unwrap()
        .trigger(ProcessingWindowLatenessTrigger {
            processing_calls: Arc::clone(&processing_calls),
            clear_calls: Arc::clone(&clear_calls),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 109)]
    );
    assert_eq!(processing_calls.load(Ordering::Relaxed), 1);
    assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn processing_time_allowed_lateness_does_not_extend_session_windows() {
    let clock_calls = Arc::new(AtomicUsize::new(0));
    let environment_clock_calls = Arc::clone(&clock_calls);
    let environment =
        ExecutionEnvironment::with_processing_time_provider(move || match environment_clock_calls
            .fetch_add(1, Ordering::Relaxed)
        {
            0 | 1 => 100,
            2 | 3 => 110,
            _ => 120,
        });
    let collected = environment
        .from_records([StreamRecord::new(('x', 2)), StreamRecord::new(('x', 3))])
        .key_by(|(key, _)| *key)
        .processing_time_window(
            ProcessingTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap(),
        )
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 2), 109),
            StreamRecord::with_timestamp(('x', 3), 119),
        ]
    );
}

#[test]
fn polling_source_fires_processing_time_timers_during_an_idle_wait() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::Event(StreamElement::WatermarkStatus(WatermarkStatus::Idle)),
            PollingAction::PendingAfterWait,
            PollingAction::Event(StreamElement::WatermarkStatus(WatermarkStatus::Active)),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 3),
                2,
            ))),
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let waits = Arc::clone(&source.waits);
    let source_factory = source.clone();
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 5,
            cancel_on_second_element: false,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .map(|value| (value.0, value.1 * 10))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 20), 9)]
    );
    assert_eq!(fire_calls.load(Ordering::Relaxed), 1);
    assert!(
        waits
            .lock()
            .unwrap()
            .contains(&Some(Duration::from_millis(5)))
    );
}

#[test]
fn polling_source_fires_processing_time_session_after_an_idle_wait() {
    let clock = Arc::new(AtomicI64::new(100));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(('x', 2)))),
            PollingAction::Event(StreamElement::WatermarkStatus(WatermarkStatus::Idle)),
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let waits = Arc::clone(&source.waits);
    let source_factory = source.clone();
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .processing_time_window(
            ProcessingTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap(),
        )
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 109)]
    );
    assert!(
        waits
            .lock()
            .unwrap()
            .contains(&Some(Duration::from_millis(9)))
    );
}

#[test]
fn polling_source_routes_timed_window_output_into_a_later_stateful_operator() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::Event(StreamElement::WatermarkStatus(WatermarkStatus::Idle)),
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let source_factory = source.clone();
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let windowed = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 5,
            cancel_on_second_element: false,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let reduced = windowed
        .key_by(|(key, _)| *key)
        .try_reduce(|previous, current| {
            previous
                .1
                .checked_add(current.1)
                .map(|sum| (previous.0, sum))
                .ok_or("sum overflow")
        });
    let reduced_node = reduced.node_id();
    let collected = reduced.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 9)]
    );
    assert_eq!(fire_calls.load(Ordering::Relaxed), 1);
    let reduced_metrics = report.metrics_for(reduced_node).unwrap();
    assert_eq!(reduced_metrics.records_in(), 1);
    assert_eq!(reduced_metrics.records_out(), 1);
}

#[test]
fn polling_processing_time_trigger_errors_reach_the_execution_error() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 1),
                1,
            ))),
            PollingAction::PendingAfterWait,
        ],
        Arc::clone(&clock),
    );
    let source_factory = source.clone();
    let windowed = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(FailingWindowTrigger(FailingTriggerCallback::ProcessingTime))
        .unwrap()
        .reduce(|previous, _| *previous);
    let window_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if node_id == window_node && message == "processing-time callback failed"
    ));
}

#[test]
fn polling_source_factory_panics_are_returned_as_operator_failures() {
    let environment = ExecutionEnvironment::new();
    let source = environment.from_polling_source(|| -> ScriptedPollingSource<(char, i32)> {
        panic!("source factory failed")
    });
    let source_node = source.node_id();
    let windowed = source
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, _| *previous);
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if node_id == source_node && message == "source factory failed"
    ));
}

#[test]
fn polling_source_close_runs_after_completion_and_reports_close_errors() {
    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let source_factory = CloseTrackingPollingSource {
        close_calls: Arc::clone(&close_calls),
        poll_error: None,
        close_error: Some("source close failed"),
    };
    environment
        .from_polling_source(move || source_factory.clone())
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Close,
            message,
            ..
        }) if message == "source close failed"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_source_close_failure_is_reported_with_poll_failure() {
    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let source = CloseTrackingPollingSource {
        close_calls: Arc::clone(&close_calls),
        poll_error: Some("source poll failed"),
        close_error: Some("source close failed"),
    };
    let source = environment.from_polling_source(move || source.clone());
    let source_node = source.node_id();
    source.collect();

    let Err(ExecutionError::MultipleFailures {
        primary,
        additional,
    }) = environment.execute()
    else {
        panic!("expected poll and source close failures to be reported");
    };
    assert!(matches!(
        *primary,
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            ref message,
            ..
        } if node_id == source_node && message == "source poll failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }] if *node_id == source_node && message == "source close failed"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_sources_close_when_a_later_source_factory_panics() {
    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let first_factory = CloseTrackingPollingSource {
        close_calls: Arc::clone(&close_calls),
        poll_error: None,
        close_error: Some("first source close failed"),
    };
    let first = environment.from_polling_source(move || first_factory.clone());
    let first_node = first.node_id();
    let second = environment.from_polling_source(|| -> CloseTrackingPollingSource {
        panic!("second source factory failed")
    });
    let second_node = second.node_id();
    first.union([second]).unwrap().collect();

    let Err(ExecutionError::MultipleFailures {
        primary,
        additional,
    }) = environment.execute()
    else {
        panic!("expected source setup and cleanup failures to be reported");
    };
    assert!(matches!(
        *primary,
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            ref message,
            ..
        } if node_id == second_node && message == "second source factory failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }] if *node_id == first_node && message == "first source close failed"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_source_closes_when_it_finishes_before_another_source_fails() {
    #[derive(Clone)]
    struct FailsAfterFirstSourceCloses {
        first_close_calls: Arc<AtomicUsize>,
        close_calls: Arc<AtomicUsize>,
    }

    impl PollingSource<i32> for FailsAfterFirstSourceCloses {
        fn poll_next(
            &mut self,
            _max_wait: Option<std::time::Duration>,
        ) -> Result<PollingSourcePoll<i32>, String> {
            if self.first_close_calls.load(Ordering::Relaxed) == 1 {
                Err("second source failed".to_owned())
            } else {
                Err("first source was not closed before polling the second".to_owned())
            }
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let first_close_calls = Arc::new(AtomicUsize::new(0));
    let first_factory = CloseTrackingPollingSource {
        close_calls: Arc::clone(&first_close_calls),
        poll_error: None,
        close_error: None,
    };
    let first = environment.from_polling_source(move || first_factory.clone());
    let first_node = first.node_id();
    let second_close_calls = Arc::new(AtomicUsize::new(0));
    let second_factory = FailsAfterFirstSourceCloses {
        first_close_calls: Arc::clone(&first_close_calls),
        close_calls: Arc::clone(&second_close_calls),
    };
    let second = environment.from_polling_source(move || second_factory.clone());
    let second_node = second.node_id();
    first.union([second]).unwrap().collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            message,
            ..
        }) if node_id == second_node && message == "second source failed"
    ));
    assert_ne!(first_node, second_node);
    assert_eq!(first_close_calls.load(Ordering::Relaxed), 1);
    assert_eq!(second_close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_source_close_failure_still_closes_remaining_sources() {
    struct CloseTrackingSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for CloseTrackingSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let first_close_calls = Arc::new(AtomicUsize::new(0));
    let first_factory = CloseTrackingPollingSource {
        close_calls: Arc::clone(&first_close_calls),
        poll_error: None,
        close_error: Some("first source close failed"),
    };
    let first = environment.from_polling_source(move || first_factory.clone());
    let first_node = first.node_id();
    let second_close_calls = Arc::new(AtomicUsize::new(0));
    let second_factory = CloseTrackingPollingSource {
        close_calls: Arc::clone(&second_close_calls),
        poll_error: None,
        close_error: Some("second source close failed"),
    };
    let second = environment.from_polling_source(move || second_factory.clone());
    let second_node = second.node_id();
    let sink_close_calls = Arc::new(AtomicUsize::new(0));
    first
        .union([second])
        .unwrap()
        .sink_function(CloseTrackingSink(Arc::clone(&sink_close_calls)));

    let Err(ExecutionError::MultipleFailures {
        primary,
        additional,
    }) = environment.execute()
    else {
        panic!("expected both source close failures to be reported");
    };
    assert!(matches!(
        *primary,
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            ref message,
            ..
        } if node_id == first_node && message == "first source close failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }] if *node_id == second_node && message == "second source close failed"
    ));
    assert_eq!(first_close_calls.load(Ordering::Relaxed), 1);
    assert_eq!(second_close_calls.load(Ordering::Relaxed), 1);
    assert_eq!(sink_close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_source_closes_when_a_sink_fails_to_open() {
    struct OpenFailureSink;

    impl SinkFunction<i32> for OpenFailureSink {
        fn open(&self) -> Result<(), String> {
            Err("sink open failed".to_owned())
        }

        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let close_calls = Arc::new(AtomicUsize::new(0));
    let source_factory = CloseTrackingPollingSource {
        close_calls: Arc::clone(&close_calls),
        poll_error: None,
        close_error: None,
    };
    let source = environment.from_polling_source(move || source_factory.clone());
    let source_node = source.node_id();
    source.sink_function(OpenFailureSink);

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Open,
            message,
            ..
        }) if node_id != source_node && message == "sink open failed"
    ));
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_sink_open_failure_closes_sinks_that_already_opened() {
    struct OpenFailureSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for OpenFailureSink {
        fn open(&self) -> Result<(), String> {
            Err("cannot open".to_owned())
        }

        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::<i32>::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(1))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let events = Arc::new(Mutex::new(Vec::new()));
    input.sink_function(RecordingSink {
        events: Arc::clone(&events),
        fail_on_value: None,
    });
    let failed_calls = Arc::new(AtomicUsize::new(0));
    let failed_sink_node = input
        .sink_function(OpenFailureSink(Arc::clone(&failed_calls)))
        .node_id();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Open,
            message,
            ..
        }) if node_id == failed_sink_node && message == "cannot open"
    ));
    assert_eq!(*events.lock().unwrap(), vec!["open", "close"]);
    assert_eq!(failed_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn polling_sink_open_failure_reports_cleanup_failures() {
    struct CloseFailureSink;

    impl SinkFunction<i32> for CloseFailureSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            Err("cannot close first sink".to_owned())
        }
    }

    struct OpenFailureSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for OpenFailureSink {
        fn open(&self) -> Result<(), String> {
            Err("cannot open second sink".to_owned())
        }

        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source =
        ScriptedPollingSource::<i32>::new([PollingAction::Finished], Arc::new(AtomicI64::new(0)));
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let first_sink_node = input.sink_function(CloseFailureSink).node_id();
    let second_sink_close_calls = Arc::new(AtomicUsize::new(0));
    let second_sink_node = input
        .sink_function(OpenFailureSink(Arc::clone(&second_sink_close_calls)))
        .node_id();

    let error = environment.execute().unwrap_err();

    let ExecutionError::MultipleFailures {
        primary,
        additional,
    } = &error
    else {
        panic!("expected the open and close failures to be reported");
    };
    assert!(matches!(
        primary.as_ref(),
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Open,
            message,
            ..
        } if *node_id == second_sink_node && message == "cannot open second sink"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }] if *node_id == first_sink_node && message == "cannot close first sink"
    ));
    assert_eq!(second_sink_close_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn polling_close_failure_does_not_skip_other_sinks() {
    struct CloseFailureSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for CloseFailureSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err("cannot close".to_owned())
        }
    }

    struct CloseTrackingSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for CloseTrackingSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source =
        ScriptedPollingSource::<i32>::new([PollingAction::Finished], Arc::new(AtomicI64::new(0)));
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let failing_closes = Arc::new(AtomicUsize::new(0));
    let failing_sink_node = input
        .sink_function(CloseFailureSink(Arc::clone(&failing_closes)))
        .node_id();
    let later_closes = Arc::new(AtomicUsize::new(0));
    input.sink_function(CloseTrackingSink(Arc::clone(&later_closes)));

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }) if node_id == failing_sink_node && message == "cannot close"
    ));
    assert_eq!(failing_closes.load(Ordering::Relaxed), 1);
    assert_eq!(later_closes.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_source_and_sink_close_failures_are_both_reported() {
    struct CloseFailureSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for CloseFailureSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err("cannot close sink".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::<i32>::new(
        [PollingAction::Failed("cannot poll source".to_owned())],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let source_node = input.node_id();
    let sink_closes = Arc::new(AtomicUsize::new(0));
    let sink_node = input
        .sink_function(CloseFailureSink(Arc::clone(&sink_closes)))
        .node_id();

    let error = environment.execute().unwrap_err();

    let ExecutionError::MultipleFailures {
        primary,
        additional,
    } = &error
    else {
        panic!("expected the source and close failures to be reported");
    };
    assert!(matches!(
        primary.as_ref(),
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            message,
            ..
        } if *node_id == source_node && message == "cannot poll source"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }] if *node_id == sink_node && message == "cannot close sink"
    ));
    assert_eq!(sink_closes.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_sink_invoke_and_close_failures_are_both_reported() {
    struct ProcessAndCloseFailureSink(Arc<AtomicUsize>);

    impl SinkFunction<i32> for ProcessAndCloseFailureSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Err("cannot invoke polling sink".to_owned())
        }

        fn close(&self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Err("cannot close polling sink".to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(1))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let sink_closes = Arc::new(AtomicUsize::new(0));
    let sink_node = input
        .sink_function(ProcessAndCloseFailureSink(Arc::clone(&sink_closes)))
        .node_id();

    let error = environment.execute().unwrap_err();

    let ExecutionError::MultipleFailures {
        primary,
        additional,
    } = &error
    else {
        panic!("expected the invoke and close failures to be reported");
    };
    assert!(matches!(
        primary.as_ref(),
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        } if *node_id == sink_node && message == "cannot invoke polling sink"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }] if *node_id == sink_node && message == "cannot close polling sink"
    ));
    assert_eq!(sink_closes.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_reports_all_sink_close_failures() {
    struct CloseFailureSink(&'static str);

    impl SinkFunction<i32> for CloseFailureSink {
        fn invoke(&self, _value: &i32, _timestamp: Option<i64>) -> Result<(), String> {
            Ok(())
        }

        fn close(&self) -> Result<(), String> {
            Err(self.0.to_owned())
        }
    }

    let environment = ExecutionEnvironment::new();
    let source =
        ScriptedPollingSource::<i32>::new([PollingAction::Finished], Arc::new(AtomicI64::new(0)));
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let first_sink_node = input
        .sink_function(CloseFailureSink("first close failed"))
        .node_id();
    let second_sink_node = input
        .sink_function(CloseFailureSink("second close failed"))
        .node_id();

    let error = environment.execute().unwrap_err();

    let ExecutionError::MultipleFailures {
        primary,
        additional,
    } = &error
    else {
        panic!("expected both close failures to be reported");
    };
    assert!(matches!(
        primary.as_ref(),
        ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        } if *node_id == first_sink_node && message == "first close failed"
    ));
    assert!(matches!(
        additional.as_slice(),
        [ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Close,
            message,
            ..
        }] if *node_id == second_sink_node && message == "second close failed"
    ));
}

#[test]
fn polling_source_unions_transformed_branches_in_source_order() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(1))),
            PollingAction::Event(StreamElement::Record(StreamRecord::new(2))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let left = input.map(|value| value * 10);
    let right = input.map(|value| value * 100);
    let union = left.union([right]).unwrap();
    let union_node = union.node_id();
    let collected = union.collect();

    let report = environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![10, 100, 20, 200]);
    let union_metrics = report.metrics_for(union_node).unwrap();
    assert_eq!(union_metrics.records_in(), 4);
    assert_eq!(union_metrics.records_out(), 4);
}

#[test]
fn polling_source_union_aligns_watermarks_before_window_reduction() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 1),
                1,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(9))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let left = input.map(|value| *value);
    let right = input.map(|value| (value.0, value.1 * 10));
    let union = left.union([right]).unwrap();
    let union_node = union.node_id();
    let windowed = union
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = windowed.node_id();
    let collected = windowed.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 11), 9)]
    );
    let union_metrics = report.metrics_for(union_node).unwrap();
    assert_eq!(union_metrics.records_in(), 2);
    assert_eq!(union_metrics.records_out(), 2);
    let window_metrics = report.metrics_for(window_node).unwrap();
    assert_eq!(window_metrics.records_in(), 2);
    assert_eq!(window_metrics.records_out(), 1);
}

#[test]
fn polling_source_reactivates_automatically_when_it_emits_a_record_after_idle() {
    let clock = Arc::new(AtomicI64::new(0));
    let left_source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Watermark(Watermark::new(20))),
            PollingAction::Event(StreamElement::WatermarkStatus(WatermarkStatus::Idle)),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 1),
                25,
            ))),
            PollingAction::PendingAfterWait,
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                26,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(29))),
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let right_source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Watermark(Watermark::new(20))),
            PollingAction::EventAfterWait(StreamElement::Watermark(Watermark::new(30))),
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        clock,
    );
    let left_factory = left_source.clone();
    let right_factory = right_source.clone();
    let environment = ExecutionEnvironment::new();
    let left = environment.from_polling_source(move || left_factory.clone());
    let right = environment.from_polling_source(move || right_factory.clone());
    let collected = left
        .union([right])
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3), 29)]
    );
}

#[test]
fn polling_source_union_accepts_timer_output_from_one_branch() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let source_factory = source.clone();
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let input = environment.from_polling_source(move || source_factory.clone());
    let timed_branch = input
        .clone()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 5,
            cancel_on_second_element: false,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let empty_branch = input.filter(|_| false);
    let union = timed_branch.union([empty_branch]).unwrap();
    let union_node = union.node_id();
    let collected = union.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 9)]
    );
    assert_eq!(fire_calls.load(Ordering::Relaxed), 1);
    let union_metrics = report.metrics_for(union_node).unwrap();
    assert_eq!(union_metrics.records_in(), 1);
    assert_eq!(union_metrics.records_out(), 1);
}

#[test]
fn polling_source_union_duplicates_a_repeated_input() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(7, 42))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let union = input.union([input.clone()]).unwrap();
    let union_node = union.node_id();
    let collected = union.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(7, 42),
            StreamRecord::with_timestamp(7, 42),
        ]
    );
    let union_metrics = report.metrics_for(union_node).unwrap();
    assert_eq!(union_metrics.records_in(), 2);
    assert_eq!(union_metrics.records_out(), 2);
}

#[test]
fn polling_sources_are_polled_in_round_robin_order() {
    let environment = ExecutionEnvironment::new();
    let first_source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(1))),
            PollingAction::Event(StreamElement::Record(StreamRecord::new(2))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let second_source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(10))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let first_factory = first_source.clone();
    let second_factory = second_source.clone();
    let first = environment.from_polling_source(move || first_factory.clone());
    let second = environment.from_polling_source(move || second_factory.clone());
    let collected = first.union([second]).unwrap().collect();

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![1, 10, 2]);
}

#[test]
fn polling_union_waits_for_every_source_watermark_after_early_finish() {
    let environment = ExecutionEnvironment::new();
    let first_source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 1),
                1,
            ))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let second_source = ScriptedPollingSource::new(
        [
            PollingAction::PendingAfterWait,
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                2,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(9))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let first_factory = first_source.clone();
    let second_factory = second_source.clone();
    let first = environment.from_polling_source(move || first_factory.clone());
    let second = environment.from_polling_source(move || second_factory.clone());
    let windowed = first
        .union([second])
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let collected = windowed.collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3), 9)]
    );
}

#[test]
fn polling_source_timers_advance_while_another_source_is_idle() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let timed_source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let idle_source = ScriptedPollingSource::new(
        [PollingAction::PendingAfterWait, PollingAction::Finished],
        Arc::clone(&clock),
    );
    let timed_factory = timed_source.clone();
    let idle_factory = idle_source.clone();
    let idle_waits = Arc::clone(&idle_source.waits);
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let timed_branch = environment
        .from_polling_source(move || timed_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 5,
            cancel_on_second_element: false,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let idle_input = environment.from_polling_source(move || idle_factory.clone());
    let collected = timed_branch.union([idle_input]).unwrap().collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 9)]
    );
    assert_eq!(fire_calls.load(Ordering::Relaxed), 1);
    assert!(
        idle_waits
            .lock()
            .unwrap()
            .contains(&Some(Duration::from_millis(5)))
    );
}

#[test]
fn polling_source_timers_fire_before_an_event_after_another_source_waits() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let timed_source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::PendingAfterWait,
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let event_source = ScriptedPollingSource::new(
        [
            PollingAction::EventAfterWait(StreamElement::Record(StreamRecord::with_timestamp(
                ('y', 10),
                42,
            ))),
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let timed_factory = timed_source.clone();
    let event_factory = event_source.clone();
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let timed_branch = environment
        .from_polling_source(move || timed_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 5,
            cancel_on_second_element: false,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let event_input = environment.from_polling_source(move || event_factory.clone());
    let collected = timed_branch.union([event_input]).unwrap().collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 2), 9),
            StreamRecord::with_timestamp(('y', 10), 42),
        ]
    );
    assert_eq!(fire_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_source_failure_reports_the_failing_source_node() {
    let environment = ExecutionEnvironment::new();
    let finished_source =
        ScriptedPollingSource::<i32>::new([PollingAction::Finished], Arc::new(AtomicI64::new(0)));
    let failing_source = ScriptedPollingSource::<i32>::new(
        [PollingAction::Failed("source failed".to_owned())],
        Arc::new(AtomicI64::new(0)),
    );
    let finished_factory = finished_source.clone();
    let failing_factory = failing_source.clone();
    let finished = environment.from_polling_source(move || finished_factory.clone());
    let failing = environment.from_polling_source(move || failing_factory.clone());
    let failing_node = failing.node_id();
    finished.union([failing]).unwrap().collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            message,
            ..
        }) if node_id == failing_node && message == "source failed"
    ));
}

#[test]
fn polling_graph_round_robins_bounded_and_polling_sources() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::new(10))),
            PollingAction::Event(StreamElement::Record(StreamRecord::new(20))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let bounded = environment.from_collection([1]);
    let polling = environment.from_polling_source(move || source_factory.clone());
    let bounded_node = bounded.node_id();
    let polling_node = polling.node_id();
    let collected = bounded.union([polling]).unwrap().collect();

    let report = environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![1, 10, 20]);
    assert_eq!(report.metrics_for(bounded_node).unwrap().records_out(), 1);
    assert_eq!(report.metrics_for(polling_node).unwrap().records_out(), 2);
}

#[test]
fn bounded_source_completion_does_not_hold_back_polling_window_watermarks() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::PendingAfterWait,
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                2,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(9))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let polling = environment.from_polling_source(move || source_factory.clone());
    let bounded = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
        StreamElement::WatermarkStatus(WatermarkStatus::Idle),
    ]);
    let windowed = polling
        .union([bounded])
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let collected = windowed.collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3), 9)]
    );
}

#[test]
fn subpartitioned_bounded_source_runs_with_a_polling_source() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::PendingAfterWait,
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                2,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(9))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let polling = environment.from_polling_source(move || source_factory.clone());
    let bounded = environment
        .from_subpartitioned_elements(
            vec![2, 7],
            [(
                2,
                StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            )],
        )
        .unwrap();
    let windowed = polling
        .union([bounded])
        .unwrap()
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let collected = windowed.collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 3), 9)]
    );
}

#[test]
fn polling_window_routes_late_records_to_a_side_output_branch() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::<(char, i32)>::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 1),
                1,
            ))),
            PollingAction::Event(StreamElement::Watermark(Watermark::new(14))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 99),
                2,
            ))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let late_tag = OutputTag::<(char, i32)>::new("late-records");
    let main = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = main.node_id();
    let main_results = main.collect_records();
    let late_stream = main.get_side_output(&late_tag);
    let late_node = late_stream.node_id();
    let raw_late_results = late_stream.collect_records();
    let mapped_late = late_stream.map(|value| (value.0, value.1 * 10));
    let mapped_late_node = mapped_late.node_id();
    let late_windowed = mapped_late
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(100, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let late_window_node = late_windowed.node_id();
    let late_results = late_windowed.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        main_results.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 1), 9)]
    );
    assert_eq!(
        raw_late_results.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 99), 2)]
    );
    assert_eq!(
        late_results.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 990), 99)]
    );
    assert_eq!(report.metrics_for(window_node).unwrap().records_out(), 1);
    assert_eq!(
        report
            .metrics_for(window_node)
            .unwrap()
            .late_records_dropped(),
        0
    );
    assert_eq!(report.metrics_for(late_node).unwrap().records_in(), 1);
    assert_eq!(report.metrics_for(late_node).unwrap().records_out(), 1);
    assert_eq!(
        report.metrics_for(mapped_late_node).unwrap().records_in(),
        1
    );
    assert_eq!(
        report.metrics_for(mapped_late_node).unwrap().records_out(),
        1
    );
    assert_eq!(
        report.metrics_for(late_window_node).unwrap().records_in(),
        1
    );
    assert_eq!(
        report.metrics_for(late_window_node).unwrap().records_out(),
        1
    );
}

#[test]
fn polling_source_runs_linear_transforms_around_window_reduction() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 1),
                1,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                2,
            ))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let input = environment.from_polling_source(move || source_factory.clone());
    let source_node = input.node_id();
    let mapped = input.map(|value| (value.0, value.1 * 10));
    let map_node = mapped.node_id();
    let filtered = mapped.filter(|value| value.1 >= 20);
    let filter_node = filtered.node_id();
    let expanded = filtered.flat_map(|value| [(value.0, value.1), (value.0, value.1 + 1)]);
    let flat_map_node = expanded.node_id();
    let keyed = expanded.key_by(|value| value.0);
    let key_by_node = keyed.node_id();
    let reduced = keyed
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let window_node = reduced.node_id();
    let mapped_result = reduced.map(|value| (value.0, value.1 + 1));
    let result_node = mapped_result.node_id();
    let collected = mapped_result.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 42), 9)]
    );
    let source_metrics = report.metrics_for(source_node).unwrap();
    assert_eq!(source_metrics.records_in(), 0);
    assert_eq!(source_metrics.records_out(), 2);
    let map_metrics = report.metrics_for(map_node).unwrap();
    assert_eq!(map_metrics.records_in(), 2);
    assert_eq!(map_metrics.records_out(), 2);
    let filter_metrics = report.metrics_for(filter_node).unwrap();
    assert_eq!(filter_metrics.records_in(), 2);
    assert_eq!(filter_metrics.records_out(), 1);
    let flat_map_metrics = report.metrics_for(flat_map_node).unwrap();
    assert_eq!(flat_map_metrics.records_in(), 1);
    assert_eq!(flat_map_metrics.records_out(), 2);
    let key_by_metrics = report.metrics_for(key_by_node).unwrap();
    assert_eq!(key_by_metrics.records_in(), 2);
    assert_eq!(key_by_metrics.records_out(), 2);
    let window_metrics = report.metrics_for(window_node).unwrap();
    assert_eq!(window_metrics.records_in(), 2);
    assert_eq!(window_metrics.records_out(), 1);
    let result_metrics = report.metrics_for(result_node).unwrap();
    assert_eq!(result_metrics.records_in(), 1);
    assert_eq!(result_metrics.records_out(), 1);
}

#[test]
fn polling_source_supports_keyed_reduction_without_windows() {
    let environment = ExecutionEnvironment::new();
    let source = ScriptedPollingSource::<(char, i32)>::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 1),
                1,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                2,
            ))),
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('y', 4),
                3,
            ))),
            PollingAction::Finished,
        ],
        Arc::new(AtomicI64::new(0)),
    );
    let source_factory = source.clone();
    let keyed = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|value| value.0);
    let key_by_node = keyed.node_id();
    let reduced = keyed.try_reduce(|previous, current| {
        previous
            .1
            .checked_add(current.1)
            .map(|sum| (previous.0, sum))
            .ok_or("sum overflow")
    });
    let reduce_node = reduced.node_id();
    let collected = reduced.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 1), 1),
            StreamRecord::with_timestamp(('x', 3), 2),
            StreamRecord::with_timestamp(('y', 4), 3),
        ]
    );
    let key_by_metrics = report.metrics_for(key_by_node).unwrap();
    assert_eq!(key_by_metrics.records_in(), 3);
    assert_eq!(key_by_metrics.records_out(), 3);
    let reduce_metrics = report.metrics_for(reduce_node).unwrap();
    assert_eq!(reduce_metrics.records_in(), 3);
    assert_eq!(reduce_metrics.records_out(), 3);
}

#[test]
fn polling_source_fires_due_timers_before_an_event_at_the_deadline() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::EventAfterWait(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 3),
                2,
            ))),
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let source_factory = source.clone();
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 5,
            cancel_on_second_element: false,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 2), 9)]
    );
    assert_eq!(fire_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn polling_source_does_not_wait_for_timers_after_it_finishes() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::Relaxed)
    });
    let source = ScriptedPollingSource::new(
        [
            PollingAction::Event(StreamElement::Record(StreamRecord::with_timestamp(
                ('x', 2),
                1,
            ))),
            PollingAction::Finished,
        ],
        Arc::clone(&clock),
    );
    let waits = Arc::clone(&source.waits);
    let source_factory = source.clone();
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_polling_source(move || source_factory.clone())
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 50,
            cancel_on_second_element: false,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
    assert_eq!(fire_calls.load(Ordering::Relaxed), 0);
    assert_eq!(clock.load(Ordering::Relaxed), 0);
    assert!(
        waits
            .lock()
            .unwrap()
            .contains(&Some(Duration::from_millis(50)))
    );
}

#[test]
fn custom_processing_time_timers_can_be_deleted_before_they_fire() {
    let clock = Arc::new(AtomicI64::new(100));
    let clock_calls = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock_calls.fetch_add(1, Ordering::Relaxed)
    });
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 1),
            StreamRecord::with_timestamp(('x', 3), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 3,
            cancel_on_second_element: true,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
    assert_eq!(fire_calls.load(Ordering::Relaxed), 0);
}

#[test]
fn processing_time_fire_and_purge_clears_the_window_before_later_records() {
    let clock = Arc::new(AtomicI64::new(100));
    let clock_calls = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock_calls.fetch_add(1, Ordering::Relaxed)
    });
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 2), 1),
            StreamRecord::with_timestamp(('x', 3), 2),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 2,
            cancel_on_second_element: false,
            processing_result: TriggerResult::FireAndPurge,
            event_time_result: TriggerResult::Fire,
            fire_calls: Arc::new(AtomicUsize::new(0)),
            clear_calls: Arc::new(AtomicUsize::new(0)),
            advance_clock_on_clear: None,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 2), 9),
            StreamRecord::with_timestamp(('x', 3), 9),
        ]
    );
}

#[test]
fn event_time_cleanup_keeps_uncancelled_timers_without_window_contents() {
    let clock = Arc::new(AtomicI64::new(100));
    let clock_calls = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock_calls.fetch_add(1, Ordering::Relaxed)
    });
    let fire_calls = Arc::new(AtomicUsize::new(0));
    let clear_calls = Arc::new(AtomicUsize::new(0));
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 1)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(ProcessingTimeTrigger {
            timer_delay: 100,
            cancel_on_second_element: false,
            processing_result: TriggerResult::Fire,
            event_time_result: TriggerResult::Continue,
            fire_calls: Arc::clone(&fire_calls),
            clear_calls: Arc::clone(&clear_calls),
            advance_clock_on_clear: Some(Arc::clone(&clock)),
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
    assert_eq!(fire_calls.load(Ordering::Relaxed), 1);
    assert_eq!(clear_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn custom_triggers_support_purge_and_fire_and_purge() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp(('x', 1), 1),
            StreamRecord::with_timestamp(('x', 2), 2),
            StreamRecord::with_timestamp(('x', 3), 3),
            StreamRecord::with_timestamp(('x', 4), 4),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(PurgeThenFire)
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 7), 9)]
    );
}

#[test]
fn custom_trigger_state_type_conflicts_fail_at_the_current_record() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_records([StreamRecord::with_timestamp(('x', 1), 1)])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(MismatchedStateTypes)
        .unwrap()
        .reduce(|previous, _| *previous);
    let window_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            record_index: Some(0),
            message,
            ..
        }) if node_id == window_node && message.contains("trigger state \"shared\"")
    ));
}

#[test]
fn trigger_element_errors_report_the_current_record() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_records([StreamRecord::with_timestamp(('x', 1), 1)])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(FailingWindowTrigger(FailingTriggerCallback::Element))
        .unwrap()
        .reduce(|previous, _| *previous);
    let window_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == window_node && message == "element callback failed"
    ));
}

#[test]
fn trigger_event_time_errors_are_returned_during_watermark_processing() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(FailingWindowTrigger(FailingTriggerCallback::EventTime))
        .unwrap()
        .reduce(|previous, _| *previous);
    let window_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if node_id == window_node && message == "event-time callback failed"
    ));
}

#[test]
fn trigger_clear_errors_are_returned_during_window_cleanup() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .trigger(FailingWindowTrigger(FailingTriggerCallback::Clear))
        .unwrap()
        .reduce(|previous, _| *previous);
    let window_node = windowed.node_id();
    windowed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if node_id == window_node && message == "clear callback failed"
    ));
}

#[test]
fn session_windows_reject_triggers_without_merge_support() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_records([StreamRecord::with_timestamp(('x', 1), 1)])
        .key_by(|(key, _)| *key)
        .window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap());

    assert!(matches!(
        windowed.trigger(EveryTwoElements),
        Err(WindowConfigurationError::CustomTriggerOnMergingAssigner)
    ));
}

#[test]
fn global_windows_do_not_emit_without_a_custom_trigger() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(("a", 2), 1),
            StreamRecord::with_timestamp(("b", 7), 2),
            StreamRecord::with_timestamp(("a", 3), 3),
        ])
        .key_by(|(key, _)| *key)
        .window(GlobalWindows::new())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert!(result.values().unwrap().is_empty());
}

#[test]
fn global_windows_emit_when_a_custom_trigger_fires() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 2), 1),
            StreamRecord::with_timestamp(('b', 7), 2),
            StreamRecord::with_timestamp(('a', 3), 3),
        ])
        .key_by(|(key, _)| *key)
        .window(GlobalWindows::new())
        .trigger(EveryTwoElements)
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    let values = result
        .values()
        .unwrap()
        .into_iter()
        .map(StreamRecord::into_value)
        .collect::<Vec<_>>();
    assert_eq!(values, vec![('a', 5)]);
}

#[test]
fn bounded_record_source_is_lazy_and_emits_its_final_watermark() {
    let environment = ExecutionEnvironment::new();
    let generated = Arc::new(AtomicUsize::new(0));
    let source_generated = Arc::clone(&generated);
    let result = environment
        .from_record_source(move || {
            let source_generated = Arc::clone(&source_generated);
            (0..2).map(move |value| {
                source_generated.fetch_add(1, Ordering::Relaxed);
                StreamRecord::with_timestamp(('a', value), value as i64)
            })
        })
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    assert_eq!(generated.load(Ordering::Relaxed), 0);
    environment.execute().unwrap();
    assert_eq!(generated.load(Ordering::Relaxed), 2);

    let values = result
        .values()
        .unwrap()
        .into_iter()
        .map(StreamRecord::into_value)
        .collect::<Vec<_>>();
    assert_eq!(values, vec![('a', 1)]);
}

#[test]
fn keyed_sink_receives_selected_key_and_original_value() {
    let environment = ExecutionEnvironment::new();
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink_seen = std::sync::Arc::clone(&seen);
    environment
        .from_collection([
            (1, "first".to_owned()),
            (2, "second".to_owned()),
            (1, "third".to_owned()),
        ])
        .key_by(|(key, _)| *key)
        .sink(move |key, value| {
            sink_seen.lock().unwrap().push((*key, value.1.clone()));
            Ok::<_, std::convert::Infallible>(())
        });

    environment.execute().unwrap();

    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            (1, "first".to_owned()),
            (2, "second".to_owned()),
            (1, "third".to_owned()),
        ]
    );
}

#[test]
fn rebalance_routes_records_round_robin_to_rich_subtasks() {
    struct SubtaskMap {
        id: usize,
        next: usize,
    }

    impl RichMapFunction<i32, (i32, usize, usize)> for SubtaskMap {
        fn map(&mut self, value: &i32) -> Result<(i32, usize, usize), String> {
            let result = (*value, self.id, self.next);
            self.next += 1;
            Ok(result)
        }
    }

    let environment = ExecutionEnvironment::new();
    let subtask_ids = Arc::new(AtomicUsize::new(0));
    let factory_ids = Arc::clone(&subtask_ids);
    let mapped = environment
        .from_records(
            (0_i32..8).map(|value| StreamRecord::with_timestamp(value, i64::from(value) * 10)),
        )
        .rebalance_to(3)
        .unwrap()
        .map_rich(move || SubtaskMap {
            id: factory_ids.fetch_add(1, Ordering::SeqCst),
            next: 0,
        })
        .collect_records();
    let rebalance_node_name = environment
        .execution_plan()
        .unwrap()
        .graph()
        .nodes()
        .iter()
        .find(|node| node.kind() == StreamNodeKind::Rebalance)
        .unwrap()
        .name()
        .to_owned();

    environment.execute().unwrap();

    assert_eq!(rebalance_node_name, "Rebalance(p=3)");
    assert_eq!(
        mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((0, 0, 0), 0),
            StreamRecord::with_timestamp((1, 1, 0), 10),
            StreamRecord::with_timestamp((2, 2, 0), 20),
            StreamRecord::with_timestamp((3, 0, 1), 30),
            StreamRecord::with_timestamp((4, 1, 1), 40),
            StreamRecord::with_timestamp((5, 2, 1), 50),
            StreamRecord::with_timestamp((6, 0, 2), 60),
            StreamRecord::with_timestamp((7, 1, 2), 70),
        ]
    );
}

#[test]
fn chained_rebalances_route_each_input_subtask_round_robin() {
    struct SubtaskMap {
        id: usize,
        next: usize,
    }

    impl RichMapFunction<i32, (i32, usize, usize)> for SubtaskMap {
        fn map(&mut self, value: &i32) -> Result<(i32, usize, usize), String> {
            let result = (*value, self.id, self.next);
            self.next += 1;
            Ok(result)
        }
    }

    let environment = ExecutionEnvironment::new();
    let subtask_ids = Arc::new(AtomicUsize::new(0));
    let factory_ids = Arc::clone(&subtask_ids);
    let mapped = environment
        .from_collection(0_i32..8)
        .rebalance_to(4)
        .unwrap()
        .rebalance_to(2)
        .unwrap()
        .map_rich(move || SubtaskMap {
            id: factory_ids.fetch_add(1, Ordering::SeqCst),
            next: 0,
        })
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        mapped.values().unwrap(),
        vec![
            (0, 0, 0),
            (1, 0, 1),
            (2, 0, 2),
            (3, 0, 3),
            (4, 1, 0),
            (5, 1, 1),
            (6, 1, 2),
            (7, 1, 3),
        ]
    );
}

#[test]
fn rebalance_opens_and_closes_empty_output_subtasks() {
    struct LifecycleMap {
        opens: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
    }

    impl RichMapFunction<i32, i32> for LifecycleMap {
        fn open(&mut self) -> Result<(), String> {
            self.opens.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn map(&mut self, value: &i32) -> Result<i32, String> {
            Ok(*value)
        }

        fn close(&mut self) -> Result<(), String> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let opens = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let factory_opens = Arc::clone(&opens);
    let factory_closes = Arc::clone(&closes);
    let mapped = environment
        .from_collection([7])
        .rebalance_to(4)
        .unwrap()
        .map_rich(move || LifecycleMap {
            opens: Arc::clone(&factory_opens),
            closes: Arc::clone(&factory_closes),
        })
        .collect();

    environment.execute().unwrap();

    assert_eq!(mapped.values().unwrap(), vec![7]);
    assert_eq!(opens.load(Ordering::SeqCst), 4);
    assert_eq!(closes.load(Ordering::SeqCst), 4);
}

#[test]
fn rebalance_preserves_watermarks_for_keyed_windows_on_separate_subtasks() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 2), 11)),
            StreamElement::Watermark(Watermark::new(19)),
        ])
        .rebalance_to(3)
        .unwrap()
        .key_by(|(key, _)| *key)
        .partition_by_key_groups(KeyGroupPartitioning::new(3, 3).unwrap(), |key| *key as i32)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        windowed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 1), 9),
            StreamRecord::with_timestamp(('a', 2), 19),
        ]
    );
}

#[test]
fn rebalance_rejects_zero_parallelism_without_adding_a_node() {
    let environment = ExecutionEnvironment::new();
    let stream = environment.from_collection([1, 2]);

    assert_eq!(
        stream.rebalance_to(0).err(),
        Some(StreamBuildError::InvalidParallelism { parallelism: 0 })
    );
    assert_eq!(
        stream.rebalance_to(MAX_KEY_GROUP_COUNT + 1).err(),
        Some(StreamBuildError::InvalidParallelism {
            parallelism: MAX_KEY_GROUP_COUNT + 1,
        })
    );

    let collected = stream.collect();
    let plan = environment.execution_plan().unwrap();
    assert!(
        plan.graph()
            .nodes()
            .iter()
            .all(|node| node.kind() != StreamNodeKind::Rebalance)
    );

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![1, 2]);
}

#[test]
fn rebalance_to_one_keeps_every_record_on_the_only_subtask() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection([3, 1, 4])
        .rebalance_to(1)
        .unwrap()
        .collect();

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![3, 1, 4]);
}

#[test]
fn custom_partition_routes_selected_keys_to_subtasks_and_preserves_timestamps() {
    struct SubtaskMap {
        id: usize,
    }

    impl RichMapFunction<i32, (i32, usize)> for SubtaskMap {
        fn map(&mut self, value: &i32) -> Result<(i32, usize), String> {
            Ok((*value, self.id))
        }
    }

    let environment = ExecutionEnvironment::new();
    let subtask_ids = Arc::new(AtomicUsize::new(0));
    let factory_ids = Arc::clone(&subtask_ids);
    let selector_calls = Arc::new(AtomicUsize::new(0));
    let selector_call_count = Arc::clone(&selector_calls);
    let partitioner_calls = Arc::new(AtomicUsize::new(0));
    let partitioner_call_count = Arc::clone(&partitioner_calls);
    let collected = environment
        .from_records(
            (0_i32..9).map(|value| StreamRecord::with_timestamp(value, i64::from(value) * 10)),
        )
        .partition_custom_to(
            3,
            move |value| {
                selector_call_count.fetch_add(1, Ordering::SeqCst);
                value % 3
            },
            move |key, parallelism| {
                partitioner_call_count.fetch_add(1, Ordering::SeqCst);
                assert_eq!(parallelism, 3);
                *key as usize
            },
        )
        .unwrap()
        .map_rich(move || SubtaskMap {
            id: factory_ids.fetch_add(1, Ordering::SeqCst),
        })
        .collect_records();
    let plan = environment.execution_plan().unwrap();
    let custom_node = plan
        .graph()
        .nodes()
        .iter()
        .find(|node| node.kind() == StreamNodeKind::CustomPartition)
        .unwrap();
    assert_eq!(custom_node.name(), "CustomPartition(p=3)");

    environment.execute().unwrap();

    let mut actual = collected.values().unwrap();
    actual.sort_by_key(|record| record.value().0);
    assert_eq!(
        actual,
        (0_i32..9)
            .map(|value| {
                StreamRecord::with_timestamp((value, (value % 3) as usize), i64::from(value) * 10)
            })
            .collect::<Vec<_>>()
    );
    assert_eq!(selector_calls.load(Ordering::SeqCst), 9);
    assert_eq!(partitioner_calls.load(Ordering::SeqCst), 9);
}

#[test]
fn custom_partition_rejects_a_target_outside_the_requested_parallelism() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([7])
        .partition_custom_to(3, |_| 0, |_, parallelism| parallelism)
        .unwrap()
        .collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        } if message == "custom partition selected subtask 3 outside 0..3"
    ));
}

#[test]
fn custom_partition_preserves_watermarks_for_keyed_windows() {
    let environment = ExecutionEnvironment::new();
    let windowed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 2), 11)),
            StreamElement::Watermark(Watermark::new(19)),
        ])
        .partition_custom_to(
            3,
            |(key, _)| *key,
            |key, parallelism| *key as usize % parallelism,
        )
        .unwrap()
        .key_by(|(key, _)| *key)
        .partition_by_key_groups(KeyGroupPartitioning::new(3, 3).unwrap(), |key| *key as i32)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        windowed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 1), 9),
            StreamRecord::with_timestamp(('a', 2), 19),
        ]
    );
}

#[test]
fn custom_partition_routes_union_records_in_the_general_dag_executor() {
    let environment = ExecutionEnvironment::new();
    let left = environment
        .from_collection([1, 2, 3])
        .map(|value| value * 10);
    let right = environment
        .from_collection([4, 5, 6])
        .map(|value| value * 10);
    let collected = left
        .union([right])
        .unwrap()
        .partition_custom_to(
            3,
            |value| value % 3,
            |key, parallelism| *key as usize % parallelism,
        )
        .unwrap()
        .collect();

    environment.execute().unwrap();

    let mut values = collected.values().unwrap();
    values.sort_unstable();
    assert_eq!(values, vec![10, 20, 30, 40, 50, 60]);
}

#[test]
fn custom_partition_opens_and_closes_empty_output_subtasks() {
    struct LifecycleMap {
        opens: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
    }

    impl RichMapFunction<i32, i32> for LifecycleMap {
        fn open(&mut self) -> Result<(), String> {
            self.opens.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn map(&mut self, value: &i32) -> Result<i32, String> {
            Ok(*value)
        }

        fn close(&mut self) -> Result<(), String> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let opens = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let factory_opens = Arc::clone(&opens);
    let factory_closes = Arc::clone(&closes);
    let collected = environment
        .from_collection([7])
        .partition_custom_to(4, |_| 0, |_, _| 0)
        .unwrap()
        .map_rich(move || LifecycleMap {
            opens: Arc::clone(&factory_opens),
            closes: Arc::clone(&factory_closes),
        })
        .collect();

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![7]);
    assert_eq!(opens.load(Ordering::SeqCst), 4);
    assert_eq!(closes.load(Ordering::SeqCst), 4);
}

#[test]
fn custom_partition_rejects_invalid_parallelism_without_adding_a_node() {
    let environment = ExecutionEnvironment::new();
    let stream = environment.from_collection([1, 2]);

    assert_eq!(
        stream
            .partition_custom_to(0, |value| *value, |key, _| *key as usize)
            .err(),
        Some(StreamBuildError::InvalidParallelism { parallelism: 0 })
    );
    assert_eq!(
        stream
            .partition_custom_to(
                MAX_KEY_GROUP_COUNT + 1,
                |value| *value,
                |key, _| { *key as usize }
            )
            .err(),
        Some(StreamBuildError::InvalidParallelism {
            parallelism: MAX_KEY_GROUP_COUNT + 1,
        })
    );

    let collected = stream.collect();
    let plan = environment.execution_plan().unwrap();
    assert!(
        plan.graph()
            .nodes()
            .iter()
            .all(|node| node.kind() != StreamNodeKind::CustomPartition)
    );

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![1, 2]);
}

#[test]
fn custom_partition_to_one_keeps_every_record_on_the_only_subtask() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection([3, 1, 4])
        .partition_custom_to(1, |value| *value, |_, _| 0)
        .unwrap()
        .collect();

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![3, 1, 4]);
}

#[test]
fn keyed_custom_partition_keeps_reductions_on_selected_subtasks() {
    struct SubtaskMap {
        id: usize,
    }

    impl RichMapFunction<(char, i32), ((char, i32), usize)> for SubtaskMap {
        fn map(&mut self, value: &(char, i32)) -> Result<((char, i32), usize), String> {
            Ok((*value, self.id))
        }
    }

    let environment = ExecutionEnvironment::new();
    let subtask_ids = Arc::new(AtomicUsize::new(0));
    let factory_ids = Arc::clone(&subtask_ids);
    let collected = environment
        .from_collection([('a', 1), ('b', 10), ('a', 2), ('b', 20)])
        .key_by(|(key, _)| *key)
        .partition_custom_to(3, |key, parallelism| match *key {
            'a' => 0,
            'b' => parallelism - 1,
            _ => 1,
        })
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .map_rich(move || SubtaskMap {
            id: factory_ids.fetch_add(1, Ordering::SeqCst),
        })
        .collect();

    environment.execute().unwrap();

    let mut actual = collected.values().unwrap();
    actual.sort_by_key(|((key, value), subtask)| (*key, *value, *subtask));
    assert_eq!(
        actual,
        vec![(('a', 1), 0), (('a', 3), 0), (('b', 10), 2), (('b', 30), 2),]
    );
}

#[test]
fn keyed_custom_partition_supports_non_clone_keys_without_equality_or_hash_traits() {
    struct LocalKey(i32);

    struct SubtaskMap {
        id: usize,
    }

    impl RichMapFunction<i32, (i32, usize)> for SubtaskMap {
        fn map(&mut self, value: &i32) -> Result<(i32, usize), String> {
            Ok((*value, self.id))
        }
    }

    let environment = ExecutionEnvironment::new();
    let subtask_ids = Arc::new(AtomicUsize::new(0));
    let factory_ids = Arc::clone(&subtask_ids);
    let collected = environment
        .from_collection([0, 1, 2, 3])
        .key_by(|value| LocalKey(value % 2))
        .partition_custom_to(2, |key, parallelism| key.0 as usize % parallelism)
        .unwrap()
        .map_rich(move || SubtaskMap {
            id: factory_ids.fetch_add(1, Ordering::SeqCst),
        })
        .collect();

    environment.execute().unwrap();

    let mut actual = collected.values().unwrap();
    actual.sort_unstable();
    assert_eq!(actual, vec![(0, 0), (1, 1), (2, 0), (3, 1)]);
}

#[test]
fn key_group_partition_supports_non_clone_keys_without_equality_or_hash_traits() {
    struct LocalKey(i32);

    struct SubtaskMap {
        id: usize,
    }

    impl RichMapFunction<i32, (i32, usize)> for SubtaskMap {
        fn map(&mut self, value: &i32) -> Result<(i32, usize), String> {
            Ok((*value, self.id))
        }
    }

    let environment = ExecutionEnvironment::new();
    let subtask_ids = Arc::new(AtomicUsize::new(0));
    let factory_ids = Arc::clone(&subtask_ids);
    let partitioning = KeyGroupPartitioning::new(3, 3).unwrap();
    let collected = environment
        .from_collection([0, 1, 2, 3])
        .key_by(|value| LocalKey(value % 2))
        .partition_by_key_groups(partitioning, |key| key.0)
        .map_rich(move || SubtaskMap {
            id: factory_ids.fetch_add(1, Ordering::SeqCst),
        })
        .collect();

    environment.execute().unwrap();

    let mut actual = collected.values().unwrap();
    actual.sort_unstable();
    let mut expected = (0..4)
        .map(|value| (value, partitioning.subtask_for_hash(value % 2)))
        .collect::<Vec<_>>();
    expected.sort_unstable();
    assert_eq!(actual, expected);
}

#[test]
fn keyed_try_key_group_partition_reports_hash_errors_with_record_indexes() {
    struct LocalKey(i32);

    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([1, 2])
        .key_by(|value| LocalKey(*value))
        .try_partition_by_key_groups(KeyGroupPartitioning::new(2, 2).unwrap(), |key| {
            if key.0 == 2 {
                Err("key hash failed")
            } else {
                Ok(key.0)
            }
        })
        .map(|value| *value)
        .collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        } if message == "key hash failed"
    ));
}

#[test]
fn keyed_fallible_custom_partition_supports_non_clone_keys() {
    struct LocalKey(i32);

    struct SubtaskMap {
        id: usize,
    }

    impl RichMapFunction<i32, (i32, usize)> for SubtaskMap {
        fn map(&mut self, value: &i32) -> Result<(i32, usize), String> {
            Ok((*value, self.id))
        }
    }

    let environment = ExecutionEnvironment::new();
    let subtask_ids = Arc::new(AtomicUsize::new(0));
    let factory_ids = Arc::clone(&subtask_ids);
    let collected = environment
        .from_collection([0, 1, 2, 3])
        .key_by(|value| LocalKey(value % 2))
        .try_partition_custom_to(2, |key, parallelism| {
            Ok::<_, String>(key.0 as usize % parallelism)
        })
        .unwrap()
        .map_rich(move || SubtaskMap {
            id: factory_ids.fetch_add(1, Ordering::SeqCst),
        })
        .collect();

    environment.execute().unwrap();

    let mut actual = collected.values().unwrap();
    actual.sort_unstable();
    assert_eq!(actual, vec![(0, 0), (1, 1), (2, 0), (3, 1)]);
}

#[test]
fn try_custom_partition_reports_callback_errors_with_record_indexes() {
    let key_environment = ExecutionEnvironment::new();
    key_environment
        .from_collection([7])
        .try_partition_custom_to(
            3,
            |_| Err::<i32, _>("key selector failed"),
            |_, _| Ok::<usize, String>(0),
        )
        .unwrap()
        .collect();
    let key_error = key_environment.execute().unwrap_err();

    assert!(matches!(
        key_error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        } if message == "key selector failed"
    ));

    let partitioner_environment = ExecutionEnvironment::new();
    partitioner_environment
        .from_collection([7])
        .try_partition_custom_to(
            3,
            |value| Ok::<i32, String>(*value),
            |_, _| Err::<usize, _>("partitioner failed"),
        )
        .unwrap()
        .collect();
    let partitioner_error = partitioner_environment.execute().unwrap_err();

    assert!(matches!(
        partitioner_error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        } if message == "partitioner failed"
    ));
}

#[test]
fn keyed_try_custom_partition_reports_partitioner_error_with_record_index() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([('a', 7)])
        .key_by(|(key, _)| *key)
        .try_partition_custom_to(3, |_, _| Err::<usize, _>("keyed partitioner failed"))
        .unwrap()
        .map(|(_, value)| *value)
        .collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        } if message == "keyed partitioner failed"
    ));
}

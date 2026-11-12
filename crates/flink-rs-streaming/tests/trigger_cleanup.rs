// SPDX-License-Identifier: MIT OR Apache-2.0
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_rs_streaming::{
    AggregateFunction, DataStream, EventTimeSessionWindows, EventTimeWindowAssigner,
    ExecutionEnvironment, ExecutionError, GlobalWindows, PollingSource, PollingSourcePoll,
    ProcessingTimeSessionWindows, ProcessingTimeWindowAssigner, StreamElement, StreamRecord,
    TimeWindow, TriggerContext, TriggerResult, TumblingEventTimeWindows,
    TumblingProcessingTimeWindows, Watermark, Window, WindowAssigner, WindowError, WindowStagger,
    WindowTimeDomain, WindowTrigger, WindowedStream,
};

type Value = (char, i32);

#[derive(Clone, Debug, Eq, PartialEq)]
struct Snapshot {
    key: char,
    window_end: i64,
    visits: usize,
    sticky: usize,
    removed: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Firing {
    domain: WindowTimeDomain,
    timestamp: i64,
    snapshot: Snapshot,
}

#[derive(Clone)]
struct Probe {
    timer_domain: WindowTimeDomain,
    offsets: Vec<i64>,
    register_in_clear: bool,
    cancel_in_clear: bool,
    remove_named: bool,
    remove_all: bool,
    purge_on_first: bool,
    drive_terminal_cleanup: bool,
    add_visits_in_clear: usize,
    fire_on_visit: Option<usize>,
    fire_on_sticky: Option<usize>,
    elements: Arc<Mutex<Vec<Snapshot>>>,
    firings: Arc<Mutex<Vec<Firing>>>,
    clears: Arc<Mutex<Vec<Snapshot>>>,
}

impl Probe {
    fn new(timer_domain: WindowTimeDomain) -> Self {
        Self {
            timer_domain,
            offsets: vec![3],
            register_in_clear: false,
            cancel_in_clear: false,
            remove_named: false,
            remove_all: false,
            purge_on_first: false,
            drive_terminal_cleanup: false,
            add_visits_in_clear: 0,
            fire_on_visit: None,
            fire_on_sticky: None,
            elements: Arc::default(),
            firings: Arc::default(),
            clears: Arc::default(),
        }
    }

    fn snapshot<W: Window>(context: &mut TriggerContext<'_, W>) -> Result<Snapshot, String> {
        Ok(Snapshot {
            window_end: context.window_ref().max_timestamp(),
            key: *context
                .state::<char>("key")
                .map_err(|error| error.to_string())?,
            visits: *context
                .state::<usize>("visits")
                .map_err(|error| error.to_string())?,
            sticky: *context
                .state::<usize>("sticky")
                .map_err(|error| error.to_string())?,
            removed: *context
                .state::<u64>("removed")
                .map_err(|error| error.to_string())?,
        })
    }

    fn register<W: Window>(&self, window: &W, context: &mut TriggerContext<'_, W>) {
        for offset in &self.offsets {
            let timestamp = window.max_timestamp().saturating_add(*offset);
            match self.timer_domain {
                WindowTimeDomain::EventTime => context.register_event_time_timer(timestamp),
                WindowTimeDomain::ProcessingTime => {
                    context.register_processing_time_timer(timestamp)
                }
                WindowTimeDomain::Global => unreachable!(),
            }
        }
    }

    fn fire<W: Window>(
        &self,
        domain: WindowTimeDomain,
        timestamp: i64,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        let snapshot = Self::snapshot(context)?;
        let is_user_timer = domain == self.timer_domain
            && self
                .offsets
                .iter()
                .any(|offset| snapshot.window_end.saturating_add(*offset) == timestamp);
        self.firings.lock().unwrap().push(Firing {
            domain,
            timestamp,
            snapshot,
        });
        Ok(if is_user_timer {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }
}

impl<W: Window> WindowTrigger<Value, W> for Probe {
    fn on_element(
        &self,
        value: &Value,
        _timestamp: Option<i64>,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        *context
            .state::<char>("key")
            .map_err(|error| error.to_string())? = value.0;
        *context
            .state::<usize>("visits")
            .map_err(|error| error.to_string())? += 1;
        *context
            .state::<usize>("sticky")
            .map_err(|error| error.to_string())? += 1;
        *context
            .state::<u64>("removed")
            .map_err(|error| error.to_string())? = 42;
        let snapshot = Self::snapshot(context)?;
        let should_fire = self.fire_on_visit == Some(snapshot.visits)
            || self.fire_on_sticky == Some(snapshot.sticky);
        let should_purge = self.purge_on_first && snapshot.visits == 1;
        self.elements.lock().unwrap().push(snapshot);
        if !self.register_in_clear {
            self.register(&window, context);
        }
        if self.drive_terminal_cleanup {
            context.register_processing_time_timer(1);
            context.register_processing_time_timer(i64::MAX);
        }
        Ok(if should_fire {
            TriggerResult::Fire
        } else if should_purge {
            TriggerResult::Purge
        } else {
            TriggerResult::Continue
        })
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(&self, _window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context
            .merge_state::<usize, _>("visits", |left, right| left + right)
            .map_err(|error| error.to_string())
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        self.fire(WindowTimeDomain::EventTime, timestamp, context)
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        self.fire(WindowTimeDomain::ProcessingTime, timestamp, context)
    }

    fn clear(&self, window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        self.clears.lock().unwrap().push(Self::snapshot(context)?);
        if self.add_visits_in_clear != 0 {
            *context
                .state::<usize>("visits")
                .map_err(|error| error.to_string())? += self.add_visits_in_clear;
        }
        if self.remove_named {
            context.remove_state::<u64>("removed");
        }
        if self.remove_all {
            context.remove_state::<char>("key");
            context.remove_state::<usize>("visits");
            context.remove_state::<usize>("sticky");
            context.remove_state::<u64>("removed");
        }
        if self.cancel_in_clear {
            for offset in &self.offsets {
                let timestamp = window.max_timestamp().saturating_add(*offset);
                match self.timer_domain {
                    WindowTimeDomain::EventTime => context.delete_event_time_timer(timestamp),
                    WindowTimeDomain::ProcessingTime => {
                        context.delete_processing_time_timer(timestamp)
                    }
                    WindowTimeDomain::Global => unreachable!(),
                }
            }
        }
        if self.register_in_clear {
            self.register(&window, context);
        }
        Ok(())
    }
}

#[derive(Clone)]
enum Step {
    Event(i64, StreamElement<Value>),
    Wait(i64, Duration),
}

struct Source {
    steps: VecDeque<Step>,
    clock: Arc<AtomicI64>,
}

impl PollingSource<Value> for Source {
    fn poll_next(
        &mut self,
        max_wait: Option<Duration>,
    ) -> Result<PollingSourcePoll<Value>, String> {
        Ok(match self.steps.pop_front() {
            Some(Step::Event(time, event)) => {
                self.clock.store(time, Ordering::Relaxed);
                PollingSourcePoll::Event(event)
            }
            Some(Step::Wait(time, expected_wait)) => {
                assert_eq!(max_wait, Some(expected_wait));
                self.clock.store(time, Ordering::Relaxed);
                PollingSourcePoll::Pending
            }
            None => PollingSourcePoll::Finished,
        })
    }
}

#[derive(Clone, Copy)]
enum Windows {
    Tumbling(WindowTimeDomain, i64),
    Sessions(WindowTimeDomain, u64),
    Global,
    Controlled(WindowTimeDomain, MergePolicy),
}

#[derive(Clone, Copy)]
enum MergePolicy {
    ReuseTarget,
    ReviveSource,
    ReviveTarget,
}

struct ControlledWindows {
    policy: MergePolicy,
}

impl ControlledWindows {
    fn assign(&self, value: &Value) -> Result<Vec<TimeWindow>, WindowError> {
        let (start, end) = match self.policy {
            MergePolicy::ReuseTarget => match value.1 {
                1 => (0, 30),
                2 => (40, 50),
                3 => (30, 40),
                _ => unreachable!(),
            },
            MergePolicy::ReviveSource => match value.1 {
                1 | 3 => (0, 10),
                2 => (6, 16),
                _ => unreachable!(),
            },
            MergePolicy::ReviveTarget => match value.1 {
                1 => (0, 30),
                2 => (20, 60),
                3 => (70, 80),
                4 => (60, 70),
                _ => unreachable!(),
            },
        };
        Ok(vec![TimeWindow::new(start, end)?])
    }

    fn merge(&self, candidate: TimeWindow, existing: TimeWindow) -> Option<TimeWindow> {
        if matches!(self.policy, MergePolicy::ReuseTarget) {
            // The third assignment merges both old panes into the first one's
            // existing identity. The first two assignments remain separate.
            match (
                candidate.start(),
                candidate.end(),
                existing.start(),
                existing.end(),
            ) {
                (30, 40, 0, 30) => Some(existing),
                (0, 30, 40, 50) => Some(candidate),
                _ => None,
            }
        } else if matches!(self.policy, MergePolicy::ReviveTarget) {
            match (
                candidate.start(),
                candidate.end(),
                existing.start(),
                existing.end(),
            ) {
                (20, 60, 0, 30) => Some(candidate.cover(existing)),
                (60, 70, 0, 60) | (0, 30, 70, 80) => Some(TimeWindow::new(0, 30).unwrap()),
                _ => None,
            }
        } else {
            Some(candidate.cover(existing))
        }
    }
}

impl EventTimeWindowAssigner<Value> for ControlledWindows {
    fn assign_windows(
        &self,
        value: &Value,
        _timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign(value)
    }
    fn is_merging(&self) -> bool {
        true
    }
    fn merge_window(&self, candidate: TimeWindow, existing: TimeWindow) -> Option<TimeWindow> {
        self.merge(candidate, existing)
    }
}

impl WindowAssigner<Value> for ControlledWindows {
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }
    fn is_merging(&self) -> bool {
        true
    }
    fn assign_windows_at(
        &self,
        value: &Value,
        _timestamp: Option<i64>,
        _current_time: i64,
        _stagger_time: i64,
        _stagger: WindowStagger,
        _random: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign(value)
    }
    fn merge_window(&self, candidate: TimeWindow, existing: TimeWindow) -> Option<TimeWindow> {
        self.merge(candidate, existing)
    }
}

impl ProcessingTimeWindowAssigner<Value> for ControlledWindows {}

fn reduce<A, W: Window>(
    window: WindowedStream<char, Value, A, W>,
    probe: Probe,
) -> DataStream<Value> {
    window
        .trigger(probe)
        .unwrap()
        .reduce(|left, right| (left.0, left.1 + right.1))
}

struct Observation {
    output: Vec<StreamRecord<Value>>,
    elements: Vec<Snapshot>,
    firings: Vec<Firing>,
    clears: Vec<Snapshot>,
}

fn run(probe: Probe, windows: Windows, steps: Vec<Step>) -> Result<Observation, ExecutionError> {
    let clock = Arc::new(AtomicI64::new(0));
    let sampled_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        sampled_clock.load(Ordering::Relaxed)
    });
    let keyed = environment
        .from_polling_source(move || Source {
            steps: steps.clone().into(),
            clock: Arc::clone(&clock),
        })
        .key_by(|value| value.0);
    let output = match windows {
        Windows::Tumbling(WindowTimeDomain::EventTime, size) => reduce(
            keyed.window(TumblingEventTimeWindows::new(size, 0).unwrap()),
            probe.clone(),
        ),
        Windows::Tumbling(WindowTimeDomain::ProcessingTime, size) => reduce(
            keyed.processing_time_window(TumblingProcessingTimeWindows::new(size, 0).unwrap()),
            probe.clone(),
        ),
        Windows::Sessions(WindowTimeDomain::EventTime, gap) => reduce(
            keyed.window(EventTimeSessionWindows::with_gap(Duration::from_millis(gap)).unwrap()),
            probe.clone(),
        ),
        Windows::Sessions(WindowTimeDomain::ProcessingTime, gap) => reduce(
            keyed.processing_time_window(
                ProcessingTimeSessionWindows::with_gap(Duration::from_millis(gap)).unwrap(),
            ),
            probe.clone(),
        ),
        Windows::Global => reduce(keyed.window(GlobalWindows::new()), probe.clone()),
        Windows::Controlled(WindowTimeDomain::EventTime, policy) => {
            reduce(keyed.window(ControlledWindows { policy }), probe.clone())
        }
        Windows::Controlled(WindowTimeDomain::ProcessingTime, policy) => reduce(
            keyed.processing_time_window(ControlledWindows { policy }),
            probe.clone(),
        ),
        _ => unreachable!(),
    }
    .collect_records();
    environment.execute()?;
    Ok(Observation {
        output: output.values().unwrap(),
        elements: probe.elements.lock().unwrap().clone(),
        firings: probe.firings.lock().unwrap().clone(),
        clears: probe.clears.lock().unwrap().clone(),
    })
}

fn record(clock: i64, key: char, value: i32, timestamp: i64) -> Step {
    Step::Event(
        clock,
        StreamElement::Record(StreamRecord::with_timestamp((key, value), timestamp)),
    )
}

fn watermark(clock: i64, timestamp: i64) -> Step {
    Step::Event(clock, StreamElement::Watermark(Watermark::new(timestamp)))
}

#[test]
fn cleanup_keeps_later_timers_in_both_time_domains_when_clear_leaves_them() {
    for window_domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for timer_domain in [
            WindowTimeDomain::EventTime,
            WindowTimeDomain::ProcessingTime,
        ] {
            let observed = run(
                Probe::new(timer_domain),
                Windows::Tumbling(window_domain, 10),
                vec![record(0, 'a', 7, 1), watermark(9, 9), watermark(12, 12)],
            )
            .unwrap();
            assert_eq!(
                observed
                    .firings
                    .iter()
                    .map(|firing| (firing.domain, firing.timestamp))
                    .collect::<Vec<_>>(),
                vec![(window_domain, 9), (timer_domain, 12)]
            );
            assert_eq!(observed.firings[1].snapshot.visits, 1);
            assert_eq!(observed.firings[1].snapshot.removed, 42);
            assert!(
                observed.output.is_empty(),
                "cleaned-up contents must stay empty"
            );
            assert_eq!(observed.clears.len(), 1);
        }
    }
}

#[test]
fn cleanup_removes_only_the_named_state_selected_by_the_trigger() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut probe = Probe::new(domain);
        probe.remove_named = true;
        let observed = run(
            probe,
            Windows::Tumbling(domain, 10),
            vec![record(0, 'a', 7, 1), watermark(9, 9), watermark(12, 12)],
        )
        .unwrap();
        assert_eq!(observed.firings.len(), 2);
        assert_eq!(observed.firings[1].snapshot.visits, 1);
        assert_eq!(observed.firings[1].snapshot.removed, 0);
        assert!(observed.output.is_empty());
    }
}

#[test]
fn clear_can_register_a_later_timer_after_window_contents_are_removed() {
    for window_domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for timer_domain in [
            WindowTimeDomain::EventTime,
            WindowTimeDomain::ProcessingTime,
        ] {
            let mut probe = Probe::new(timer_domain);
            probe.register_in_clear = true;
            let observed = run(
                probe,
                Windows::Tumbling(window_domain, 10),
                vec![record(0, 'a', 7, 1), watermark(9, 9), watermark(12, 12)],
            )
            .unwrap();
            assert_eq!(
                observed
                    .firings
                    .iter()
                    .map(|firing| firing.timestamp)
                    .collect::<Vec<_>>(),
                vec![9, 12]
            );
            assert_eq!(observed.firings[1].snapshot.visits, 1);
            assert!(observed.output.is_empty());
        }
    }
}

#[test]
fn clear_can_cancel_a_later_timer_explicitly() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut probe = Probe::new(domain);
        probe.cancel_in_clear = true;
        let observed = run(
            probe,
            Windows::Tumbling(domain, 10),
            vec![record(0, 'a', 7, 1), watermark(9, 9), watermark(12, 12)],
        )
        .unwrap();
        assert_eq!(
            observed
                .firings
                .iter()
                .map(|firing| firing.timestamp)
                .collect::<Vec<_>>(),
            vec![9]
        );
        assert!(observed.output.is_empty());
    }
}

#[test]
fn recreated_processing_time_windows_keep_trigger_state_but_start_with_empty_contents() {
    for windows in [
        Windows::Tumbling(WindowTimeDomain::ProcessingTime, 1),
        Windows::Sessions(WindowTimeDomain::ProcessingTime, 1),
    ] {
        let mut probe = Probe::new(WindowTimeDomain::ProcessingTime);
        probe.offsets.clear();
        probe.fire_on_visit = Some(2);
        let observed = run(
            probe,
            windows,
            vec![record(0, 'a', 7, 1), record(0, 'a', 11, 2)],
        )
        .unwrap();
        assert_eq!(
            observed
                .elements
                .iter()
                .map(|element| element.visits)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            observed.output,
            vec![StreamRecord::with_timestamp(('a', 11), 0)]
        );
        assert_eq!(observed.clears.len(), 2);
    }
}

#[test]
fn retained_processing_timers_keep_the_polling_wait_after_event_time_cleanup() {
    let observed = run(
        Probe::new(WindowTimeDomain::ProcessingTime),
        Windows::Tumbling(WindowTimeDomain::EventTime, 10),
        vec![
            record(0, 'a', 7, 1),
            watermark(9, 9),
            Step::Wait(12, Duration::from_millis(3)),
        ],
    )
    .unwrap();
    assert_eq!(
        observed
            .firings
            .iter()
            .map(|firing| firing.timestamp)
            .collect::<Vec<_>>(),
        vec![9, 12]
    );
    assert_eq!(observed.firings[1].snapshot.visits, 1);
    assert!(observed.output.is_empty());
}

#[test]
fn clear_can_register_an_already_due_timer_in_either_time_domain() {
    for window_domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for timer_domain in [
            WindowTimeDomain::EventTime,
            WindowTimeDomain::ProcessingTime,
        ] {
            let mut probe = Probe::new(timer_domain);
            probe.register_in_clear = true;
            probe.offsets = vec![-1];
            let observed = run(
                probe,
                Windows::Tumbling(window_domain, 10),
                vec![record(0, 'a', 7, 1), watermark(9, 9)],
            )
            .unwrap();
            assert_eq!(
                observed
                    .firings
                    .iter()
                    .map(|firing| (firing.domain, firing.timestamp))
                    .collect::<Vec<_>>(),
                vec![(window_domain, 9), (timer_domain, 8)]
            );
            assert!(observed.output.is_empty());
        }
    }
}

#[test]
fn retired_sessions_consume_leftover_timers_without_calling_the_trigger() {
    for window_domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for timer_domain in [
            WindowTimeDomain::EventTime,
            WindowTimeDomain::ProcessingTime,
        ] {
            for register_in_clear in [false, true] {
                let mut probe = Probe::new(timer_domain);
                probe.register_in_clear = register_in_clear;
                let last = if timer_domain == WindowTimeDomain::ProcessingTime {
                    Step::Wait(12, Duration::from_millis(3))
                } else {
                    watermark(12, 12)
                };
                let observed = run(
                    probe,
                    Windows::Sessions(window_domain, 10),
                    vec![record(0, 'a', 7, 0), watermark(9, 9), last],
                )
                .unwrap();
                assert_eq!(
                    observed
                        .firings
                        .iter()
                        .map(|firing| (firing.domain, firing.timestamp))
                        .collect::<Vec<_>>(),
                    vec![(window_domain, 9)]
                );
                assert_eq!(observed.clears.len(), 1);
                assert!(observed.output.is_empty());
            }
        }
    }
}

#[test]
fn merge_source_timers_keep_their_original_namespace_and_are_ignored_after_retirement() {
    for window_domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for timer_domain in [
            WindowTimeDomain::EventTime,
            WindowTimeDomain::ProcessingTime,
        ] {
            let observed = run(
                Probe::new(timer_domain),
                Windows::Sessions(window_domain, 10),
                vec![
                    record(0, 'a', 7, 0),
                    record(6, 'a', 11, 6),
                    watermark(12, 12),
                    watermark(15, 15),
                    watermark(18, 18),
                ],
            )
            .unwrap();
            assert_eq!(
                observed
                    .elements
                    .iter()
                    .map(|element| (element.visits, element.sticky))
                    .collect::<Vec<_>>(),
                vec![(1, 1), (2, 1)]
            );
            assert_eq!(
                observed
                    .firings
                    .iter()
                    .map(|firing| firing.timestamp)
                    .collect::<Vec<_>>(),
                vec![15]
            );
            assert_eq!(
                observed
                    .clears
                    .iter()
                    .map(|clear| clear.window_end)
                    .collect::<Vec<_>>(),
                vec![9, 15]
            );
            assert!(observed.output.is_empty());
        }
    }
}

#[test]
fn merge_deletes_old_cleanup_registration_without_erasing_source_named_state() {
    let mut probe = Probe::new(WindowTimeDomain::ProcessingTime);
    probe.offsets.clear();
    let observed = run(
        probe,
        Windows::Sessions(WindowTimeDomain::ProcessingTime, 10),
        vec![
            record(0, 'a', 7, 0),
            record(6, 'a', 11, 6),
            Step::Wait(15, Duration::from_millis(9)),
        ],
    )
    .unwrap();
    assert_eq!(
        observed
            .firings
            .iter()
            .map(|firing| firing.timestamp)
            .collect::<Vec<_>>(),
        vec![15]
    );
    assert_eq!(observed.clears.len(), 2);
}

#[test]
fn merging_into_an_existing_target_clears_all_retired_active_namespaces() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for remove_all in [false, true] {
            let mut probe = Probe::new(domain);
            probe.offsets.clear();
            probe.fire_on_sticky = Some(2);
            probe.remove_all = remove_all;
            let observed = run(
                probe,
                Windows::Controlled(domain, MergePolicy::ReuseTarget),
                vec![
                    record(0, 'a', 1, 1),
                    record(0, 'a', 2, 2),
                    record(0, 'a', 3, 3),
                    watermark(29, 29),
                ],
            )
            .unwrap();
            let (visits, sticky) = if remove_all { (1, 1) } else { (3, 2) };
            assert_eq!(
                observed
                    .elements
                    .iter()
                    .map(|element| (element.window_end, element.visits, element.sticky))
                    .collect::<Vec<_>>(),
                vec![(29, 1, 1), (49, 1, 1), (29, visits, sticky)]
            );
            assert_eq!(
                observed
                    .clears
                    .iter()
                    .map(|clear| clear.window_end)
                    .collect::<Vec<_>>(),
                vec![29, 49, 29]
            );
            let expected = if remove_all {
                Vec::new()
            } else {
                vec![StreamRecord::with_timestamp(('a', 6), 29)]
            };
            assert_eq!(observed.output, expected);
        }
    }
}

#[test]
fn a_recreated_merge_source_retains_state_that_was_not_explicitly_merged_or_cleared() {
    let mut probe = Probe::new(WindowTimeDomain::ProcessingTime);
    probe.offsets.clear();
    probe.fire_on_sticky = Some(2);
    let observed = run(
        probe,
        Windows::Controlled(WindowTimeDomain::ProcessingTime, MergePolicy::ReviveSource),
        vec![
            record(0, 'a', 1, 1),
            record(6, 'a', 2, 2),
            watermark(20, 20),
            record(20, 'a', 3, 3),
        ],
    )
    .unwrap();
    assert_eq!(
        observed
            .elements
            .iter()
            .map(|element| (element.window_end, element.visits, element.sticky))
            .collect::<Vec<_>>(),
        vec![(9, 1, 1), (15, 2, 1), (9, 1, 2)]
    );
    assert_eq!(
        observed.output,
        vec![StreamRecord::with_timestamp(('a', 3), 9)]
    );
    assert_eq!(
        observed
            .clears
            .iter()
            .map(|clear| clear.window_end)
            .collect::<Vec<_>>(),
        vec![9, 15, 9]
    );
}

#[test]
fn purging_a_session_keeps_it_active_for_later_merging() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut probe = Probe::new(domain);
        probe.offsets.clear();
        probe.purge_on_first = true;
        probe.fire_on_visit = Some(2);
        let observed = run(
            probe,
            Windows::Sessions(domain, 10),
            vec![
                record(0, 'a', 7, 0),
                record(6, 'a', 11, 6),
                watermark(15, 15),
            ],
        )
        .unwrap();
        assert_eq!(
            observed
                .elements
                .iter()
                .map(|element| element.visits)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            observed.output,
            vec![StreamRecord::with_timestamp(('a', 11), 15)]
        );
    }
}

#[test]
fn retained_trigger_state_is_isolated_by_key_and_window_identity() {
    let mut probe = Probe::new(WindowTimeDomain::ProcessingTime);
    probe.offsets.clear();
    probe.fire_on_visit = Some(2);
    let observed = run(
        probe,
        Windows::Tumbling(WindowTimeDomain::ProcessingTime, 1),
        vec![
            record(0, 'a', 7, 1),
            record(0, 'b', 11, 1),
            record(1, 'a', 13, 1),
            record(1, 'a', 17, 1),
        ],
    )
    .unwrap();
    assert_eq!(
        observed
            .elements
            .iter()
            .map(|element| (element.key, element.window_end, element.visits))
            .collect::<Vec<_>>(),
        vec![('a', 0, 1), ('b', 0, 1), ('a', 1, 1), ('a', 1, 2)]
    );
    assert_eq!(
        observed.output,
        vec![StreamRecord::with_timestamp(('a', 17), 1)]
    );
}

#[test]
fn explicit_state_removal_resets_a_recreated_processing_window() {
    for windows in [
        Windows::Tumbling(WindowTimeDomain::ProcessingTime, 1),
        Windows::Sessions(WindowTimeDomain::ProcessingTime, 1),
    ] {
        let mut probe = Probe::new(WindowTimeDomain::ProcessingTime);
        probe.offsets.clear();
        probe.remove_all = true;
        probe.fire_on_visit = Some(2);
        let observed = run(
            probe,
            windows,
            vec![record(0, 'a', 7, 1), record(0, 'a', 11, 2)],
        )
        .unwrap();
        assert_eq!(
            observed
                .elements
                .iter()
                .map(|element| element.visits)
                .collect::<Vec<_>>(),
            vec![1, 1]
        );
        assert!(observed.output.is_empty());
    }
}

#[test]
fn global_processing_cleanup_keeps_an_undeleted_event_time_timer_at_max() {
    let mut probe = Probe::new(WindowTimeDomain::EventTime);
    probe.offsets = vec![0];
    probe.drive_terminal_cleanup = true;
    let observed = run(
        probe,
        Windows::Global,
        vec![record(0, 'a', 7, 1), watermark(i64::MAX, i64::MAX)],
    )
    .unwrap();
    assert_eq!(
        observed
            .firings
            .iter()
            .map(|firing| (firing.domain, firing.timestamp))
            .collect::<Vec<_>>(),
        vec![
            (WindowTimeDomain::ProcessingTime, 1),
            (WindowTimeDomain::ProcessingTime, i64::MAX),
            (WindowTimeDomain::EventTime, i64::MAX)
        ]
    );
    assert_eq!(observed.firings[2].snapshot.visits, 1);
    assert_eq!(observed.clears.len(), 1);
    assert!(observed.output.is_empty());
}

#[test]
fn bounded_recreated_processing_windows_retain_only_the_trigger_namespace() {
    for session in [false, true] {
        let environment = ExecutionEnvironment::with_processing_time_provider(|| 0);
        let mut probe = Probe::new(WindowTimeDomain::ProcessingTime);
        probe.offsets.clear();
        probe.fire_on_visit = Some(2);
        let keyed = environment
            .from_records([
                StreamRecord::with_timestamp(('a', 7), 1),
                StreamRecord::with_timestamp(('a', 11), 2),
            ])
            .key_by(|value| value.0);
        let output = if session {
            reduce(
                keyed.processing_time_window(
                    ProcessingTimeSessionWindows::with_gap(Duration::from_millis(1)).unwrap(),
                ),
                probe.clone(),
            )
        } else {
            reduce(
                keyed.processing_time_window(TumblingProcessingTimeWindows::new(1, 0).unwrap()),
                probe.clone(),
            )
        }
        .collect_records();
        environment.execute().unwrap();
        assert_eq!(
            probe
                .elements
                .lock()
                .unwrap()
                .iter()
                .map(|element| element.visits)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(
            output.values().unwrap(),
            vec![StreamRecord::with_timestamp(('a', 11), 0)]
        );
        assert_eq!(probe.clears.lock().unwrap().len(), 2);
    }
}

#[test]
fn a_real_merge_reuses_an_inactive_target_namespace_exactly_once() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut probe = Probe::new(domain);
        probe.offsets.clear();
        probe.add_visits_in_clear = 10;
        probe.fire_on_sticky = Some(2);
        let observed = run(
            probe,
            Windows::Controlled(domain, MergePolicy::ReviveTarget),
            vec![
                record(0, 'a', 1, 1),
                record(0, 'a', 2, 2),
                record(0, 'a', 3, 3),
                record(0, 'a', 4, 4),
                watermark(29, 29),
            ],
        )
        .unwrap();
        assert_eq!(
            observed
                .elements
                .iter()
                .map(|element| (element.window_end, element.visits, element.sticky))
                .collect::<Vec<_>>(),
            vec![(29, 1, 1), (59, 2, 1), (79, 1, 1), (29, 14, 2)]
        );
        assert_eq!(
            observed
                .clears
                .iter()
                .map(|clear| clear.window_end)
                .collect::<Vec<_>>(),
            vec![29, 59, 79, 29]
        );
        assert_eq!(
            observed.output,
            vec![StreamRecord::with_timestamp(('a', 10), 29)]
        );
    }
}

struct DroppedContents(Arc<AtomicUsize>);

impl Drop for DroppedContents {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

struct DropAggregate(Arc<AtomicUsize>);

impl AggregateFunction<i32, DroppedContents, i32> for DropAggregate {
    fn create_accumulator(&self) -> DroppedContents {
        DroppedContents(Arc::clone(&self.0))
    }
    fn add(&self, _value: &i32, accumulator: DroppedContents) -> DroppedContents {
        accumulator
    }
    fn get_result(&self, _accumulator: &DroppedContents) -> i32 {
        0
    }
    fn merge(&self, left: DroppedContents, _right: DroppedContents) -> DroppedContents {
        left
    }
}

struct CheckContentsDropped {
    drops: Arc<AtomicUsize>,
    fail_clear: bool,
}

impl<W: Window> WindowTrigger<i32, W> for CheckContentsDropped {
    fn on_element(
        &self,
        _value: &i32,
        _timestamp: Option<i64>,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }
    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }
    fn clear(&self, _window: W, _context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        assert_eq!(
            self.drops.load(Ordering::Relaxed),
            1,
            "contents must be dropped before clear"
        );
        if self.fail_clear {
            Err("cleanup failed".to_owned())
        } else {
            Ok(())
        }
    }
}

#[test]
fn cleanup_drops_accumulator_contents_before_calling_clear_even_when_clear_fails() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for fail_clear in [false, true] {
            let environment = ExecutionEnvironment::with_processing_time_provider(|| 9);
            let drops = Arc::new(AtomicUsize::new(0));
            let trigger = CheckContentsDropped {
                drops: Arc::clone(&drops),
                fail_clear,
            };
            let keyed = environment
                .from_records([StreamRecord::with_timestamp(7, 1)])
                .key_by(|_| ());
            let aggregate = DropAggregate(Arc::clone(&drops));
            let output = if domain == WindowTimeDomain::EventTime {
                keyed
                    .window(TumblingEventTimeWindows::new(10, 0).unwrap())
                    .trigger(trigger)
                    .unwrap()
                    .aggregate(aggregate)
            } else {
                keyed
                    .processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap())
                    .trigger(trigger)
                    .unwrap()
                    .aggregate(aggregate)
            }
            .collect();
            let result = environment.execute();
            if fail_clear {
                assert!(
                    matches!(result, Err(ExecutionError::OperatorFailed { record_index: None, message, .. }) if message == "cleanup failed")
                );
            } else {
                result.unwrap();
                assert!(output.values().unwrap().is_empty());
            }
            assert_eq!(drops.load(Ordering::Relaxed), 1);
        }
    }
}

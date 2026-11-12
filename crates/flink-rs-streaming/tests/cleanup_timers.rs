// SPDX-License-Identifier: MIT OR Apache-2.0
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_rs_streaming::{
    DataStream, EventTimeSessionWindows, EventTimeWindowAssigner, ExecutionEnvironment,
    ExecutionError, PollingSource, PollingSourcePoll, ProcessingTimeSessionWindows,
    ProcessingTimeWindowAssigner, StreamElement, StreamRecord, TimeWindow, TriggerContext,
    TriggerResult, TumblingEventTimeWindows, TumblingProcessingTimeWindows, Watermark,
    WindowAssigner, WindowError, WindowStagger, WindowTimeDomain, WindowTrigger, WindowedStream,
};

type Value = (char, i32);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Cancellation {
    FromElement,
    FromTimer,
    AndRegisterAgain,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Firing {
    key: char,
    window: TimeWindow,
    domain: WindowTimeDomain,
    timestamp: i64,
    current_time: i64,
}

#[derive(Clone)]
struct Probe {
    domain: WindowTimeDomain,
    cancel_domain: WindowTimeDomain,
    cancellation: Cancellation,
    explicit_cleanup: bool,
    lateness: Duration,
    only_cancel_key: Option<char>,
    only_cancel_start: Option<i64>,
    firings: Arc<Mutex<Vec<Firing>>>,
    clears: Arc<Mutex<Vec<(char, TimeWindow)>>>,
}

impl Probe {
    fn new(domain: WindowTimeDomain) -> Self {
        Self {
            domain,
            cancel_domain: domain,
            cancellation: Cancellation::FromTimer,
            explicit_cleanup: false,
            lateness: Duration::ZERO,
            only_cancel_key: None,
            only_cancel_start: None,
            firings: Arc::default(),
            clears: Arc::default(),
        }
    }

    fn cleanup_time(&self, window: TimeWindow) -> i64 {
        if self.domain == WindowTimeDomain::EventTime {
            window
                .max_timestamp()
                .saturating_add(i64::try_from(self.lateness.as_millis()).unwrap())
        } else {
            window.max_timestamp()
        }
    }

    fn register(context: &mut TriggerContext<'_>, domain: WindowTimeDomain, timestamp: i64) {
        match domain {
            WindowTimeDomain::EventTime => context.register_event_time_timer(timestamp),
            WindowTimeDomain::ProcessingTime => context.register_processing_time_timer(timestamp),
            WindowTimeDomain::Global => unreachable!("these probes use time windows"),
        }
    }

    fn delete(context: &mut TriggerContext<'_>, domain: WindowTimeDomain, timestamp: i64) {
        match domain {
            WindowTimeDomain::EventTime => context.delete_event_time_timer(timestamp),
            WindowTimeDomain::ProcessingTime => context.delete_processing_time_timer(timestamp),
            WindowTimeDomain::Global => unreachable!("these probes use time windows"),
        }
    }

    fn fire(
        &self,
        domain: WindowTimeDomain,
        timestamp: i64,
        window: TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let key = *context
            .state::<char>("key")
            .map_err(|error| error.to_string())?;
        let current_time = match domain {
            WindowTimeDomain::EventTime => context.current_watermark(),
            WindowTimeDomain::ProcessingTime => context.current_processing_time(),
            WindowTimeDomain::Global => unreachable!("these probes use time windows"),
        };
        self.firings.lock().unwrap().push(Firing {
            key,
            window,
            domain,
            timestamp,
            current_time,
        });
        if domain == self.cancel_domain
            && timestamp == window.max_timestamp() - 4
            && self.only_cancel_key.is_none_or(|expected| expected == key)
            && self
                .only_cancel_start
                .is_none_or(|expected| expected == window.start())
        {
            Self::delete(context, self.domain, self.cleanup_time(window));
        }
        if self.cancellation == Cancellation::AndRegisterAgain
            && domain == self.domain
            && timestamp == self.cleanup_time(window) + 1
        {
            Self::register(context, self.domain, self.cleanup_time(window));
        }
        Ok(
            if domain == self.domain && timestamp == self.cleanup_time(window) {
                TriggerResult::Fire
            } else {
                TriggerResult::Continue
            },
        )
    }
}

impl WindowTrigger<Value> for Probe {
    fn on_element(
        &self,
        value: &Value,
        _timestamp: Option<i64>,
        window: TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        *context
            .state::<char>("key")
            .map_err(|error| error.to_string())? = value.0;
        let count = context
            .state::<usize>("count")
            .map_err(|error| error.to_string())?;
        *count += 1;
        let first = *count == 1;
        if first && self.cancellation != Cancellation::FromElement {
            Self::register(context, self.cancel_domain, window.max_timestamp() - 4);
        }
        if first && self.cancellation == Cancellation::AndRegisterAgain {
            Self::register(context, self.domain, self.cleanup_time(window) + 1);
        }
        if self.explicit_cleanup {
            Self::register(context, self.domain, self.cleanup_time(window));
        }
        if self.cancellation == Cancellation::FromElement {
            Self::delete(context, self.domain, self.cleanup_time(window));
        }
        Ok(TriggerResult::Continue)
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(
        &self,
        _window: TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        context
            .merge_state::<usize, _>("count", |left, right| left + right)
            .map_err(|error| error.to_string())
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        self.fire(WindowTimeDomain::EventTime, timestamp, window, context)
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        window: TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        self.fire(WindowTimeDomain::ProcessingTime, timestamp, window, context)
    }

    fn clear(&self, window: TimeWindow, context: &mut TriggerContext<'_>) -> Result<(), String> {
        let key = *context
            .state::<char>("key")
            .map_err(|error| error.to_string())?;
        self.clears.lock().unwrap().push((key, window));
        Ok(())
    }
}

#[derive(Clone)]
enum Step {
    Event(i64, StreamElement<Value>),
    Wait(i64),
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
            Some(Step::Wait(time)) => {
                max_wait.ok_or("a timer must provide a finite wait")?;
                self.clock.store(time, Ordering::Relaxed);
                PollingSourcePoll::Pending
            }
            None => PollingSourcePoll::Finished,
        })
    }
}

#[derive(Clone, Copy)]
enum Windows {
    Tumbling,
    Sessions,
    Twin,
}

struct TwinWindows;

fn twin_windows() -> Vec<TimeWindow> {
    vec![
        TimeWindow::new(-10, 10).unwrap(),
        TimeWindow::new(0, 10).unwrap(),
    ]
}

impl EventTimeWindowAssigner<Value> for TwinWindows {
    fn assign_windows(
        &self,
        _value: &Value,
        _timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        Ok(twin_windows())
    }
}

impl WindowAssigner<Value> for TwinWindows {
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }
    fn assign_windows_at(
        &self,
        _value: &Value,
        _timestamp: Option<i64>,
        _current_time: i64,
        _stagger_time: i64,
        _stagger: WindowStagger,
        _random: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        Ok(twin_windows())
    }
}

impl ProcessingTimeWindowAssigner<Value> for TwinWindows {}

fn reduce<A>(window: WindowedStream<char, Value, A>, probe: Probe) -> DataStream<Value> {
    window
        .allowed_lateness(probe.lateness)
        .unwrap()
        .trigger(probe)
        .unwrap()
        .reduce(|left, right| (left.0, left.1 + right.1))
}

struct Observation {
    output: Vec<StreamRecord<Value>>,
    firings: Vec<Firing>,
    clears: Vec<(char, TimeWindow)>,
}

fn run(probe: Probe, windows: Windows, steps: Vec<Step>) -> Result<Observation, ExecutionError> {
    let initial_time = match &steps[0] {
        Step::Event(time, _) | Step::Wait(time) => *time,
    };
    let clock = Arc::new(AtomicI64::new(initial_time));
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
    let output = match (probe.domain, windows) {
        (WindowTimeDomain::EventTime, Windows::Tumbling) => reduce(
            keyed.window(TumblingEventTimeWindows::new(10, 0).unwrap()),
            probe.clone(),
        ),
        (WindowTimeDomain::ProcessingTime, Windows::Tumbling) => reduce(
            keyed.processing_time_window(TumblingProcessingTimeWindows::new(10, 0).unwrap()),
            probe.clone(),
        ),
        (WindowTimeDomain::EventTime, Windows::Sessions) => reduce(
            keyed.window(EventTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap()),
            probe.clone(),
        ),
        (WindowTimeDomain::ProcessingTime, Windows::Sessions) => reduce(
            keyed.processing_time_window(
                ProcessingTimeSessionWindows::with_gap(Duration::from_millis(10)).unwrap(),
            ),
            probe.clone(),
        ),
        (WindowTimeDomain::EventTime, Windows::Twin) => {
            reduce(keyed.window(TwinWindows), probe.clone())
        }
        (WindowTimeDomain::ProcessingTime, Windows::Twin) => {
            reduce(keyed.processing_time_window(TwinWindows), probe.clone())
        }
        (WindowTimeDomain::Global, _) => unreachable!("these probes use time windows"),
    }
    .collect_records();
    environment.execute()?;
    Ok(Observation {
        output: output.values().unwrap(),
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
fn callback_cancels_cleanup_with_or_without_a_same_time_user_timer() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for explicit_cleanup in [false, true] {
            for start in [0, -10] {
                let mut probe = Probe::new(domain);
                probe.explicit_cleanup = explicit_cleanup;
                let observed = run(
                    probe,
                    Windows::Tumbling,
                    vec![
                        record(start, 'a', 7, start + 1),
                        watermark(start + 9, start + 9),
                    ],
                )
                .unwrap();
                assert_eq!(
                    observed
                        .firings
                        .iter()
                        .map(|firing| firing.timestamp)
                        .collect::<Vec<_>>(),
                    vec![start + 5],
                    "{domain:?}, explicit={explicit_cleanup}, start={start}"
                );
                assert!(observed.output.is_empty());
                assert!(observed.clears.is_empty());
            }
        }
    }
}

#[test]
fn deleting_cleanup_during_on_element_is_followed_by_framework_registration() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for explicit_cleanup in [false, true] {
            let mut probe = Probe::new(domain);
            probe.cancellation = Cancellation::FromElement;
            probe.explicit_cleanup = explicit_cleanup;
            let observed = run(
                probe,
                Windows::Tumbling,
                vec![record(0, 'a', 7, 1), record(6, 'a', 2, 2), watermark(9, 9)],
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
            assert_eq!(
                observed.output,
                vec![StreamRecord::with_timestamp(('a', 9), 9)]
            );
            assert_eq!(
                observed.clears,
                vec![('a', TimeWindow::new(0, 10).unwrap())]
            );
        }
    }
}

#[test]
fn accepted_record_restores_cleanup_after_callback_cancellation() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let steps = if domain == WindowTimeDomain::EventTime {
            vec![
                record(0, 'a', 7, 1),
                watermark(5, 5),
                record(6, 'a', 2, 2),
                watermark(9, 9),
            ]
        } else {
            vec![
                record(0, 'a', 7, 1),
                Step::Wait(5),
                record(6, 'a', 2, 2),
                Step::Wait(9),
            ]
        };
        let observed = run(Probe::new(domain), Windows::Tumbling, steps).unwrap();
        assert_eq!(
            observed
                .firings
                .iter()
                .map(|firing| firing.timestamp)
                .collect::<Vec<_>>(),
            vec![5, 9]
        );
        assert_eq!(
            observed.output,
            vec![StreamRecord::with_timestamp(('a', 9), 9)]
        );
        assert_eq!(observed.clears.len(), 1);
    }
}

#[test]
fn cleanup_cancellation_is_scoped_to_the_current_key() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut probe = Probe::new(domain);
        probe.only_cancel_key = Some('a');
        probe.explicit_cleanup = true;
        let observed = run(
            probe,
            Windows::Tumbling,
            vec![record(0, 'a', 7, 1), record(0, 'b', 11, 1), watermark(9, 9)],
        )
        .unwrap();
        assert_eq!(
            observed
                .firings
                .iter()
                .map(|firing| (firing.key, firing.timestamp))
                .collect::<Vec<_>>(),
            vec![('a', 5), ('b', 5), ('b', 9)]
        );
        assert_eq!(
            observed.output,
            vec![StreamRecord::with_timestamp(('b', 11), 9)]
        );
        assert_eq!(
            observed.clears,
            vec![('b', TimeWindow::new(0, 10).unwrap())]
        );
    }
}

#[test]
fn cleanup_cancellation_is_scoped_to_the_current_window() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut probe = Probe::new(domain);
        probe.only_cancel_start = Some(-10);
        let observed = run(
            probe,
            Windows::Twin,
            vec![record(0, 'a', 7, 1), watermark(9, 9)],
        )
        .unwrap();
        assert_eq!(
            observed
                .firings
                .iter()
                .map(|firing| (firing.window.start(), firing.timestamp))
                .collect::<Vec<_>>(),
            vec![(-10, 5), (0, 5), (0, 9)]
        );
        assert_eq!(
            observed.output,
            vec![StreamRecord::with_timestamp(('a', 7), 9)]
        );
        assert_eq!(
            observed.clears,
            vec![('a', TimeWindow::new(0, 10).unwrap())]
        );
    }
}

#[test]
fn timer_callback_can_cancel_cleanup_in_the_other_time_domain() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut probe = Probe::new(domain);
        probe.cancel_domain = if domain == WindowTimeDomain::EventTime {
            WindowTimeDomain::ProcessingTime
        } else {
            WindowTimeDomain::EventTime
        };
        let steps = if domain == WindowTimeDomain::EventTime {
            vec![record(0, 'a', 7, 1), watermark(5, 5), watermark(9, 9)]
        } else {
            vec![record(0, 'a', 7, 1), watermark(0, 5), watermark(9, 9)]
        };
        let observed = run(probe, Windows::Tumbling, steps).unwrap();
        assert_eq!(
            observed
                .firings
                .iter()
                .map(|firing| firing.timestamp)
                .collect::<Vec<_>>(),
            vec![5]
        );
        assert!(observed.output.is_empty());
        assert!(observed.clears.is_empty());
    }
}

#[test]
fn session_merge_registers_target_cleanup_after_source_cleanup_was_cancelled() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for lateness in [0, 5] {
            let mut probe = Probe::new(domain);
            probe.lateness = Duration::from_millis(lateness);
            let cleanup_time = if domain == WindowTimeDomain::EventTime {
                15 + lateness as i64
            } else {
                15
            };
            let steps = if domain == WindowTimeDomain::EventTime {
                vec![
                    record(0, 'a', 7, 0),
                    watermark(5, 5),
                    record(6, 'a', 2, 6),
                    watermark(cleanup_time, cleanup_time),
                ]
            } else {
                vec![
                    record(0, 'a', 7, 0),
                    Step::Wait(5),
                    record(6, 'a', 2, 6),
                    Step::Wait(cleanup_time),
                ]
            };
            let observed = run(probe, Windows::Sessions, steps).unwrap();
            assert_eq!(
                observed
                    .firings
                    .iter()
                    .map(|firing| firing.timestamp)
                    .collect::<Vec<_>>(),
                vec![5, cleanup_time]
            );
            assert_eq!(
                observed.output,
                vec![StreamRecord::with_timestamp(('a', 9), 15)]
            );
            assert_eq!(
                observed.clears,
                vec![
                    ('a', TimeWindow::new(0, 10).unwrap()),
                    ('a', TimeWindow::new(0, 16).unwrap())
                ]
            );
        }
    }
}

#[test]
fn cancelled_cleanup_can_be_registered_again_within_the_same_timer_sweep() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut probe = Probe::new(domain);
        probe.cancellation = Cancellation::AndRegisterAgain;
        let steps = if domain == WindowTimeDomain::EventTime {
            vec![record(0, 'a', 7, 1), watermark(10, 10)]
        } else {
            vec![record(0, 'a', 7, 1), Step::Wait(10)]
        };
        let observed = run(probe, Windows::Tumbling, steps).unwrap();
        assert_eq!(
            observed
                .firings
                .iter()
                .map(|firing| (firing.timestamp, firing.current_time))
                .collect::<Vec<_>>(),
            vec![(5, 10), (10, 10), (9, 10)]
        );
        assert_eq!(
            observed.output,
            vec![StreamRecord::with_timestamp(('a', 7), 9)]
        );
        assert_eq!(observed.clears.len(), 1);
    }
}

#[test]
fn accepted_late_record_restores_cleanup_at_the_allowed_lateness_deadline() {
    let mut probe = Probe::new(WindowTimeDomain::EventTime);
    probe.lateness = Duration::from_millis(5);
    let observed = run(
        probe,
        Windows::Tumbling,
        vec![
            record(0, 'a', 7, 1),
            watermark(5, 5),
            watermark(10, 10),
            record(11, 'a', 2, 2),
            watermark(14, 14),
        ],
    )
    .unwrap();

    assert_eq!(
        observed
            .firings
            .iter()
            .map(|firing| firing.timestamp)
            .collect::<Vec<_>>(),
        vec![5, 14]
    );
    assert_eq!(
        observed.output,
        vec![StreamRecord::with_timestamp(('a', 9), 9)]
    );
    assert_eq!(
        observed.clears,
        vec![('a', TimeWindow::new(0, 10).unwrap())]
    );
}

#[test]
fn allowed_lateness_cleanup_can_be_cancelled_with_or_without_a_user_timer() {
    for explicit_cleanup in [false, true] {
        let mut probe = Probe::new(WindowTimeDomain::EventTime);
        probe.lateness = Duration::from_millis(5);
        probe.explicit_cleanup = explicit_cleanup;
        let observed = run(
            probe,
            Windows::Tumbling,
            vec![record(0, 'a', 7, 1), watermark(5, 5), watermark(14, 14)],
        )
        .unwrap();

        assert_eq!(
            observed
                .firings
                .iter()
                .map(|firing| firing.timestamp)
                .collect::<Vec<_>>(),
            vec![5]
        );
        assert!(observed.output.is_empty());
        assert!(observed.clears.is_empty());
    }
}

#[test]
fn processing_cleanup_keeps_its_deadline_when_allowed_lateness_is_configured() {
    let mut probe = Probe::new(WindowTimeDomain::ProcessingTime);
    probe.lateness = Duration::from_millis(100);
    let observed = run(
        probe,
        Windows::Tumbling,
        vec![
            record(0, 'a', 7, 1),
            Step::Wait(5),
            record(6, 'a', 2, 2),
            Step::Wait(9),
        ],
    )
    .unwrap();

    assert_eq!(
        observed
            .firings
            .iter()
            .map(|firing| firing.timestamp)
            .collect::<Vec<_>>(),
        vec![5, 9]
    );
    assert_eq!(
        observed.output,
        vec![StreamRecord::with_timestamp(('a', 9), 9)]
    );
    assert_eq!(observed.clears.len(), 1);
}

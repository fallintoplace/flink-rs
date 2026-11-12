// SPDX-License-Identifier: MIT OR Apache-2.0
use std::collections::VecDeque;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_rs_streaming::{
    DataStream, ExecutionEnvironment, ExecutionError, GlobalWindows, PollingSource,
    PollingSourcePoll, SlidingEventTimeWindows, SlidingProcessingTimeWindows, StreamElement,
    StreamRecord, TriggerContext, TriggerResult, TumblingEventTimeWindows,
    TumblingProcessingTimeWindows, Watermark, Window, WindowTimeDomain, WindowTrigger,
    WindowedStream,
};

type Value = (char, i32);

#[derive(Clone, Debug, Eq, PartialEq)]
struct Firing {
    key: char,
    timestamp: i64,
    current_time: i64,
}

#[derive(Clone)]
struct RearmingTrigger {
    domain: WindowTimeDomain,
    schedule: Vec<i64>,
    result: TriggerResult,
    fire_each: bool,
    fail_on: Option<usize>,
    cancel_rearmed: bool,
    advance_clock: Option<(Arc<AtomicI64>, i64)>,
    firings: Arc<Mutex<Vec<Firing>>>,
    clears: Arc<AtomicUsize>,
}

impl RearmingTrigger {
    fn new(domain: WindowTimeDomain, schedule: Vec<i64>) -> Self {
        Self {
            domain,
            schedule,
            result: TriggerResult::Fire,
            fire_each: false,
            fail_on: None,
            cancel_rearmed: false,
            advance_clock: None,
            firings: Arc::default(),
            clears: Arc::default(),
        }
    }

    fn register<W: Window>(&self, context: &mut TriggerContext<'_, W>, timestamp: i64) {
        // Duplicate pending registrations still represent a single timer.
        for _ in 0..2 {
            match self.domain {
                WindowTimeDomain::EventTime => context.register_event_time_timer(timestamp),
                WindowTimeDomain::ProcessingTime => {
                    context.register_processing_time_timer(timestamp)
                }
                WindowTimeDomain::Global => {
                    unreachable!("timers have an event or processing domain")
                }
            }
        }
    }

    fn fire<W: Window>(
        &self,
        domain: WindowTimeDomain,
        timestamp: i64,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        if domain != self.domain {
            return Ok(TriggerResult::Continue);
        }
        let key = *context
            .state::<char>("key")
            .map_err(|error| error.to_string())?;
        self.firings.lock().unwrap().push(Firing {
            key,
            timestamp,
            current_time: if domain == WindowTimeDomain::EventTime {
                context.current_watermark()
            } else {
                context.current_processing_time()
            },
        });
        let position = context
            .state::<usize>("position")
            .map_err(|error| error.to_string())?;
        if self.schedule.get(*position) != Some(&timestamp) {
            return Ok(TriggerResult::Continue);
        }
        *position += 1;
        let position = *position;
        if self.fail_on == Some(position) {
            return Err("rearmed callback failed".to_owned());
        }
        if let Some(next) = self.schedule.get(position) {
            self.register(context, *next);
            if self.cancel_rearmed {
                match self.domain {
                    WindowTimeDomain::EventTime => context.delete_event_time_timer(*next),
                    WindowTimeDomain::ProcessingTime => context.delete_processing_time_timer(*next),
                    WindowTimeDomain::Global => unreachable!(),
                }
            }
        }
        Ok(if self.fire_each || position == self.schedule.len() {
            self.result
        } else {
            TriggerResult::Continue
        })
    }
}

impl<W: Window> WindowTrigger<Value, W> for RearmingTrigger {
    fn on_element(
        &self,
        value: &Value,
        _timestamp: Option<i64>,
        _window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        *context
            .state::<char>("key")
            .map_err(|error| error.to_string())? = value.0;
        let armed = context
            .state::<bool>("armed")
            .map_err(|error| error.to_string())?;
        if !*armed {
            *armed = true;
            self.register(context, self.schedule[0]);
        }
        if let Some((clock, time)) = &self.advance_clock {
            clock.store(*time, Ordering::Relaxed);
        }
        Ok(TriggerResult::Continue)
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

    fn clear(&self, _window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        for timestamp in &self.schedule {
            match self.domain {
                WindowTimeDomain::EventTime => context.delete_event_time_timer(*timestamp),
                WindowTimeDomain::ProcessingTime => {
                    context.delete_processing_time_timer(*timestamp)
                }
                WindowTimeDomain::Global => unreachable!(),
            }
        }
        self.clears.fetch_add(1, Ordering::Relaxed);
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
                max_wait.ok_or("a pending timer must provide a finite wait")?;
                self.clock.store(time, Ordering::Relaxed);
                PollingSourcePoll::Pending
            }
            None => PollingSourcePoll::Finished,
        })
    }
}

#[derive(Clone, Copy)]
enum Windows {
    Global,
    EventTime,
    ProcessingTime,
    Sliding,
}

fn reduce<A, W: Window>(
    window: WindowedStream<char, Value, A, W>,
    trigger: RearmingTrigger,
) -> DataStream<Value> {
    window
        .trigger(trigger)
        .unwrap()
        .reduce(|left, right| (left.0, left.1 + right.1))
}

struct Observation {
    output: Vec<StreamRecord<Value>>,
    firings: Vec<Firing>,
    clears: usize,
}

fn run(
    mut trigger: RearmingTrigger,
    windows: Windows,
    steps: Vec<Step>,
    bounded: bool,
) -> Result<Observation, ExecutionError> {
    let clock = Arc::new(AtomicI64::new(0));
    let sampled_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        sampled_clock.load(Ordering::Relaxed)
    });
    let stream = if bounded {
        let mut events = Vec::new();
        for step in steps {
            match step {
                Step::Event(_, event) => events.push(event),
                Step::Wait(time) => trigger.advance_clock = Some((Arc::clone(&clock), time)),
            }
        }
        environment.from_elements(events)
    } else {
        environment.from_polling_source(move || Source {
            steps: steps.clone().into(),
            clock: Arc::clone(&clock),
        })
    };
    let keyed = stream.key_by(|value| value.0);
    let output = match windows {
        Windows::Global => reduce(keyed.window(GlobalWindows::new()), trigger.clone()),
        Windows::EventTime => reduce(
            keyed.window(TumblingEventTimeWindows::new(100, 0).unwrap()),
            trigger.clone(),
        ),
        Windows::ProcessingTime => reduce(
            keyed.processing_time_window(TumblingProcessingTimeWindows::new(100, 0).unwrap()),
            trigger.clone(),
        ),
        Windows::Sliding if trigger.domain == WindowTimeDomain::EventTime => reduce(
            keyed.window(SlidingEventTimeWindows::new(100, 50, 0).unwrap()),
            trigger.clone(),
        ),
        Windows::Sliding => reduce(
            keyed.processing_time_window(SlidingProcessingTimeWindows::new(100, 50, 0).unwrap()),
            trigger.clone(),
        ),
    }
    .collect_records();
    environment.execute()?;
    Ok(Observation {
        output: output.values().unwrap(),
        firings: trigger.firings.lock().unwrap().clone(),
        clears: trigger.clears.load(Ordering::Relaxed),
    })
}

fn record(key: char, value: i32) -> Step {
    Step::Event(
        0,
        StreamElement::Record(StreamRecord::with_timestamp((key, value), 1)),
    )
}

fn advance(domain: WindowTimeDomain, time: i64) -> Step {
    if domain == WindowTimeDomain::EventTime {
        Step::Event(0, StreamElement::Watermark(Watermark::new(time)))
    } else {
        Step::Wait(time)
    }
}

#[test]
fn event_time_timer_can_register_itself_again_at_the_same_watermark() {
    let domain = WindowTimeDomain::EventTime;
    let observed = run(
        RearmingTrigger::new(domain, vec![5, 5, 5]),
        Windows::Global,
        vec![record('a', 7), advance(domain, 5)],
        false,
    )
    .unwrap();
    assert_eq!(
        observed.firings,
        vec![
            Firing {
                key: 'a',
                timestamp: 5,
                current_time: 5
            };
            3
        ]
    );
    assert_eq!(
        observed.output,
        vec![StreamRecord::with_timestamp(('a', 7), i64::MAX)]
    );
    assert_eq!(observed.clears, 0);
}

#[test]
fn processing_timer_can_register_itself_again_during_one_idle_wait() {
    let domain = WindowTimeDomain::ProcessingTime;
    let observed = run(
        RearmingTrigger::new(domain, vec![5, 5, 5]),
        Windows::Global,
        vec![record('a', 7), advance(domain, 5)],
        false,
    )
    .unwrap();
    assert_eq!(
        observed.firings,
        vec![
            Firing {
                key: 'a',
                timestamp: 5,
                current_time: 5
            };
            3
        ]
    );
    assert_eq!(
        observed.output,
        vec![StreamRecord::with_timestamp(('a', 7), i64::MAX)]
    );
    assert_eq!(observed.clears, 0);
}

#[test]
fn callback_can_restore_an_earlier_timer_that_already_fired_in_the_same_sweep() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let observed = run(
            RearmingTrigger::new(domain, vec![5, 7, 5]),
            Windows::Global,
            vec![record('a', 7), advance(domain, 7)],
            false,
        )
        .unwrap();
        assert_eq!(
            observed
                .firings
                .iter()
                .map(|firing| (firing.timestamp, firing.current_time))
                .collect::<Vec<_>>(),
            vec![(5, 7), (7, 7), (5, 7)]
        );
        assert_eq!(observed.output.len(), 1);
    }
}

#[test]
fn finite_rearming_works_in_bounded_and_polling_time_windows() {
    for bounded in [false, true] {
        for domain in [
            WindowTimeDomain::EventTime,
            WindowTimeDomain::ProcessingTime,
        ] {
            let windows = if domain == WindowTimeDomain::EventTime {
                Windows::EventTime
            } else {
                Windows::ProcessingTime
            };
            let observed = run(
                RearmingTrigger::new(domain, vec![5, 5, 5]),
                windows,
                vec![record('a', 7), advance(domain, 5)],
                bounded,
            )
            .unwrap();
            assert_eq!(
                observed.firings[..3],
                vec![
                    Firing {
                        key: 'a',
                        timestamp: 5,
                        current_time: 5
                    };
                    3
                ]
            );
            assert_eq!(
                observed.output,
                vec![StreamRecord::with_timestamp(('a', 7), 99)]
            );
            assert_eq!(
                observed.clears,
                usize::from(domain == WindowTimeDomain::EventTime)
            );
        }
    }
}

#[test]
fn time_window_cleanup_follows_all_repeated_earlier_callbacks() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let windows = if domain == WindowTimeDomain::EventTime {
            Windows::EventTime
        } else {
            Windows::ProcessingTime
        };
        let observed = run(
            RearmingTrigger::new(domain, vec![5, 5, 5]),
            windows,
            vec![record('a', 7), advance(domain, 99)],
            false,
        )
        .unwrap();
        assert_eq!(
            observed
                .firings
                .iter()
                .map(|firing| (firing.timestamp, firing.current_time))
                .collect::<Vec<_>>(),
            vec![(5, 99), (5, 99), (5, 99), (99, 99)]
        );
        assert_eq!(
            observed.output,
            vec![StreamRecord::with_timestamp(('a', 7), 99)]
        );
        assert_eq!(observed.clears, 1);
    }
}

#[test]
fn rearming_the_cleanup_deadline_does_not_keep_the_window_alive() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let windows = if domain == WindowTimeDomain::EventTime {
            Windows::EventTime
        } else {
            Windows::ProcessingTime
        };
        let observed = run(
            RearmingTrigger::new(domain, vec![99, 99, 99]),
            windows,
            vec![record('a', 7), advance(domain, 99)],
            false,
        )
        .unwrap();
        assert_eq!(
            observed.firings,
            vec![Firing {
                key: 'a',
                timestamp: 99,
                current_time: 99
            }]
        );
        assert!(observed.output.is_empty());
        assert_eq!(observed.clears, 1);
    }
}

#[test]
fn rearming_is_independent_for_keys_sharing_a_deadline() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let observed = run(
            RearmingTrigger::new(domain, vec![5, 5, 5]),
            Windows::Global,
            vec![record('a', 7), record('b', 11), advance(domain, 5)],
            false,
        )
        .unwrap();
        assert_eq!(observed.firings.len(), 6);
        for key in ['a', 'b'] {
            assert_eq!(
                observed
                    .firings
                    .iter()
                    .filter(|firing| firing.key == key)
                    .count(),
                3
            );
        }
        let mut output = observed.output;
        output.sort_by_key(|record| record.value().0);
        assert_eq!(
            output,
            vec![
                StreamRecord::with_timestamp(('a', 7), i64::MAX),
                StreamRecord::with_timestamp(('b', 11), i64::MAX)
            ]
        );
        assert_eq!(observed.clears, 0);
    }
}

#[test]
fn rearming_is_independent_for_overlapping_windows_sharing_a_deadline() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let observed = run(
            RearmingTrigger::new(domain, vec![5, 5, 5]),
            Windows::Sliding,
            vec![record('a', 7), advance(domain, 5)],
            false,
        )
        .unwrap();
        assert_eq!(
            observed
                .firings
                .iter()
                .filter(|firing| firing.timestamp == 5)
                .count(),
            6
        );
        let mut output = observed.output;
        output.sort_by_key(StreamRecord::timestamp);
        assert_eq!(
            output,
            vec![
                StreamRecord::with_timestamp(('a', 7), 49),
                StreamRecord::with_timestamp(('a', 7), 99)
            ]
        );
    }
}

#[test]
fn repeated_callbacks_preserve_trigger_state_after_purge() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for result in [
            TriggerResult::Continue,
            TriggerResult::Fire,
            TriggerResult::Purge,
            TriggerResult::FireAndPurge,
        ] {
            let mut trigger = RearmingTrigger::new(domain, vec![5, 5, 5]);
            trigger.result = result;
            trigger.fire_each = true;
            let observed = run(
                trigger,
                Windows::Global,
                vec![record('a', 7), advance(domain, 5)],
                false,
            )
            .unwrap();
            assert_eq!(observed.firings.len(), 3);
            let expected_outputs = match result {
                TriggerResult::Fire => 3,
                TriggerResult::FireAndPurge => 1,
                TriggerResult::Continue | TriggerResult::Purge => 0,
            };
            assert_eq!(
                observed.output,
                vec![StreamRecord::with_timestamp(('a', 7), i64::MAX); expected_outputs]
            );
            assert_eq!(observed.clears, 0);
        }
    }
}

#[test]
fn deleting_a_rearmed_timer_cancels_the_next_callback() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut trigger = RearmingTrigger::new(domain, vec![5, 5, 5]);
        trigger.cancel_rearmed = true;
        let observed = run(
            trigger,
            Windows::Global,
            vec![record('a', 7), advance(domain, 5)],
            false,
        )
        .unwrap();
        assert_eq!(
            observed.firings,
            vec![Firing {
                key: 'a',
                timestamp: 5,
                current_time: 5
            }]
        );
        assert!(observed.output.is_empty());
        assert_eq!(observed.clears, 0);
    }
}

#[test]
fn rearmed_callback_errors_are_reported_without_an_input_record_index() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let mut trigger = RearmingTrigger::new(domain, vec![5, 5, 5]);
        trigger.fail_on = Some(2);
        let error = run(
            trigger,
            Windows::Global,
            vec![record('a', 7), advance(domain, 5)],
            false,
        )
        .err()
        .expect("second callback should fail");
        assert!(
            matches!(error, ExecutionError::OperatorFailed { record_index: None, message, .. } if message == "rearmed callback failed")
        );
    }
}

#[test]
fn long_finite_rearming_sequences_are_drained_without_a_callback_limit() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        let observed = run(
            RearmingTrigger::new(domain, vec![5; 1024]),
            Windows::Global,
            vec![record('a', 7), advance(domain, 5)],
            false,
        )
        .unwrap();
        assert_eq!(
            observed.firings,
            vec![
                Firing {
                    key: 'a',
                    timestamp: 5,
                    current_time: 5
                };
                1024
            ]
        );
        assert_eq!(observed.output.len(), 1);
    }
}

#[test]
fn timestamp_limits_and_negative_timers_can_be_rearmed() {
    for domain in [
        WindowTimeDomain::EventTime,
        WindowTimeDomain::ProcessingTime,
    ] {
        for timestamp in [i64::MIN, -1, 0, 5, i64::MAX - 1] {
            let time = timestamp.max(0);
            let mut steps = vec![record('a', 7)];
            if domain == WindowTimeDomain::EventTime || time > 0 {
                steps.push(advance(domain, time));
            }
            let observed = run(
                RearmingTrigger::new(domain, vec![timestamp; 3]),
                Windows::Global,
                steps,
                false,
            )
            .unwrap();
            assert_eq!(
                observed.firings,
                vec![
                    Firing {
                        key: 'a',
                        timestamp,
                        current_time: time
                    };
                    3
                ]
            );
            assert_eq!(observed.output.len(), 1);
            assert_eq!(observed.clears, 0);
        }
    }
}

#[test]
fn global_event_time_end_of_stream_timer_can_be_rearmed() {
    for bounded in [false, true] {
        let observed = run(
            RearmingTrigger::new(WindowTimeDomain::EventTime, vec![i64::MAX; 3]),
            Windows::Global,
            vec![record('a', 7)],
            bounded,
        )
        .unwrap();
        assert_eq!(
            observed.firings,
            vec![
                Firing {
                    key: 'a',
                    timestamp: i64::MAX,
                    current_time: i64::MAX
                };
                3
            ]
        );
        assert_eq!(
            observed.output,
            vec![StreamRecord::with_timestamp(('a', 7), i64::MAX)]
        );
        assert_eq!(observed.clears, 0);
    }
}

#[test]
fn driven_global_processing_time_max_timer_cleans_up_after_its_first_callback() {
    let domain = WindowTimeDomain::ProcessingTime;
    let observed = run(
        RearmingTrigger::new(domain, vec![1, i64::MAX, i64::MAX]),
        Windows::Global,
        vec![record('a', 7), advance(domain, i64::MAX)],
        false,
    )
    .unwrap();
    assert_eq!(
        observed
            .firings
            .iter()
            .map(|firing| firing.timestamp)
            .collect::<Vec<_>>(),
        vec![1, i64::MAX]
    );
    assert!(observed.output.is_empty());
    assert_eq!(observed.clears, 1);
}

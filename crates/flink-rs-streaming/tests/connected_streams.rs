// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{
    CoProcessContext, CoProcessFunction, ExecutionEnvironment, ExecutionError, KeyedProcessContext,
    KeyedProcessFunction, KeyedTimeDomain, OutputTag, PollingSource, PollingSourcePoll,
    StreamElement, StreamNodeKind, StreamRecord, Watermark,
};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[test]
fn connected_map_routes_each_input_and_preserves_timestamps() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_records([
        StreamRecord::with_timestamp(1_i32, 10),
        StreamRecord::new(2_i32),
    ]);
    let second = environment.from_records([
        StreamRecord::with_timestamp("a".to_owned(), 20),
        StreamRecord::new("b".to_owned()),
    ]);
    let mapped = first.connect(&second).unwrap().map(
        |value| format!("number:{value}"),
        |value| format!("text:{value}"),
    );
    let node_id = mapped.node_id();
    let observed = mapped.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("number:1".to_owned(), 10),
            StreamRecord::with_timestamp("text:a".to_owned(), 20),
            StreamRecord::new("number:2".to_owned()),
            StreamRecord::new("text:b".to_owned()),
        ]
    );
    let node = report
        .plan()
        .graph()
        .nodes()
        .iter()
        .find(|node| node.id() == node_id)
        .unwrap();
    assert_eq!(node.kind(), StreamNodeKind::CoMap);
    assert_eq!(
        node.input_types(),
        &[
            std::any::type_name::<i32>(),
            std::any::type_name::<String>()
        ]
    );
    assert_eq!(report.metrics_for(node_id).unwrap().records_in(), 4);
    assert_eq!(report.metrics_for(node_id).unwrap().records_out(), 4);
}

#[test]
fn connected_flat_map_keeps_timestamps_for_zero_one_and_many_outputs() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_records([
        StreamRecord::with_timestamp(1_i32, 10),
        StreamRecord::with_timestamp(2_i32, 20),
        StreamRecord::with_timestamp(3_i32, 30),
    ]);
    let second = environment.from_records([
        StreamRecord::with_timestamp("x".to_owned(), 15),
        StreamRecord::with_timestamp("skip".to_owned(), 25),
        StreamRecord::with_timestamp("yz".to_owned(), 35),
    ]);
    let mapped = first.connect(&second).unwrap().flat_map(
        |value| match value {
            1 => Vec::new(),
            2 => vec!["number:20".to_owned(), "number:21".to_owned()],
            _ => vec!["number:30".to_owned()],
        },
        |value| match value.as_str() {
            "skip" => Vec::new(),
            value => value
                .chars()
                .map(|character| format!("character:{character}"))
                .collect(),
        },
    );
    let node_id = mapped.node_id();
    let observed = mapped.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("character:x".to_owned(), 15),
            StreamRecord::with_timestamp("number:20".to_owned(), 20),
            StreamRecord::with_timestamp("number:21".to_owned(), 20),
            StreamRecord::with_timestamp("number:30".to_owned(), 30),
            StreamRecord::with_timestamp("character:y".to_owned(), 35),
            StreamRecord::with_timestamp("character:z".to_owned(), 35),
        ]
    );
    assert_eq!(
        report
            .plan()
            .graph()
            .nodes()
            .iter()
            .find(|node| node.id() == node_id)
            .unwrap()
            .kind(),
        StreamNodeKind::CoFlatMap
    );
    assert_eq!(report.metrics_for(node_id).unwrap().records_in(), 6);
    assert_eq!(report.metrics_for(node_id).unwrap().records_out(), 6);
}

#[test]
fn connected_map_calls_both_callbacks_when_the_same_stream_is_connected() {
    let environment = ExecutionEnvironment::new();
    let input = environment.from_records([
        StreamRecord::with_timestamp(1_i32, 10),
        StreamRecord::with_timestamp(2_i32, 20),
    ]);
    let observed = input
        .connect(&input)
        .unwrap()
        .map(|value| value * 10, |value| value * 100)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(10, 10),
            StreamRecord::with_timestamp(100, 10),
            StreamRecord::with_timestamp(20, 20),
            StreamRecord::with_timestamp(200, 20),
        ]
    );
}

#[test]
fn connected_try_map_reports_the_combined_record_index() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_collection([1_i32, 2]);
    let second = environment.from_collection(["bad".to_owned()]);
    let observed = first
        .connect(&second)
        .unwrap()
        .try_map(
            |value| Ok::<_, &'static str>(*value),
            |value| Err::<i32, _>(format!("cannot map {value}")),
        )
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            operator,
            record_index: Some(1),
            message,
            ..
        }) if operator == "CoMap" && message == "cannot map bad"
    ));
    assert_eq!(observed.values().unwrap(), vec![1]);
}

#[test]
fn connected_try_flat_map_reports_errors_without_partial_outputs() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_collection([1_i32]);
    let second = environment.from_collection(["bad".to_owned()]);
    let observed = first
        .connect(&second)
        .unwrap()
        .try_flat_map(
            |value| Ok::<_, &'static str>(vec![*value, *value + 1]),
            |value| Err::<Vec<i32>, _>(format!("cannot split {value}")),
        )
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            operator,
            record_index: Some(1),
            message,
            ..
        }) if operator == "CoFlatMap" && message == "cannot split bad"
    ));
    assert_eq!(observed.values().unwrap(), vec![1, 2]);
}

struct EchoConnectedInputs {
    side_tag: OutputTag<String>,
}

impl CoProcessFunction<i32, String, String> for EchoConnectedInputs {
    fn process_element1(
        &mut self,
        value: &i32,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        assert_eq!(context.timestamp(), Some(10));
        context.output(&self.side_tag, format!("side:number:{value}"));
        Ok(vec![format!("number:{value}")])
    }

    fn process_element2(
        &mut self,
        value: &String,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        assert_eq!(context.timestamp(), Some(20));
        context.output(&self.side_tag, format!("side:text:{value}"));
        Ok(vec![format!("text:{value}")])
    }
}

#[test]
fn connected_process_routes_typed_inputs_and_emits_typed_side_outputs() {
    let environment = ExecutionEnvironment::new();
    let side_tag = OutputTag::<String>::new("co-process-events");
    let first = environment.from_records([StreamRecord::with_timestamp(1_i32, 10)]);
    let second = environment.from_records([StreamRecord::with_timestamp("a".to_owned(), 20)]);
    let function_tag = side_tag.clone();
    let processed = first
        .connect(&second)
        .unwrap()
        .process(move || EchoConnectedInputs {
            side_tag: function_tag.clone(),
        });
    let node_id = processed.node_id();
    let main = processed.collect_records();
    let side = processed.get_side_output(&side_tag).collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        main.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("number:1".to_owned(), 10),
            StreamRecord::with_timestamp("text:a".to_owned(), 20),
        ]
    );
    assert_eq!(
        side.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("side:number:1".to_owned(), 10),
            StreamRecord::with_timestamp("side:text:a".to_owned(), 20),
        ]
    );
    assert_eq!(
        report
            .plan()
            .graph()
            .nodes()
            .iter()
            .find(|node| node.id() == node_id)
            .unwrap()
            .kind(),
        StreamNodeKind::CoProcess
    );
    assert_eq!(report.metrics_for(node_id).unwrap().records_in(), 2);
    assert_eq!(report.metrics_for(node_id).unwrap().records_out(), 2);
}

struct ConnectedEventTimer {
    side_tag: OutputTag<String>,
}

impl CoProcessFunction<String, String, String> for ConnectedEventTimer {
    fn process_element1(
        &mut self,
        value: &String,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().register_event_time_timer(8);
        context.output(&self.side_tag, format!("side:{value}"));
        Ok(vec![format!("record:{value}")])
    }

    fn process_element2(
        &mut self,
        value: &String,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        context.output(&self.side_tag, format!("side:{value}"));
        Ok(vec![format!("record:{value}")])
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        assert_eq!(context.time_domain(), Some(KeyedTimeDomain::EventTime));
        assert_eq!(context.timestamp(), Some(timestamp));
        assert!(context.timer_service().current_watermark() >= timestamp);
        context.output(&self.side_tag, format!("side:timer:{timestamp}"));
        Ok(vec![format!("timer:{timestamp}")])
    }
}

#[test]
fn connected_process_event_timers_wait_for_both_input_watermarks() {
    let environment = ExecutionEnvironment::new();
    let side_tag = OutputTag::<String>::new("co-process-events");
    let first = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp("left".to_owned(), 1)),
        StreamElement::Watermark(Watermark::new(10)),
    ]);
    let second = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp("before".to_owned(), 2)),
        StreamElement::Watermark(Watermark::new(5)),
        StreamElement::Record(StreamRecord::with_timestamp("after".to_owned(), 3)),
        StreamElement::Watermark(Watermark::new(10)),
    ]);
    let function_tag = side_tag.clone();
    let processed = first
        .connect(&second)
        .unwrap()
        .process(move || ConnectedEventTimer {
            side_tag: function_tag.clone(),
        });
    let main = processed.collect_records();
    let side = processed.get_side_output(&side_tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("record:left".to_owned(), 1),
            StreamRecord::with_timestamp("record:before".to_owned(), 2),
            StreamRecord::with_timestamp("record:after".to_owned(), 3),
            StreamRecord::with_timestamp("timer:8".to_owned(), 8),
        ]
    );
    assert_eq!(
        side.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("side:left".to_owned(), 1),
            StreamRecord::with_timestamp("side:before".to_owned(), 2),
            StreamRecord::with_timestamp("side:after".to_owned(), 3),
            StreamRecord::with_timestamp("side:timer:8".to_owned(), 8),
        ]
    );
}

struct ConnectedProcessingTimer {
    clock: Arc<AtomicI64>,
}

impl CoProcessFunction<i32, String, String> for ConnectedProcessingTimer {
    fn process_element1(
        &mut self,
        _value: &i32,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().register_processing_time_timer(5);
        Ok(Vec::new())
    }

    fn process_element2(
        &mut self,
        value: &String,
        _context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        self.clock.store(5, Ordering::SeqCst);
        Ok(vec![format!("record:{value}")])
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        assert_eq!(context.time_domain(), Some(KeyedTimeDomain::ProcessingTime));
        Ok(vec![format!(
            "timer:{timestamp}:{}",
            context.timer_service().current_processing_time()
        )])
    }
}

#[test]
fn connected_process_fires_processing_time_timers_between_input_events() {
    let clock = Arc::new(AtomicI64::new(0));
    let clock_now = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock_now.load(Ordering::SeqCst)
    });
    let function_clock = Arc::clone(&clock);
    let first = environment.from_elements([StreamElement::Record(StreamRecord::new(1_i32))]);
    let second =
        environment.from_elements([StreamElement::Record(StreamRecord::new("tick".to_owned()))]);
    let observed = first
        .connect(&second)
        .unwrap()
        .process(move || ConnectedProcessingTimer {
            clock: Arc::clone(&function_clock),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::new("record:tick".to_owned()),
            StreamRecord::with_timestamp("timer:5:5".to_owned(), 5),
        ]
    );
}

struct TimerPollingSource {
    state: u8,
    clock: Arc<AtomicI64>,
}

impl PollingSource<i32> for TimerPollingSource {
    fn poll_next(&mut self, max_wait: Option<Duration>) -> Result<PollingSourcePoll<i32>, String> {
        match self.state {
            0 => {
                self.state = 1;
                Ok(PollingSourcePoll::Event(StreamElement::Record(
                    StreamRecord::new(1),
                )))
            }
            1 => {
                let wait = max_wait.ok_or_else(|| "expected a timer wait".to_owned())?;
                if wait.is_zero() {
                    return Ok(PollingSourcePoll::Pending);
                }
                self.clock.fetch_add(
                    i64::try_from(wait.as_millis()).unwrap_or(i64::MAX),
                    Ordering::SeqCst,
                );
                self.state = 2;
                Ok(PollingSourcePoll::Pending)
            }
            _ => Ok(PollingSourcePoll::Finished),
        }
    }
}

struct PollingConnectedTimer;

impl CoProcessFunction<i32, String, String> for PollingConnectedTimer {
    fn process_element1(
        &mut self,
        _value: &i32,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().register_processing_time_timer(5);
        Ok(Vec::new())
    }

    fn process_element2(
        &mut self,
        _value: &String,
        _context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        _context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        Ok(vec![format!("timer:{timestamp}")])
    }
}

#[test]
fn connected_process_fires_processing_timers_during_polling_waits() {
    let clock = Arc::new(AtomicI64::new(0));
    let environment_clock = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        environment_clock.load(Ordering::SeqCst)
    });
    let source_clock = Arc::clone(&clock);
    let first = environment.from_polling_source(move || TimerPollingSource {
        state: 0,
        clock: Arc::clone(&source_clock),
    });
    let second = environment.from_collection(Vec::<String>::new());
    let observed = first
        .connect(&second)
        .unwrap()
        .process(|| PollingConnectedTimer)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![StreamRecord::with_timestamp("timer:5".to_owned(), 5)]
    );
}

struct DeleteConnectedEventTimer;

impl CoProcessFunction<i32, String, String> for DeleteConnectedEventTimer {
    fn process_element1(
        &mut self,
        _value: &i32,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().register_event_time_timer(10);
        Ok(Vec::new())
    }

    fn process_element2(
        &mut self,
        value: &String,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().delete_event_time_timer(10);
        Ok(vec![format!("record:{value}")])
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        _context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        Ok(vec![format!("timer:{timestamp}")])
    }
}

#[test]
fn connected_process_can_delete_a_timer_from_the_other_input() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_collection([1_i32]);
    let second = environment.from_collection(["delete".to_owned()]);
    let observed = first
        .connect(&second)
        .unwrap()
        .process(|| DeleteConnectedEventTimer)
        .collect();

    environment.execute().unwrap();

    assert_eq!(observed.values().unwrap(), vec!["record:delete"]);
}

struct RearmingConnectedTimer {
    calls: usize,
}

impl CoProcessFunction<i32, (), String> for RearmingConnectedTimer {
    fn process_element1(
        &mut self,
        _value: &i32,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().register_event_time_timer(10);
        Ok(Vec::new())
    }

    fn process_element2(
        &mut self,
        _value: &(),
        _context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<String>, String> {
        self.calls += 1;
        if self.calls < 3 {
            context.timer_service().register_event_time_timer(timestamp);
        }
        Ok(vec![format!("timer:{}", self.calls)])
    }
}

#[test]
fn connected_process_deduplicates_and_rearms_equal_deadline_timers() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_collection([1_i32, 2]);
    let second = environment.from_collection(std::iter::empty::<()>());
    let observed = first
        .connect(&second)
        .unwrap()
        .process(|| RearmingConnectedTimer { calls: 0 })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("timer:1".to_owned(), 10),
            StreamRecord::with_timestamp("timer:2".to_owned(), 10),
            StreamRecord::with_timestamp("timer:3".to_owned(), 10),
        ]
    );
}

struct FailingConnectedLifecycle {
    lifecycle: Arc<Mutex<Vec<&'static str>>>,
}

impl CoProcessFunction<i32, String, ()> for FailingConnectedLifecycle {
    fn open(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("open");
        Ok(())
    }

    fn process_element1(
        &mut self,
        _value: &i32,
        _context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<()>, String> {
        self.lifecycle.lock().unwrap().push("process");
        Err("connected callback failed".to_owned())
    }

    fn process_element2(
        &mut self,
        _value: &String,
        _context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<()>, String> {
        Ok(Vec::new())
    }

    fn close(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("close");
        Ok(())
    }
}

#[test]
fn connected_process_closes_after_a_callback_fails() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_collection([1_i32]);
    let second = environment.from_collection(Vec::<String>::new());
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let function_lifecycle = Arc::clone(&lifecycle);
    let _observed = first
        .connect(&second)
        .unwrap()
        .process(move || FailingConnectedLifecycle {
            lifecycle: Arc::clone(&function_lifecycle),
        })
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            operator,
            record_index: Some(0),
            message,
            ..
        }) if operator == "CoProcess" && message == "connected callback failed"
    ));
    assert_eq!(*lifecycle.lock().unwrap(), ["open", "process", "close"]);
}

struct WatermarkGate;

impl KeyedProcessFunction<String, String, String> for WatermarkGate {
    fn process_element(
        &mut self,
        value: &String,
        context: &mut KeyedProcessContext<'_, String>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().register_event_time_timer(8);
        Ok(vec![format!("record:{value}")])
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, String>,
    ) -> Result<Vec<String>, String> {
        assert_eq!(context.time_domain(), Some(KeyedTimeDomain::EventTime));
        Ok(vec![format!("timer:{timestamp}")])
    }
}

#[test]
fn connected_map_waits_for_both_input_watermarks_before_forwarding_progress() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp("left".to_owned(), 1)),
        StreamElement::Watermark(Watermark::new(10)),
    ]);
    let second = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp("before".to_owned(), 2)),
        StreamElement::Watermark(Watermark::new(5)),
        StreamElement::Record(StreamRecord::with_timestamp("after".to_owned(), 3)),
        StreamElement::Watermark(Watermark::new(10)),
    ]);
    let observed = first
        .connect(&second)
        .unwrap()
        .map(|value| value.clone(), |value| value.clone())
        .key_by(|_| "all".to_owned())
        .process(|| WatermarkGate)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("record:left".to_owned(), 1),
            StreamRecord::with_timestamp("record:before".to_owned(), 2),
            StreamRecord::with_timestamp("record:after".to_owned(), 3),
            StreamRecord::with_timestamp("timer:8".to_owned(), 8),
        ]
    );
}

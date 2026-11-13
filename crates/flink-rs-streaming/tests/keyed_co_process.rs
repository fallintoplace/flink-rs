// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, KeyedCoProcessFunction, KeyedProcessContext,
    KeyedTimeDomain, OperatorStage, OutputTag, StreamBuildError, StreamElement, StreamNodeKind,
    StreamRecord, ValueStateDescriptor, Watermark,
};

struct SharedInputState {
    total: ValueStateDescriptor<i64>,
    output_tag: OutputTag<String>,
}

impl KeyedCoProcessFunction<char, (char, i64), (char, String), (char, String, i64)>
    for SharedInputState
{
    fn process_element1(
        &mut self,
        value: &(char, i64),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, String, i64)>, String> {
        let total = {
            let mut state = context
                .get_state(&self.total)
                .map_err(|error| error.to_string())?;
            let total = state.value().copied().unwrap_or_default() + value.1;
            state.update(total);
            total
        };
        context.output(&self.output_tag, format!("update:{}:{total}", value.0));
        Ok(Vec::new())
    }

    fn process_element2(
        &mut self,
        value: &(char, String),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, String, i64)>, String> {
        let total = context
            .get_state(&self.total)
            .map_err(|error| error.to_string())?
            .value()
            .copied()
            .unwrap_or_default();
        context.output(&self.output_tag, format!("query:{}", value.1));
        Ok(vec![(*context.current_key(), value.1.clone(), total)])
    }
}

#[test]
fn keyed_co_process_shares_state_and_side_outputs_between_inputs() {
    let environment = ExecutionEnvironment::new();
    let output_tag = OutputTag::<String>::new("co-process-events");
    let left = environment.from_records([
        StreamRecord::with_timestamp(('a', 4), 10),
        StreamRecord::with_timestamp(('b', 7), 30),
        StreamRecord::with_timestamp(('a', 3), 50),
    ]);
    let right = environment.from_records([
        StreamRecord::with_timestamp(('a', "first".to_owned()), 20),
        StreamRecord::with_timestamp(('b', "second".to_owned()), 40),
        StreamRecord::with_timestamp(('a', "third".to_owned()), 60),
    ]);
    let function_tag = output_tag.clone();
    let processed = left
        .connect(&right)
        .unwrap()
        .key_by(|(key, _)| *key, |(key, _)| *key)
        .process(move || SharedInputState {
            total: ValueStateDescriptor::new("total").with_default_value(0),
            output_tag: function_tag.clone(),
        });
    let node_id = processed.node_id();
    let main = processed.collect_records();
    let side = processed.get_side_output(&output_tag).collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        main.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', "first".to_owned(), 4), 20),
            StreamRecord::with_timestamp(('b', "second".to_owned(), 7), 40),
            StreamRecord::with_timestamp(('a', "third".to_owned(), 7), 60),
        ]
    );
    assert_eq!(
        side.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("update:a:4".to_owned(), 10),
            StreamRecord::with_timestamp("query:first".to_owned(), 20),
            StreamRecord::with_timestamp("update:b:7".to_owned(), 30),
            StreamRecord::with_timestamp("query:second".to_owned(), 40),
            StreamRecord::with_timestamp("update:a:7".to_owned(), 50),
            StreamRecord::with_timestamp("query:third".to_owned(), 60),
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
        StreamNodeKind::KeyedCoProcess
    );
    assert_eq!(report.metrics_for(node_id).unwrap().records_in(), 6);
    assert_eq!(report.metrics_for(node_id).unwrap().records_out(), 3);
}

struct WatermarkTimer {
    input_tag: OutputTag<String>,
    timer_tag: OutputTag<i64>,
}

impl KeyedCoProcessFunction<char, (char, i64), (char, String), String> for WatermarkTimer {
    fn process_element1(
        &mut self,
        value: &(char, i64),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        context.output(&self.input_tag, format!("left:{}", value.1));
        context.timer_service().register_event_time_timer(10);
        Ok(Vec::new())
    }

    fn process_element2(
        &mut self,
        value: &(char, String),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        context.output(&self.input_tag, format!("right:{}", value.1));
        Ok(vec![format!("right:{}", value.1)])
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        assert_eq!(context.time_domain(), Some(KeyedTimeDomain::EventTime));
        context.output(&self.timer_tag, timestamp);
        Ok(vec![format!("timer:{timestamp}")])
    }
}

#[test]
fn keyed_co_process_event_timers_wait_for_both_input_watermarks() {
    let environment = ExecutionEnvironment::new();
    let input_tag = OutputTag::<String>::new("input-events");
    let timer_tag = OutputTag::<i64>::new("timer-events");
    let left = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
        StreamElement::Watermark(Watermark::new(10)),
    ]);
    let right = environment.from_elements([
        StreamElement::Record(StreamRecord::with_timestamp(('x', "before".to_owned()), 2)),
        StreamElement::Watermark(Watermark::new(5)),
        StreamElement::Record(StreamRecord::with_timestamp(('x', "after".to_owned()), 3)),
    ]);
    let function_input_tag = input_tag.clone();
    let function_timer_tag = timer_tag.clone();
    let processed = left
        .connect(&right)
        .unwrap()
        .key_by(|(key, _)| *key, |(key, _)| *key)
        .process(move || WatermarkTimer {
            input_tag: function_input_tag.clone(),
            timer_tag: function_timer_tag.clone(),
        });
    let main = processed.collect_records();
    let input_side = processed.get_side_output(&input_tag).collect_records();
    let timer_side = processed.get_side_output(&timer_tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("right:before".to_owned(), 2),
            StreamRecord::with_timestamp("right:after".to_owned(), 3),
            StreamRecord::with_timestamp("timer:10".to_owned(), 10),
        ]
    );
    assert_eq!(
        input_side.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("left:1".to_owned(), 1),
            StreamRecord::with_timestamp("right:before".to_owned(), 2),
            StreamRecord::with_timestamp("right:after".to_owned(), 3),
        ]
    );
    assert_eq!(
        timer_side.values().unwrap(),
        vec![StreamRecord::with_timestamp(10, 10)]
    );
}

struct ProcessingTimer {
    clock: Arc<AtomicI64>,
}

impl KeyedCoProcessFunction<char, (char, i64), (char, String), String> for ProcessingTimer {
    fn process_element1(
        &mut self,
        _value: &(char, i64),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().register_processing_time_timer(5);
        Ok(Vec::new())
    }

    fn process_element2(
        &mut self,
        value: &(char, String),
        _context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        self.clock.store(5, Ordering::SeqCst);
        Ok(vec![format!("right:{}", value.1)])
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        assert_eq!(context.time_domain(), Some(KeyedTimeDomain::ProcessingTime));
        Ok(vec![format!(
            "timer:{timestamp}:{}",
            context.timer_service().current_processing_time()
        )])
    }
}

#[test]
fn keyed_co_process_fires_processing_time_timers_between_input_events() {
    let clock = Arc::new(AtomicI64::new(0));
    let clock_now = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock_now.load(Ordering::SeqCst)
    });
    let function_clock = Arc::clone(&clock);
    let left = environment.from_elements([StreamElement::Record(StreamRecord::new(('x', 1)))]);
    let right = environment.from_elements([StreamElement::Record(StreamRecord::new((
        'x',
        "tick".to_owned(),
    )))]);
    let processed = left
        .connect(&right)
        .unwrap()
        .key_by(|(key, _)| *key, |(key, _)| *key)
        .process(move || ProcessingTimer {
            clock: Arc::clone(&function_clock),
        });
    let observed = processed.collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::new("right:tick".to_owned()),
            StreamRecord::with_timestamp("timer:5:5".to_owned(), 5),
        ]
    );
}

struct DeleteTimerFromSecondInput;

impl KeyedCoProcessFunction<char, (char, i32), (char, i32), String> for DeleteTimerFromSecondInput {
    fn process_element1(
        &mut self,
        _value: &(char, i32),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().register_event_time_timer(10);
        Ok(Vec::new())
    }

    fn process_element2(
        &mut self,
        _value: &(char, i32),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        context.timer_service().delete_event_time_timer(10);
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        _context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        Ok(vec![format!("unexpected:{timestamp}")])
    }
}

#[test]
fn one_input_can_delete_a_timer_registered_by_the_other_input() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_collection([('x', 1)]);
    let second = environment.from_collection([('x', 2)]);
    let processed = first
        .connect(&second)
        .unwrap()
        .key_by(|(key, _)| *key, |(key, _)| *key)
        .process(|| DeleteTimerFromSecondInput);
    let observed = processed.collect_records();

    environment.execute().unwrap();

    assert!(observed.values().unwrap().is_empty());
}

struct EchoBothInputs;

impl KeyedCoProcessFunction<char, (char, i32), (char, i32), String> for EchoBothInputs {
    fn process_element1(
        &mut self,
        value: &(char, i32),
        _context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        Ok(vec![format!("first:{}", value.1)])
    }

    fn process_element2(
        &mut self,
        value: &(char, i32),
        _context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<String>, String> {
        Ok(vec![format!("second:{}", value.1)])
    }
}

#[test]
fn keyed_co_process_can_connect_a_stream_to_itself() {
    let environment = ExecutionEnvironment::new();
    let input = environment.from_collection([('x', 1), ('y', 2)]);
    let processed = input
        .connect(&input)
        .unwrap()
        .key_by(|(key, _)| *key, |(key, _)| *key)
        .process(|| EchoBothInputs);
    let observed = processed.collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::new("first:1".to_owned()),
            StreamRecord::new("second:1".to_owned()),
            StreamRecord::new("first:2".to_owned()),
            StreamRecord::new("second:2".to_owned()),
        ]
    );
}

#[test]
fn connect_rejects_streams_from_different_environments() {
    let first_environment = ExecutionEnvironment::new();
    let second_environment = ExecutionEnvironment::new();
    let first = first_environment.from_collection([1]);
    let second = second_environment.from_collection(["two"]);

    assert!(matches!(
        first.connect(&second),
        Err(StreamBuildError::DifferentEnvironments)
    ));
}

#[test]
fn connected_try_key_by_reports_the_failing_input_record() {
    let environment = ExecutionEnvironment::new();
    let first = environment.from_collection([('x', 1)]);
    let second = environment.from_collection([('x', 2)]);
    let processed = first
        .connect(&second)
        .unwrap()
        .try_key_by(
            |_value| Err::<char, _>("invalid first key"),
            |(key, _)| Ok::<_, &str>(*key),
        )
        .process(|| EchoBothInputs);
    let _sink = processed.sink(|_| Ok::<(), String>(()));

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        error,
        ExecutionError::OperatorFailed {
            operator,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        } if operator == "KeyBy" && message == "invalid first key"
    ));
}

struct FailingFirstInput {
    lifecycle: Arc<Mutex<Vec<&'static str>>>,
}

impl KeyedCoProcessFunction<char, (char, i32), (char, i32), ()> for FailingFirstInput {
    fn open(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("open");
        Ok(())
    }

    fn process_element1(
        &mut self,
        _value: &(char, i32),
        _context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<()>, String> {
        self.lifecycle.lock().unwrap().push("first");
        Err("first input failed".to_owned())
    }

    fn process_element2(
        &mut self,
        _value: &(char, i32),
        _context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<()>, String> {
        self.lifecycle.lock().unwrap().push("second");
        Ok(Vec::new())
    }

    fn close(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("close");
        Ok(())
    }
}

#[test]
fn keyed_co_process_closes_after_an_input_callback_fails() {
    let environment = ExecutionEnvironment::new();
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let function_lifecycle = Arc::clone(&lifecycle);
    let first = environment.from_collection([('x', 1)]);
    let second = environment.from_collection(Vec::<(char, i32)>::new());
    let processed = first
        .connect(&second)
        .unwrap()
        .key_by(|(key, _)| *key, |(key, _)| *key)
        .process(move || FailingFirstInput {
            lifecycle: Arc::clone(&function_lifecycle),
        });
    let _sink = processed.sink(|_| Ok::<(), String>(()));

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        } if message == "first input failed"
    ));
    assert_eq!(*lifecycle.lock().unwrap(), vec!["open", "first", "close"]);
}

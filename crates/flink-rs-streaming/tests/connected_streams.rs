// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, KeyedProcessContext, KeyedProcessFunction,
    KeyedTimeDomain, StreamElement, StreamNodeKind, StreamRecord, Watermark,
};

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

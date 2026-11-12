// SPDX-License-Identifier: MIT OR Apache-2.0
use std::any::type_name;
use std::collections::VecDeque;
use std::time::Duration;

use flink_rs_streaming::{
    AggregateFunction, DataStream, ExecutionEnvironment, ExecutionError, GraphValidationError,
    OutputTag, PollingSource, PollingSourcePoll, StreamElement, StreamRecord,
    TumblingEventTimeWindows, Watermark,
};

struct FormatSum;

impl AggregateFunction<i32, i64, String> for FormatSum {
    fn create_accumulator(&self) -> i64 {
        0
    }
    fn add(&self, value: &i32, accumulator: i64) -> i64 {
        accumulator + i64::from(*value)
    }
    fn get_result(&self, accumulator: &i64) -> String {
        accumulator.to_string()
    }
    fn merge(&self, left: i64, right: i64) -> i64 {
        left + right
    }
}

struct Events(VecDeque<StreamElement<i32>>);

impl PollingSource<i32> for Events {
    fn poll_next(&mut self, _max_wait: Option<Duration>) -> Result<PollingSourcePoll<i32>, String> {
        Ok(self
            .0
            .pop_front()
            .map_or(PollingSourcePoll::Finished, PollingSourcePoll::Event))
    }
}

fn aggregate(
    environment: &ExecutionEnvironment,
    polling: bool,
    tag: &OutputTag<i32>,
) -> DataStream<String> {
    let elements = vec![
        StreamElement::Record(StreamRecord::with_timestamp(1, 1)),
        StreamElement::Watermark(Watermark::new(9)),
        StreamElement::Record(StreamRecord::with_timestamp(7, 2)),
        StreamElement::Record(StreamRecord::with_timestamp(8, 3)),
    ];
    let stream = if polling {
        environment.from_polling_source(move || Events(elements.clone().into()))
    } else {
        environment.from_elements(elements)
    };
    stream
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(tag)
        .aggregate(FormatSum)
}

#[test]
fn window_aggregates_can_select_late_input_with_a_different_main_output_type() {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<i32>::new("late-input");
    let main = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(1, 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(7, 2)),
        ])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&late_tag)
        .aggregate(FormatSum);
    let main_output = main.collect_records();
    let late_output = main.get_side_output(&late_tag).collect_records();
    environment.execute().unwrap();
    assert_eq!(
        main_output.values().unwrap(),
        vec![StreamRecord::with_timestamp("1".to_owned(), 9)]
    );
    assert_eq!(
        late_output.values().unwrap(),
        vec![StreamRecord::with_timestamp(7, 2)]
    );
}

#[test]
fn heterogeneous_side_outputs_work_in_linear_and_branched_bounded_and_polling_graphs() {
    for polling in [false, true] {
        for collect_main in [false, true] {
            let environment = ExecutionEnvironment::new();
            let tag = OutputTag::<i32>::new("late");
            let main = aggregate(&environment, polling, &tag);
            let main_result = collect_main.then(|| main.collect());
            let late = main.get_side_output(&tag);
            let node = late.node_id();
            let result = late.collect_records();
            for _ in 0..2 {
                let report = environment.execute().unwrap();
                assert_eq!(
                    result.values().unwrap(),
                    vec![
                        StreamRecord::with_timestamp(7, 2),
                        StreamRecord::with_timestamp(8, 3)
                    ]
                );
                if let Some(main_result) = &main_result {
                    assert_eq!(main_result.values().unwrap(), vec!["1".to_owned()]);
                }
                let metrics = report.metrics_for(node).unwrap();
                assert_eq!(metrics.records_in(), 2);
                assert_eq!(metrics.records_out(), 2);
            }
        }
    }
}

#[test]
fn a_heterogeneous_side_only_branch_forwards_watermarks_to_downstream_windows() {
    for polling in [false, true] {
        let environment = ExecutionEnvironment::new();
        let tag = OutputTag::<i32>::new("late");
        let output = aggregate(&environment, polling, &tag)
            .get_side_output(&tag)
            .key_by(|_| ())
            .window(TumblingEventTimeWindows::new(100, 0).unwrap())
            .reduce(|left, right| left + right)
            .collect_records();
        environment.execute().unwrap();
        assert_eq!(
            output.values().unwrap(),
            vec![StreamRecord::with_timestamp(15, 99)]
        );
    }
}

#[test]
fn absent_tags_can_have_another_type_and_still_advance_union_watermarks() {
    let environment = ExecutionEnvironment::new();
    let tag = OutputTag::<bool>::new("missing");
    let absent = environment
        .from_records([StreamRecord::with_timestamp("main".to_owned(), 1)])
        .get_side_output(&tag);
    let other = environment.from_records([StreamRecord::with_timestamp(true, 5)]);
    let output = absent
        .union([other])
        .unwrap()
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|left, right| *left || *right)
        .collect_records();
    environment.execute().unwrap();
    assert_eq!(
        output.values().unwrap(),
        vec![StreamRecord::with_timestamp(true, 9)]
    );
}

#[test]
fn declared_late_output_types_are_checked_before_execution_even_without_late_records() {
    for with_records in [false, true] {
        let environment = ExecutionEnvironment::new();
        let original = OutputTag::<i32>::new("late");
        let wrong = OutputTag::<String>::new("late");
        let input = if with_records {
            vec![StreamRecord::with_timestamp(7, 1)]
        } else {
            Vec::new()
        };
        let main = environment
            .from_records(input)
            .key_by(|_| ())
            .window(TumblingEventTimeWindows::new(10, 0).unwrap())
            .side_output_late_data(&original)
            .aggregate(FormatSum);
        let side = main.get_side_output(&wrong);
        let node_id = side.node_id();
        side.collect();
        let error = environment.execution_plan().unwrap_err();
        assert!(
            matches!(error, ExecutionError::InvalidGraph(GraphValidationError::SideOutputTypeMismatch {
            node_id: actual, tag_id, source_type, target_type
        }) if actual == node_id && tag_id == "late" && source_type == type_name::<i32>() && target_type == type_name::<String>())
        );
    }
}

#[test]
fn conflicting_types_for_the_same_unknown_tag_are_rejected() {
    let environment = ExecutionEnvironment::new();
    let main = environment.from_collection([1_i32]);
    main.get_side_output(&OutputTag::<bool>::new("missing"))
        .collect();
    main.get_side_output(&OutputTag::<String>::new("missing"))
        .collect();
    let error = environment.execute().unwrap_err();
    assert!(
        matches!(error, ExecutionError::InvalidGraph(GraphValidationError::SideOutputTypeMismatch { tag_id, source_type, target_type, .. }) if tag_id == "missing" && source_type == type_name::<bool>() && target_type == type_name::<String>())
    );
}

#[test]
fn the_same_tag_id_can_have_different_types_on_different_producers() {
    let environment = ExecutionEnvironment::new();
    let numeric_tag = OutputTag::<i32>::new("shared");
    let numeric = aggregate(&environment, false, &numeric_tag)
        .get_side_output(&numeric_tag)
        .collect();
    let string_tag = OutputTag::<String>::new("shared");
    let strings = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp("first".to_owned(), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp("late".to_owned(), 2)),
        ])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&string_tag)
        .reduce(|left, right| format!("{left}{right}"))
        .get_side_output(&string_tag)
        .collect();
    environment.execute().unwrap();
    assert_eq!(numeric.values().unwrap(), vec![7, 8]);
    assert_eq!(strings.values().unwrap(), vec!["late".to_owned()]);
}

#[test]
fn side_output_tags_are_local_to_the_producer_and_do_not_leak_through_maps() {
    let environment = ExecutionEnvironment::new();
    let tag = OutputTag::<i32>::new("late");
    let main = aggregate(&environment, false, &tag);
    let direct = main.get_side_output(&tag).collect();
    let mapped = main.map(String::len);
    let indirect = mapped.get_side_output(&tag).collect();
    let absent = main
        .get_side_output(&OutputTag::<bool>::new("other"))
        .collect();
    environment.execute().unwrap();
    assert_eq!(direct.values().unwrap(), vec![7, 8]);
    assert!(indirect.values().unwrap().is_empty());
    assert!(absent.values().unwrap().is_empty());
}

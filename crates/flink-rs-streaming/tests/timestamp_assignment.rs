// SPDX-License-Identifier: MIT OR Apache-2.0
use std::collections::VecDeque;
use std::time::Duration;

use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, OutputTag, PollingSource, PollingSourcePoll,
    StreamElement, StreamRecord, TumblingEventTimeWindows, Watermark,
};

struct Events<T>(VecDeque<StreamElement<T>>);

impl<T: Send + Sync + 'static> PollingSource<T> for Events<T> {
    fn poll_next(&mut self, _max_wait: Option<Duration>) -> Result<PollingSourcePoll<T>, String> {
        Ok(self
            .0
            .pop_front()
            .map_or(PollingSourcePoll::Finished, PollingSourcePoll::Event))
    }
}

#[test]
fn assign_timestamps_replaces_existing_timestamps_and_accepts_negative_values() {
    let environment = ExecutionEnvironment::new();
    let assigned = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 5_i64), 100),
            StreamRecord::new(('b', -7_i64)),
        ])
        .assign_timestamps(|(_, timestamp)| *timestamp);
    let assigned_node = assigned.node_id();
    let output = assigned.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        output.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 5_i64), 5),
            StreamRecord::with_timestamp(('b', -7_i64), -7),
        ]
    );
    assert_eq!(
        report
            .plan()
            .graph()
            .nodes()
            .iter()
            .find(|node| node.id() == assigned_node)
            .unwrap()
            .name(),
        "AssignTimestamps"
    );
}

#[test]
fn assigned_timestamps_work_with_bounded_and_polling_event_time_windows() {
    for polling in [false, true] {
        let environment = ExecutionEnvironment::new();
        let elements = vec![
            StreamElement::Record(StreamRecord::new(('a', 1_i64))),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::new(('a', 2_i64))),
            StreamElement::Watermark(Watermark::new(19)),
        ];
        let input = if polling {
            environment.from_polling_source(move || Events(elements.clone().into()))
        } else {
            environment.from_elements(elements)
        };
        let late_tag = OutputTag::<(char, i64)>::new("late");
        let main = input
            .assign_timestamps(|(_, value)| *value)
            .key_by(|(key, _)| *key)
            .window(TumblingEventTimeWindows::new(10, 0).unwrap())
            .side_output_late_data(&late_tag)
            .reduce(|previous, current| (previous.0, previous.1 + current.1));
        let main_output = main.collect_records();
        let late_output = main.get_side_output(&late_tag).collect_records();

        environment.execute().unwrap();

        assert_eq!(
            main_output.values().unwrap(),
            vec![StreamRecord::with_timestamp(('a', 1_i64), 9)]
        );
        assert_eq!(
            late_output.values().unwrap(),
            vec![StreamRecord::with_timestamp(('a', 2_i64), 2)]
        );
    }
}

#[test]
fn try_assign_timestamps_reports_the_rejected_record_index() {
    let environment = ExecutionEnvironment::new();
    let _output = environment
        .from_collection([1_i32, 2])
        .try_assign_timestamps(|value| {
            if *value == 2 {
                Err("invalid event time")
            } else {
                Ok(10)
            }
        })
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            operator,
            record_index: Some(1),
            message,
            ..
        }) if operator == "AssignTimestamps" && message == "invalid event time"
    ));
}

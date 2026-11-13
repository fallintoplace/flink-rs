// SPDX-License-Identifier: MIT OR Apache-2.0
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, IntervalJoinContext, IntervalJoinFunction, OutputTag,
    PollingSource, PollingSourcePoll, StreamBuildError, StreamElement, StreamNodeKind,
    StreamRecord, Watermark,
};

struct Events<T>(VecDeque<StreamElement<T>>);

impl<T: Send + 'static> PollingSource<T> for Events<T> {
    fn poll_next(&mut self, _max_wait: Option<Duration>) -> Result<PollingSourcePoll<T>, String> {
        Ok(self
            .0
            .pop_front()
            .map_or(PollingSourcePoll::Finished, PollingSourcePoll::Event))
    }
}

struct JoinToString {
    timestamps: OutputTag<(i64, i64)>,
}

impl IntervalJoinFunction<(char, &'static str), (char, &'static str), String> for JoinToString {
    fn process_element(
        &mut self,
        left: &(char, &'static str),
        right: &(char, &'static str),
        context: &mut IntervalJoinContext<'_>,
    ) -> Result<Vec<String>, String> {
        let timestamps = (context.left_timestamp(), context.right_timestamp());
        context.output(&self.timestamps, timestamps);
        Ok(vec![format!("{}-{}", left.1, right.1)])
    }
}

fn join_function(timestamps: &OutputTag<(i64, i64)>) -> JoinToString {
    JoinToString {
        timestamps: timestamps.clone(),
    }
}

#[test]
fn interval_join_matches_inclusive_bounds_by_key_and_uses_the_later_timestamp() {
    let environment = ExecutionEnvironment::new();
    let timestamp_tag = OutputTag::<(i64, i64)>::new("pair-timestamps");
    let left = environment
        .from_records([
            StreamRecord::with_timestamp(('a', "L10"), 10),
            StreamRecord::with_timestamp(('a', "L30"), 30),
        ])
        .key_by(|(key, _)| *key);
    let right = environment
        .from_records([
            StreamRecord::with_timestamp(('a', "R8"), 8),
            StreamRecord::with_timestamp(('a', "R15"), 15),
            StreamRecord::with_timestamp(('a', "R7"), 7),
            StreamRecord::with_timestamp(('a', "R16"), 16),
            StreamRecord::with_timestamp(('a', "R35"), 35),
            StreamRecord::with_timestamp(('a', "R36"), 36),
            StreamRecord::with_timestamp(('b', "other-key"), 15),
        ])
        .key_by(|(key, _)| *key);
    let function_timestamp_tag = timestamp_tag.clone();
    let joined = left
        .interval_join(&right)
        .unwrap()
        .between(-2, 5)
        .unwrap()
        .process(move || join_function(&function_timestamp_tag));
    let join_node = joined.node_id();
    let values = joined.collect_records();
    let timestamps = joined.get_side_output(&timestamp_tag).collect_records();

    let report = environment.execute().unwrap();

    let mut actual = values.values().unwrap();
    actual.sort_by_key(|record| record.value().clone());
    assert_eq!(
        actual,
        vec![
            StreamRecord::with_timestamp("L10-R15".to_owned(), 15),
            StreamRecord::with_timestamp("L10-R8".to_owned(), 10),
            StreamRecord::with_timestamp("L30-R35".to_owned(), 35),
        ]
    );

    let mut actual_timestamps = timestamps.values().unwrap();
    actual_timestamps.sort_by_key(|record| *record.value());
    assert_eq!(
        actual_timestamps,
        vec![
            StreamRecord::with_timestamp((10, 8), 10),
            StreamRecord::with_timestamp((10, 15), 15),
            StreamRecord::with_timestamp((30, 35), 35),
        ]
    );
    assert_eq!(
        report
            .plan()
            .graph()
            .nodes()
            .iter()
            .find(|node| node.id() == join_node)
            .unwrap()
            .kind(),
        StreamNodeKind::IntervalJoin
    );
}

#[test]
fn interval_join_excludes_configured_boundaries() {
    let environment = ExecutionEnvironment::new();
    let timestamps = OutputTag::<(i64, i64)>::new("unused-timestamps");
    let left = environment
        .from_records([StreamRecord::with_timestamp(('k', "L"), 100)])
        .key_by(|(key, _)| *key);
    let right = environment
        .from_records([
            StreamRecord::with_timestamp(('k', "lower"), 98),
            StreamRecord::with_timestamp(('k', "inside-lower"), 99),
            StreamRecord::with_timestamp(('k', "inside"), 100),
            StreamRecord::with_timestamp(('k', "inside-upper"), 102),
            StreamRecord::with_timestamp(('k', "upper"), 103),
        ])
        .key_by(|(key, _)| *key);
    let values = left
        .interval_join(&right)
        .unwrap()
        .between(-2, 3)
        .unwrap()
        .lower_bound_exclusive()
        .upper_bound_exclusive()
        .process(move || join_function(&timestamps))
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        values.values().unwrap(),
        vec![
            "L-inside-lower".to_owned(),
            "L-inside".to_owned(),
            "L-inside-upper".to_owned(),
        ]
    );
}

#[test]
fn interval_join_emits_all_duplicate_timestamp_pairs() {
    let environment = ExecutionEnvironment::new();
    let timestamps = OutputTag::<(i64, i64)>::new("unused-timestamps");
    let left = environment
        .from_records([
            StreamRecord::with_timestamp(('k', "L1"), 10),
            StreamRecord::with_timestamp(('k', "L2"), 10),
        ])
        .key_by(|(key, _)| *key);
    let right = environment
        .from_records([
            StreamRecord::with_timestamp(('k', "R1"), 10),
            StreamRecord::with_timestamp(('k', "R2"), 10),
            StreamRecord::with_timestamp(('k', "R3"), 10),
        ])
        .key_by(|(key, _)| *key);
    let values = left
        .interval_join(&right)
        .unwrap()
        .between(0, 0)
        .unwrap()
        .process(move || join_function(&timestamps))
        .collect();

    environment.execute().unwrap();

    let mut actual = values.values().unwrap();
    actual.sort();
    assert_eq!(
        actual,
        vec![
            "L1-R1".to_owned(),
            "L1-R2".to_owned(),
            "L1-R3".to_owned(),
            "L2-R1".to_owned(),
            "L2-R2".to_owned(),
            "L2-R3".to_owned(),
        ]
    );
}

#[test]
fn interval_join_matches_when_the_right_record_arrives_first() {
    let environment = ExecutionEnvironment::new();
    let timestamps = OutputTag::<(i64, i64)>::new("unused-timestamps");
    let right = environment
        .from_records([StreamRecord::with_timestamp(('k', "R"), 12)])
        .key_by(|(key, _)| *key);
    let left = environment
        .from_records([StreamRecord::with_timestamp(('k', "L"), 10)])
        .key_by(|(key, _)| *key);
    let values = left
        .interval_join(&right)
        .unwrap()
        .between(2, 2)
        .unwrap()
        .process(move || join_function(&timestamps))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        values.values().unwrap(),
        vec![StreamRecord::with_timestamp("L-R".to_owned(), 12)]
    );
}

#[test]
fn interval_join_sends_late_records_to_input_specific_side_outputs() {
    let environment = ExecutionEnvironment::new();
    let left_late_tag = OutputTag::<(char, &'static str)>::new("left-late");
    let right_late_tag = OutputTag::<(char, &'static str)>::new("right-late");
    let timestamps = OutputTag::<(i64, i64)>::new("unused-timestamps");
    let left_events = vec![
        StreamElement::Record(StreamRecord::with_timestamp(('k', "L"), 10)),
        StreamElement::Watermark(Watermark::new(20)),
        StreamElement::Record(StreamRecord::with_timestamp(('k', "late-L"), 19)),
    ];
    let left = environment
        .from_polling_source(move || Events(left_events.clone().into()))
        .key_by(|(key, _)| *key);
    let right_events = vec![
        StreamElement::Record(StreamRecord::with_timestamp(('k', "R"), 10)),
        StreamElement::Watermark(Watermark::new(20)),
        StreamElement::Record(StreamRecord::with_timestamp(('k', "late-R"), 19)),
    ];
    let right = environment
        .from_polling_source(move || Events(right_events.clone().into()))
        .key_by(|(key, _)| *key);
    let joined = left
        .interval_join(&right)
        .unwrap()
        .between(0, 0)
        .unwrap()
        .left_late_data_output(&left_late_tag)
        .right_late_data_output(&right_late_tag)
        .process(move || join_function(&timestamps));
    let join_node = joined.node_id();
    let values = joined.collect_records();
    let left_late = joined.get_side_output(&left_late_tag).collect_records();
    let right_late = joined.get_side_output(&right_late_tag).collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        values.values().unwrap(),
        vec![StreamRecord::with_timestamp("L-R".to_owned(), 10)]
    );
    assert_eq!(
        left_late.values().unwrap(),
        vec![StreamRecord::with_timestamp(('k', "late-L"), 19)]
    );
    assert_eq!(
        right_late.values().unwrap(),
        vec![StreamRecord::with_timestamp(('k', "late-R"), 19)]
    );
    assert_eq!(
        report
            .metrics_for(join_node)
            .unwrap()
            .late_records_dropped(),
        0
    );
}

#[test]
fn interval_join_counts_late_records_dropped_when_no_side_output_is_configured() {
    let environment = ExecutionEnvironment::new();
    let left_events = vec![
        StreamElement::Record(StreamRecord::with_timestamp(('k', "L"), 10)),
        StreamElement::Watermark(Watermark::new(20)),
        StreamElement::Record(StreamRecord::with_timestamp(('k', "late"), 19)),
    ];
    let left = environment
        .from_polling_source(move || Events(left_events.clone().into()))
        .key_by(|(key, _)| *key);
    let right_events = vec![
        StreamElement::Record(StreamRecord::with_timestamp(('k', "R"), 10)),
        StreamElement::Watermark(Watermark::new(20)),
    ];
    let right = environment
        .from_polling_source(move || Events(right_events.clone().into()))
        .key_by(|(key, _)| *key);
    let timestamps = OutputTag::<(i64, i64)>::new("unused-timestamps");
    let joined = left
        .interval_join(&right)
        .unwrap()
        .between(0, 0)
        .unwrap()
        .process(move || join_function(&timestamps));
    let join_node = joined.node_id();
    joined.collect();

    let report = environment.execute().unwrap();

    assert_eq!(
        report
            .metrics_for(join_node)
            .unwrap()
            .late_records_dropped(),
        1
    );
}

#[test]
fn interval_join_uses_wide_timestamp_math_at_the_i64_boundary() {
    let environment = ExecutionEnvironment::new();
    let timestamps = OutputTag::<(i64, i64)>::new("unused-timestamps");
    let left = environment
        .from_records([StreamRecord::with_timestamp(('k', "L"), i64::MAX - 1)])
        .key_by(|(key, _)| *key);
    let right = environment
        .from_records([StreamRecord::with_timestamp(('k', "R"), i64::MAX)])
        .key_by(|(key, _)| *key);
    let values = left
        .interval_join(&right)
        .unwrap()
        .between(0, 1)
        .unwrap()
        .process(move || join_function(&timestamps))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        values.values().unwrap(),
        vec![StreamRecord::with_timestamp("L-R".to_owned(), i64::MAX)]
    );
}

#[test]
fn interval_join_rejects_missing_timestamps_and_reversed_bounds() {
    let environment = ExecutionEnvironment::new();
    let left = environment
        .from_collection([('k', "L")])
        .key_by(|(key, _)| *key);
    let right = environment
        .from_records([StreamRecord::with_timestamp(('k', "R"), 10)])
        .key_by(|(key, _)| *key);
    let error = match left.interval_join(&right).unwrap().between(2, 1) {
        Ok(_) => panic!("reversed interval bounds should fail"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        flink_rs_streaming::IntervalJoinError::LowerBoundAfterUpperBound {
            lower_bound_ms: 2,
            upper_bound_ms: 1
        }
    ));

    let timestamps = OutputTag::<(i64, i64)>::new("unused-timestamps");
    let joined = left
        .interval_join(&right)
        .unwrap()
        .between(0, 0)
        .unwrap()
        .process(move || join_function(&timestamps));
    let join_node = joined.node_id();
    joined.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            record_index: Some(0),
            message,
            ..
        }) if node_id == join_node && message.contains("requires timestamps")
    ));
}

#[test]
fn interval_join_rejects_streams_from_different_environments() {
    let left_environment = ExecutionEnvironment::new();
    let right_environment = ExecutionEnvironment::new();
    let left = left_environment
        .from_records([StreamRecord::with_timestamp(('k', "L"), 10)])
        .key_by(|(key, _)| *key);
    let right = right_environment
        .from_records([StreamRecord::with_timestamp(('k', "R"), 10)])
        .key_by(|(key, _)| *key);

    assert!(matches!(
        left.interval_join(&right),
        Err(StreamBuildError::DifferentEnvironments)
    ));
}

struct FailingJoin {
    closed: Arc<AtomicBool>,
}

impl IntervalJoinFunction<(char, i32), (char, i32), i32> for FailingJoin {
    fn process_element(
        &mut self,
        _left: &(char, i32),
        _right: &(char, i32),
        _context: &mut IntervalJoinContext<'_>,
    ) -> Result<Vec<i32>, String> {
        Err("join failed".to_owned())
    }

    fn close(&mut self) -> Result<(), String> {
        self.closed.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn interval_join_closes_its_function_after_a_pair_callback_fails() {
    let environment = ExecutionEnvironment::new();
    let closed = Arc::new(AtomicBool::new(false));
    let left = environment
        .from_records([StreamRecord::with_timestamp(('k', 1), 10)])
        .key_by(|(key, _)| *key);
    let right = environment
        .from_records([StreamRecord::with_timestamp(('k', 2), 10)])
        .key_by(|(key, _)| *key);
    let function_closed = Arc::clone(&closed);
    let joined = left
        .interval_join(&right)
        .unwrap()
        .between(0, 0)
        .unwrap()
        .process(move || FailingJoin {
            closed: Arc::clone(&function_closed),
        });
    joined.collect();

    assert!(environment.execute().is_err());
    assert!(closed.load(Ordering::SeqCst));
}

// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;

use flink_rs_core::StreamRecord;
use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, GraphValidationError, OperatorStage, SinkFunction,
    StreamNodeKind,
};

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
fn union_merges_streams_in_argument_order_and_keeps_timestamps() {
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
fn union_with_a_repeated_input_duplicates_its_records() {
    let environment = ExecutionEnvironment::new();
    let source = environment.from_collection([7, 8]);
    let collected = source
        .union([source.clone(), source.clone()])
        .unwrap()
        .collect();

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![7, 8, 7, 8, 7, 8]);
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
    mapped.collect();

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
    assert!(collected.values().unwrap().is_empty());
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

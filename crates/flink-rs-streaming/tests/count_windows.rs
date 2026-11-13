// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{
    AggregateFunction, CountWindowConfigurationError, ExecutionEnvironment, ExecutionError,
    OperatorStage, RichReduceFunction, StreamRecord,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn tumbling_count_windows_keep_state_per_key_and_drop_the_final_partial_window() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([('a', 1), ('b', 10), ('a', 2), ('b', 20), ('a', 3)])
        .key_by(|(key, _)| *key)
        .count_window(2)
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 3), i64::MAX),
            StreamRecord::with_timestamp(('b', 30), i64::MAX),
        ]
    );
}

#[test]
fn sliding_count_windows_fire_per_key_and_include_partial_startup_windows() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([
            ('a', 1),
            ('b', 10),
            ('a', 2),
            ('b', 20),
            ('a', 3),
            ('a', 4),
            ('b', 30),
            ('b', 40),
        ])
        .key_by(|(key, _)| *key)
        .count_window_with_slide(3, 2)
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 3), i64::MAX),
            StreamRecord::with_timestamp(('b', 30), i64::MAX),
            StreamRecord::with_timestamp(('a', 9), i64::MAX),
            StreamRecord::with_timestamp(('b', 90), i64::MAX),
        ]
    );
}

#[test]
fn sliding_count_windows_evict_values_when_the_slide_is_larger_than_the_size() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection(1..=7)
        .key_by(|_| ())
        .count_window_with_slide(2, 3)
        .unwrap()
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(5, i64::MAX),
            StreamRecord::with_timestamp(11, i64::MAX),
        ]
    );
}

#[test]
fn count_window_aggregate_uses_its_accumulator_and_result_types() {
    struct Average;

    impl AggregateFunction<i32, (i64, usize), f64> for Average {
        fn create_accumulator(&self) -> (i64, usize) {
            (0, 0)
        }

        fn add(&self, value: &i32, mut accumulator: (i64, usize)) -> (i64, usize) {
            accumulator.0 += i64::from(*value);
            accumulator.1 += 1;
            accumulator
        }

        fn get_result(&self, accumulator: &(i64, usize)) -> f64 {
            accumulator.0 as f64 / accumulator.1 as f64
        }

        fn merge(&self, left: (i64, usize), right: (i64, usize)) -> (i64, usize) {
            (left.0 + right.0, left.1 + right.1)
        }
    }

    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 3, 5, 7])
        .key_by(|_| ())
        .count_window_with_slide(3, 2)
        .unwrap()
        .aggregate(Average)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(2.0, i64::MAX),
            StreamRecord::with_timestamp(5.0, i64::MAX),
        ]
    );
}

#[test]
fn count_windows_reject_zero_size_and_zero_slide() {
    let environment = ExecutionEnvironment::new();
    let keyed = environment.from_collection([1]).key_by(|_| ());

    assert!(matches!(
        keyed.count_window(0),
        Err(CountWindowConfigurationError::InvalidWindowSize)
    ));
    assert!(matches!(
        keyed.count_window_with_slide(2, 0),
        Err(CountWindowConfigurationError::InvalidSlide)
    ));
}

#[test]
fn fallible_count_window_reducer_reports_the_triggering_record_index() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2])
        .key_by(|_| ())
        .count_window(2)
        .unwrap()
        .try_reduce(|_, _| Err::<i32, _>("cannot reduce this window"));
    let node_id = result.node_id();
    result.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if failed_node == node_id && message == "cannot reduce this window"
    ));
}

#[test]
fn rich_count_window_reducer_runs_once_per_execution_lifecycle() {
    struct Reducer {
        open_calls: Arc<AtomicUsize>,
        reduce_calls: Arc<AtomicUsize>,
        close_calls: Arc<AtomicUsize>,
    }

    impl RichReduceFunction<i32> for Reducer {
        fn open(&mut self) -> Result<(), String> {
            self.open_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        fn reduce(&mut self, previous: &i32, current: &i32) -> Result<i32, String> {
            self.reduce_calls.fetch_add(1, Ordering::Relaxed);
            Ok(previous + current)
        }

        fn close(&mut self) -> Result<(), String> {
            self.close_calls.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let open_calls = Arc::new(AtomicUsize::new(0));
    let reduce_calls = Arc::new(AtomicUsize::new(0));
    let close_calls = Arc::new(AtomicUsize::new(0));
    let result = environment
        .from_collection([1, 2, 3, 4])
        .key_by(|_| ())
        .count_window(2)
        .unwrap()
        .reduce_rich({
            let open_calls = Arc::clone(&open_calls);
            let reduce_calls = Arc::clone(&reduce_calls);
            let close_calls = Arc::clone(&close_calls);
            move || Reducer {
                open_calls: Arc::clone(&open_calls),
                reduce_calls: Arc::clone(&reduce_calls),
                close_calls: Arc::clone(&close_calls),
            }
        });
    let values = result.collect_records();

    environment.execute().unwrap();

    assert_eq!(
        values.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(3, i64::MAX),
            StreamRecord::with_timestamp(7, i64::MAX),
        ]
    );
    assert_eq!(open_calls.load(Ordering::Relaxed), 1);
    assert_eq!(reduce_calls.load(Ordering::Relaxed), 2);
    assert_eq!(close_calls.load(Ordering::Relaxed), 1);
}

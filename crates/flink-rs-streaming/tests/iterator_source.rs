// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, GlobalWindows, OperatorStage, StreamRecord,
};

#[test]
fn iterator_source_is_lazy_and_builds_fresh_values_for_each_execution() {
    let environment = ExecutionEnvironment::new();
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let source_factory_calls = Arc::clone(&factory_calls);
    let generated_values = Arc::new(AtomicUsize::new(0));
    let source_generated_values = Arc::clone(&generated_values);
    let collected = environment
        .from_iter_source(move || {
            source_factory_calls.fetch_add(1, Ordering::Relaxed);
            let generated_values = Arc::clone(&source_generated_values);
            (0..3).inspect(move |_| {
                generated_values.fetch_add(1, Ordering::Relaxed);
            })
        })
        .collect_records();

    assert_eq!(factory_calls.load(Ordering::Relaxed), 0);
    assert_eq!(generated_values.load(Ordering::Relaxed), 0);

    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::Relaxed), 1);
    assert_eq!(generated_values.load(Ordering::Relaxed), 3);
    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::new(0),
            StreamRecord::new(1),
            StreamRecord::new(2)
        ]
    );

    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::Relaxed), 2);
    assert_eq!(generated_values.load(Ordering::Relaxed), 6);
    assert_eq!(
        collected.values().unwrap(),
        vec![
            StreamRecord::new(0),
            StreamRecord::new(1),
            StreamRecord::new(2)
        ]
    );
}

#[test]
fn iterator_source_accepts_non_clone_values() {
    struct NotClone(String);

    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_iter_source(|| [NotClone("first".to_owned()), NotClone("second".to_owned())])
        .map(|value| value.0.clone())
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec!["first".to_owned(), "second".to_owned()]
    );
}

#[test]
fn iterator_source_only_requires_the_iterator_to_be_send() {
    struct LocalValues(std::rc::Rc<()>);

    impl IntoIterator for LocalValues {
        type Item = i32;
        type IntoIter = std::ops::Range<i32>;

        fn into_iter(self) -> Self::IntoIter {
            let _local_state = self.0;
            0..2
        }
    }

    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_iter_source(|| LocalValues(std::rc::Rc::new(())))
        .collect();

    environment.execute().unwrap();

    assert_eq!(collected.values().unwrap(), vec![0, 1]);
}

#[test]
fn empty_iterator_source_finishes_without_records() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_iter_source(std::iter::empty::<i32>)
        .collect();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
}

#[test]
fn iterator_source_emits_its_final_watermark() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_iter_source(|| [('a', 2), ('a', 3)])
        .key_by(|(key, _)| *key)
        .window(GlobalWindows::with_end_of_stream_trigger())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp(('a', 5), i64::MAX)]
    );
}

#[test]
fn iterator_source_factory_panics_are_reported_as_operator_failures() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_iter_source(|| -> std::iter::Empty<i32> { panic!("source factory failed") })
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            operator,
            stage: OperatorStage::Process,
            message,
            ..
        }) if operator == "IteratorSource" && message.contains("source factory failed")
    ));
}

#[test]
fn iterator_panics_are_reported_as_operator_failures() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_iter_source(|| {
            std::iter::from_fn(|| -> Option<i32> { panic!("iterator next failed") })
        })
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            operator,
            stage: OperatorStage::Process,
            message,
            ..
        }) if operator == "IteratorSource" && message.contains("iterator next failed")
    ));
}

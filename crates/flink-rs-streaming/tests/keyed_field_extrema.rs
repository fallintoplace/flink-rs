use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use flink_rs_core::{StreamElement, StreamRecord};
use flink_rs_streaming::{ExecutionEnvironment, ExecutionError, OperatorStage};

#[derive(Debug, Eq, PartialEq)]
struct MinRow {
    key: char,
    score: i32,
    label: String,
}

#[test]
fn keyed_min_field_updates_only_the_minimum_and_keeps_input_timestamps() {
    let environment = ExecutionEnvironment::new();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observed_for_sink = Arc::clone(&observed);
    environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(
                MinRow {
                    key: 'a',
                    score: 8,
                    label: "a-first".to_owned(),
                },
                10,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                MinRow {
                    key: 'b',
                    score: 4,
                    label: "b-first".to_owned(),
                },
                20,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                MinRow {
                    key: 'a',
                    score: 3,
                    label: "a-lower".to_owned(),
                },
                30,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                MinRow {
                    key: 'a',
                    score: 5,
                    label: "a-higher".to_owned(),
                },
                40,
            )),
        ])
        .key_by(|row| row.key)
        .min_field(
            |row| row.score,
            |previous, score| MinRow {
                key: previous.key,
                score,
                label: previous.label.clone(),
            },
        )
        .sink_with_timestamp(move |row, timestamp| {
            observed_for_sink.lock().unwrap().push((
                row.key,
                row.score,
                row.label.clone(),
                timestamp,
            ));
            Ok::<_, &'static str>(())
        });

    environment.execute().unwrap();

    assert_eq!(
        *observed.lock().unwrap(),
        vec![
            ('a', 8, "a-first".to_owned(), Some(10)),
            ('b', 4, "b-first".to_owned(), Some(20)),
            ('a', 3, "a-first".to_owned(), Some(30)),
            ('a', 3, "a-first".to_owned(), Some(40)),
        ]
    );
}

#[derive(Debug, Eq, PartialEq)]
struct MaxRow {
    key: char,
    score: i32,
    label: &'static str,
}

#[test]
fn keyed_max_field_updates_the_selected_value_on_ties() {
    let environment = ExecutionEnvironment::new();
    let update_count = Arc::new(AtomicUsize::new(0));
    let update_count_for_fn = Arc::clone(&update_count);
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observed_for_sink = Arc::clone(&observed);
    environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(
                MaxRow {
                    key: 'x',
                    score: 2,
                    label: "first",
                },
                1,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                MaxRow {
                    key: 'x',
                    score: 7,
                    label: "higher",
                },
                2,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                MaxRow {
                    key: 'x',
                    score: 7,
                    label: "tie",
                },
                3,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                MaxRow {
                    key: 'x',
                    score: 1,
                    label: "lower",
                },
                4,
            )),
        ])
        .key_by(|row| row.key)
        .max_field(
            |row| row.score,
            move |previous, score| {
                update_count_for_fn.fetch_add(1, Ordering::SeqCst);
                MaxRow {
                    key: previous.key,
                    score,
                    label: previous.label,
                }
            },
        )
        .sink_with_timestamp(move |row, timestamp| {
            observed_for_sink
                .lock()
                .unwrap()
                .push((row.key, row.score, row.label, timestamp));
            Ok::<_, &'static str>(())
        });

    environment.execute().unwrap();

    assert_eq!(
        *observed.lock().unwrap(),
        vec![
            ('x', 2, "first", Some(1)),
            ('x', 7, "first", Some(2)),
            ('x', 7, "first", Some(3)),
            ('x', 7, "first", Some(4)),
        ]
    );
    assert_eq!(update_count.load(Ordering::SeqCst), 3);
}

#[test]
fn try_min_field_reports_selector_errors_at_the_current_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([('x', 4), ('x', -1)])
        .key_by(|(key, _)| *key)
        .try_min_field(
            |value| {
                if value.1 < 0 {
                    Err("negative score")
                } else {
                    Ok(value.1)
                }
            },
            |previous, minimum| Ok::<_, &'static str>((previous.0, minimum)),
        )
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message == "negative score"
    ));
}

#[test]
fn try_max_field_reports_update_errors_at_the_current_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([('x', 3), ('x', 5)])
        .key_by(|(key, _)| *key)
        .try_max_field(
            |value| Ok::<_, &'static str>(value.1),
            |previous, maximum| {
                if maximum == 5 {
                    Err("update failed")
                } else {
                    Ok((previous.0, maximum))
                }
            },
        )
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message == "update failed"
    ));
}

#[derive(Clone, Debug)]
struct RankedScore {
    rank: i32,
    value: &'static str,
}

impl PartialEq for RankedScore {
    fn eq(&self, other: &Self) -> bool {
        self.rank == other.rank
    }
}

impl Eq for RankedScore {}

impl PartialOrd for RankedScore {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for RankedScore {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.rank.cmp(&other.rank)
    }
}

#[derive(Debug, Eq, PartialEq)]
struct TieRow {
    key: char,
    score: RankedScore,
    payload: &'static str,
}

#[test]
fn keyed_min_field_uses_the_current_field_value_on_equal_ranks() {
    let environment = ExecutionEnvironment::new();
    let observed = Arc::new(Mutex::new(Vec::new()));
    let observed_for_sink = Arc::clone(&observed);
    environment
        .from_collection([
            TieRow {
                key: 'x',
                score: RankedScore {
                    rank: 5,
                    value: "first-score",
                },
                payload: "first-payload",
            },
            TieRow {
                key: 'x',
                score: RankedScore {
                    rank: 5,
                    value: "tied-score",
                },
                payload: "tied-payload",
            },
            TieRow {
                key: 'x',
                score: RankedScore {
                    rank: 8,
                    value: "higher-score",
                },
                payload: "higher-payload",
            },
        ])
        .key_by(|row| row.key)
        .min_field(
            |row| row.score.clone(),
            |previous, score| TieRow {
                key: previous.key,
                score,
                payload: previous.payload,
            },
        )
        .sink(move |row| {
            observed_for_sink
                .lock()
                .unwrap()
                .push((row.score.rank, row.score.value, row.payload));
            Ok::<_, &'static str>(())
        });

    environment.execute().unwrap();

    assert_eq!(
        *observed.lock().unwrap(),
        vec![
            (5, "first-score", "first-payload"),
            (5, "tied-score", "first-payload"),
            (5, "tied-score", "first-payload"),
        ]
    );
}

#[test]
fn try_min_field_reports_selector_errors_on_the_first_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([('x', -1)])
        .key_by(|(key, _)| *key)
        .try_min_field(
            |value| {
                if value.1 < 0 {
                    Err("negative first score")
                } else {
                    Ok(value.1)
                }
            },
            |previous, minimum| Ok::<_, &'static str>((previous.0, minimum)),
        )
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if message == "negative first score"
    ));
}

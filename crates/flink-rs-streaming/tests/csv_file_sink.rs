// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use flink_rs_streaming::{ExecutionEnvironment, ExecutionError, OperatorStage, StreamRecord};
use serde::{Deserialize, Serialize};

static NEXT_TEMP_DIR: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("flink_rs_csv_sink_{}_{}", std::process::id(), id));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Sale {
    item: String,
    quantity: u32,
    note: String,
}

fn sale(item: &str, quantity: u32, note: &str) -> Sale {
    Sale {
        item: item.to_owned(),
        quantity,
        note: note.to_owned(),
    }
}

#[test]
fn csv_file_sink_writes_struct_headers_and_quoted_fields() {
    let temp = TempDir::new();
    let path = temp.path().join("nested/sales.csv");
    let expected = vec![
        sale("Acme, Inc.", 3, "said \"hi\"\nthen"),
        sale("tea", 4, "fresh"),
    ];
    let environment = ExecutionEnvironment::new();
    environment
        .from_records([
            StreamRecord::with_timestamp(expected[0].clone(), 10),
            StreamRecord::new(expected[1].clone()),
        ])
        .write_csv_file(path.clone());

    environment.execute().unwrap();

    let text = fs::read_to_string(&path).unwrap();
    assert!(text.starts_with("item,quantity,note\n"));
    assert!(text.contains("\"Acme, Inc.\""));
    assert!(text.contains("\"said \"\"hi\"\"\nthen\""));
    let mut reader = csv::Reader::from_path(&path).unwrap();
    let rows = reader
        .deserialize::<Sale>()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(rows, expected);

    let read_environment = ExecutionEnvironment::new();
    let records = read_environment
        .from_csv_file::<Sale>(path.clone())
        .collect_records();
    read_environment.execute().unwrap();
    assert_eq!(
        records.values().unwrap(),
        expected
            .into_iter()
            .map(StreamRecord::new)
            .collect::<Vec<_>>()
    );
}

#[test]
fn csv_file_sink_writes_tuples_without_headers_when_requested() {
    let temp = TempDir::new();
    let path = temp.path().join("sales.csv");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([("tea".to_owned(), 3_u32), ("coffee".to_owned(), 2)])
        .write_csv_file_without_headers(path.clone());

    environment.execute().unwrap();

    assert_eq!(fs::read_to_string(path).unwrap(), "tea,3\ncoffee,2\n");
}

#[test]
fn empty_csv_file_sink_creates_an_empty_file() {
    let temp = TempDir::new();
    let path = temp.path().join("empty.csv");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(Vec::<Sale>::new())
        .write_csv_file(path.clone());

    environment.execute().unwrap();

    assert!(fs::read(path).unwrap().is_empty());
}

#[test]
fn csv_file_sink_truncates_the_file_on_each_execution() {
    let temp = TempDir::new();
    let path = temp.path().join("sales.csv");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([sale("tea", 3, "fresh")])
        .write_csv_file(path.clone());

    environment.execute().unwrap();
    fs::write(&path, "stale data that should be removed\n").unwrap();
    environment.execute().unwrap();

    let mut reader = csv::Reader::from_path(path).unwrap();
    let rows = reader
        .deserialize::<Sale>()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(rows, vec![sale("tea", 3, "fresh")]);
}

#[test]
fn csv_file_sink_reports_open_errors_with_the_output_path() {
    let temp = TempDir::new();
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([sale("tea", 3, "fresh")])
        .write_csv_file(temp.path());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            ..
        }
    ));
    assert!(error.to_string().contains("CSV output"));
}

struct PartialSerialization;

impl Serialize for PartialSerialization {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeStruct;

        let mut state = serializer.serialize_struct("PartialSerialization", 2)?;
        state.serialize_field("first", "partial")?;
        Err(serde::ser::Error::custom(
            "intentional serialization failure",
        ))
    }
}

#[test]
fn csv_file_sink_does_not_write_a_partial_row_after_serialization_fails() {
    let temp = TempDir::new();
    let path = temp.path().join("partial.csv");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([PartialSerialization])
        .write_csv_file_without_headers(&path);

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert!(
        error
            .to_string()
            .contains("intentional serialization failure")
    );
    assert_eq!(fs::read(path).unwrap(), b"");
}

#[test]
fn csv_file_sink_flushes_completed_records_when_upstream_fails() {
    let temp = TempDir::new();
    let path = temp.path().join("partial.csv");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([sale("tea", 1, "fresh"), sale("coffee", 2, "dark")])
        .try_map(|value| {
            if value.quantity == 2 {
                Err("stop before writing the second row")
            } else {
                Ok(value.clone())
            }
        })
        .write_csv_file(path.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    let mut reader = csv::Reader::from_path(path).unwrap();
    let rows = reader
        .deserialize::<Sale>()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(rows, vec![sale("tea", 1, "fresh")]);
}

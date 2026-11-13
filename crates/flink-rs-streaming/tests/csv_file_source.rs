// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use flink_rs_streaming::{ExecutionEnvironment, ExecutionError, OperatorStage};
use serde::Deserialize;

static NEXT_TEMP_DIR: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("flink_rs_csv_source_{}_{}", std::process::id(), id));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }

    fn write(&self, name: &str, contents: impl AsRef<[u8]>) -> PathBuf {
        let path = self.0.join(name);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(&path, contents).unwrap();
        path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
struct Sale {
    item: String,
    quantity: u32,
    note: String,
}

#[test]
fn csv_file_source_deserializes_header_names_and_quoted_multiline_fields() {
    let temp = TempDir::new();
    let path = temp.write(
        "sales.csv",
        b"quantity,note,item\r\n3,\"said \"\"hi\"\"\",\"Acme, Inc.\"\r\n4,ok,\"multi\nline\"\r\n",
    );
    let environment = ExecutionEnvironment::new();
    let records = environment.from_csv_file::<Sale>(path).collect_records();

    environment.execute().unwrap();

    let records = records.values().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.value().clone())
            .collect::<Vec<_>>(),
        vec![
            Sale {
                item: "Acme, Inc.".to_owned(),
                quantity: 3,
                note: "said \"hi\"".to_owned(),
            },
            Sale {
                item: "multi\nline".to_owned(),
                quantity: 4,
                note: "ok".to_owned(),
            },
        ]
    );
    assert!(records.iter().all(|record| record.timestamp().is_none()));
}

#[test]
fn csv_file_source_reads_rows_by_field_order_without_headers() {
    let temp = TempDir::new();
    let path = temp.write("sales.csv", "first,3\nsecond,4\n");
    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_csv_file_without_headers::<(String, u32)>(path)
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        records.values().unwrap(),
        vec![("first".to_owned(), 3), ("second".to_owned(), 4)]
    );
}

#[test]
fn csv_file_source_returns_no_rows_for_empty_and_header_only_files() {
    let temp = TempDir::new();
    let empty = temp.write("empty.csv", b"");
    let header_only = temp.write("header.csv", "item,quantity,note\n");
    let environment = ExecutionEnvironment::new();
    let empty_records = environment.from_csv_file::<Sale>(empty).collect();
    let header_records = environment.from_csv_file::<Sale>(header_only).collect();

    environment.execute().unwrap();

    assert!(empty_records.values().unwrap().is_empty());
    assert!(header_records.values().unwrap().is_empty());
}

#[test]
fn csv_file_source_reopens_the_file_on_each_execution() {
    let temp = TempDir::new();
    let path = temp.write("sales.csv", "item,quantity,note\nfirst,1,old\n");
    let environment = ExecutionEnvironment::new();
    let records = environment.from_csv_file::<Sale>(path.clone()).collect();

    environment.execute().unwrap();
    assert_eq!(records.values().unwrap()[0].item, "first");

    fs::write(&path, "item,quantity,note\nsecond,2,new\n").unwrap();
    environment.execute().unwrap();
    assert_eq!(records.values().unwrap()[0].item, "second");
}

#[test]
fn csv_file_source_reports_missing_paths_during_open() {
    let temp = TempDir::new();
    let missing = temp.path().join("missing.csv");
    let environment = ExecutionEnvironment::new();
    environment.from_csv_file::<Sale>(missing).collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            ..
        }
    ));
    assert!(error.to_string().contains("missing.csv"));
}

#[test]
fn csv_file_source_reports_directory_paths_during_open() {
    let temp = TempDir::new();
    let environment = ExecutionEnvironment::new();
    environment
        .from_csv_file::<Sale>(temp.path().to_path_buf())
        .collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            ..
        }
    ));
    assert!(error.to_string().contains("not a regular file"));
}

#[test]
fn csv_file_source_keeps_valid_rows_before_a_deserialization_error() {
    let temp = TempDir::new();
    let path = temp.write(
        "invalid_value.csv",
        "item,quantity,note\ngood,1,ok\nbad,not-a-number,no\n",
    );
    let environment = ExecutionEnvironment::new();
    let records = environment.from_csv_file::<Sale>(path).collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert!(error.to_string().contains("invalid_value.csv"));
    assert_eq!(records.values().unwrap()[0].item, "good");
}

#[test]
fn csv_file_source_rejects_rows_with_different_field_counts() {
    let temp = TempDir::new();
    let path = temp.write("uneven.csv", "item,quantity,note\ngood,1,ok\nshort,2\n");
    let environment = ExecutionEnvironment::new();
    let records = environment.from_csv_file::<Sale>(path).collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert!(error.to_string().contains("uneven.csv"));
    assert_eq!(records.values().unwrap()[0].item, "good");
}

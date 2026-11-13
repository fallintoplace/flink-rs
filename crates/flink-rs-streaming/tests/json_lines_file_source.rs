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
        let path = std::env::temp_dir().join(format!(
            "flink_rs_json_lines_source_{}_{}",
            std::process::id(),
            id
        ));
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
struct Click {
    user_id: u64,
    page: String,
    note: String,
}

#[test]
fn json_lines_file_source_reads_typed_records_and_skips_blank_lines() {
    let temp = TempDir::new();
    let path = temp.write(
        "clicks.jsonl",
        b" \t\r\n{\"user_id\":7,\"page\":\"/home\",\"note\":\"first\"}\r\n\n{\"user_id\":8,\"page\":\"/search\",\"note\":\"line\\nfeed\"}",
    );
    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_json_lines_file::<Click>(path)
        .collect_records();

    environment.execute().unwrap();

    let records = records.values().unwrap();
    assert_eq!(
        records
            .iter()
            .map(|record| record.value().clone())
            .collect::<Vec<_>>(),
        vec![
            Click {
                user_id: 7,
                page: "/home".to_owned(),
                note: "first".to_owned(),
            },
            Click {
                user_id: 8,
                page: "/search".to_owned(),
                note: "line\nfeed".to_owned(),
            },
        ]
    );
    assert!(records.iter().all(|record| record.timestamp().is_none()));
}

#[test]
fn json_lines_file_source_accepts_json_values_without_struct_fields() {
    let temp = TempDir::new();
    let path = temp.write("values.jsonl", "7\n{\"enabled\":true}\n\"done\"\n");
    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_json_lines_file::<serde_json::Value>(path)
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        records.values().unwrap(),
        vec![
            serde_json::json!(7),
            serde_json::json!({"enabled": true}),
            serde_json::json!("done"),
        ]
    );
}

#[test]
fn json_lines_file_source_returns_no_rows_for_empty_or_blank_files() {
    let temp = TempDir::new();
    let empty = temp.write("empty.jsonl", b"");
    let blank = temp.write("blank.jsonl", b"\n \t\r\n");
    let environment = ExecutionEnvironment::new();
    let empty_records = environment
        .from_json_lines_file::<serde_json::Value>(empty)
        .collect();
    let blank_records = environment
        .from_json_lines_file::<serde_json::Value>(blank)
        .collect();

    environment.execute().unwrap();

    assert!(empty_records.values().unwrap().is_empty());
    assert!(blank_records.values().unwrap().is_empty());
}

#[test]
fn json_lines_file_source_reopens_the_file_on_each_execution() {
    let temp = TempDir::new();
    let path = temp.write(
        "values.jsonl",
        "{\"user_id\":1,\"page\":\"/one\",\"note\":\"old\"}\n",
    );
    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_json_lines_file::<Click>(path.clone())
        .collect();

    environment.execute().unwrap();
    assert_eq!(records.values().unwrap()[0].user_id, 1);

    fs::write(
        &path,
        "{\"user_id\":2,\"page\":\"/two\",\"note\":\"new\"}\n",
    )
    .unwrap();
    environment.execute().unwrap();
    assert_eq!(records.values().unwrap()[0].user_id, 2);
}

#[test]
fn json_lines_file_source_reports_missing_paths_during_open() {
    let temp = TempDir::new();
    let missing = temp.path().join("missing.jsonl");
    let environment = ExecutionEnvironment::new();
    environment
        .from_json_lines_file::<serde_json::Value>(missing)
        .collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            ..
        }
    ));
    assert!(error.to_string().contains("missing.jsonl"));
}

#[test]
fn json_lines_file_source_reports_directory_paths_during_open() {
    let temp = TempDir::new();
    let environment = ExecutionEnvironment::new();
    environment
        .from_json_lines_file::<serde_json::Value>(temp.path().to_path_buf())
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
fn json_lines_file_source_reports_invalid_json_with_its_line_number() {
    let temp = TempDir::new();
    let path = temp.write(
        "invalid.jsonl",
        "{\"user_id\":1,\"page\":\"/one\",\"note\":\"ok\"}\n\n{not json}\n",
    );
    let environment = ExecutionEnvironment::new();
    let records = environment.from_json_lines_file::<Click>(path).collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert!(error.to_string().contains("invalid.jsonl"));
    assert!(error.to_string().contains("line 3"));
    assert_eq!(records.values().unwrap()[0].user_id, 1);
}

#[test]
fn json_lines_file_source_reports_values_that_do_not_match_the_target_type() {
    let temp = TempDir::new();
    let path = temp.write(
        "wrong_type.jsonl",
        "{\"user_id\":1,\"page\":\"/one\",\"note\":\"ok\"}\n{\"user_id\":\"two\",\"page\":\"/two\",\"note\":\"bad\"}\n",
    );
    let environment = ExecutionEnvironment::new();
    let records = environment.from_json_lines_file::<Click>(path).collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert!(error.to_string().contains("wrong_type.jsonl"));
    assert!(error.to_string().contains("line 2"));
    assert_eq!(records.values().unwrap()[0].user_id, 1);
}

#[test]
fn json_lines_file_source_reports_invalid_utf8_with_its_line_number() {
    let temp = TempDir::new();
    let path = temp.write("invalid_utf8.jsonl", b"{}\n\xff");
    let environment = ExecutionEnvironment::new();
    environment
        .from_json_lines_file::<serde_json::Value>(path)
        .collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert!(error.to_string().contains("invalid_utf8.jsonl"));
    assert!(error.to_string().contains("line 2"));
}

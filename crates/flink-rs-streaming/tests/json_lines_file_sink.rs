// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use flink_rs_streaming::{ExecutionEnvironment, ExecutionError, OperatorStage, StreamRecord};
use serde::{Deserialize, Serialize};

static NEXT_TEMP_DIR: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "flink_rs_json_lines_sink_{}_{}",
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

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Click {
    user_id: u64,
    page: String,
    note: String,
}

fn click(user_id: u64, page: &str, note: &str) -> Click {
    Click {
        user_id,
        page: page.to_owned(),
        note: note.to_owned(),
    }
}

#[test]
fn json_lines_file_sink_creates_parent_directories_and_writes_one_json_value_per_line() {
    let temp = TempDir::new();
    let output = temp.path().join("nested/clicks.jsonl");
    let values = vec![
        click(7, "/home", "first"),
        click(8, "/search", "line\nfeed"),
    ];
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(values.clone())
        .write_json_lines_file(output.clone());

    environment.execute().unwrap();

    let contents = fs::read_to_string(output).unwrap();
    assert_eq!(contents.lines().count(), 2);
    assert_eq!(
        contents
            .lines()
            .map(|line| serde_json::from_str::<Click>(line).unwrap())
            .collect::<Vec<_>>(),
        values
    );
    assert!(contents.contains("line\\nfeed"));
}

#[test]
fn json_lines_file_sink_serializes_scalar_values_as_json() {
    let temp = TempDir::new();
    let output = temp.path().join("values.jsonl");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(["alpha", "beta"])
        .write_json_lines_file(output.clone());

    environment.execute().unwrap();

    assert_eq!(fs::read_to_string(output).unwrap(), "\"alpha\"\n\"beta\"\n");
}

#[test]
fn json_lines_file_sink_truncates_existing_output_on_each_execution() {
    let temp = TempDir::new();
    let output = temp.write("clicks.jsonl", "stale row with extra bytes\n");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([click(1, "/one", "ok")])
        .write_json_lines_file(output.clone());

    for _ in 0..2 {
        environment.execute().unwrap();
        assert_eq!(
            fs::read_to_string(&output).unwrap(),
            "{\"user_id\":1,\"page\":\"/one\",\"note\":\"ok\"}\n"
        );
    }
}

#[test]
fn json_lines_file_sink_creates_an_empty_file_for_empty_input() {
    let temp = TempDir::new();
    let output = temp.path().join("empty.jsonl");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(Vec::<Click>::new())
        .write_json_lines_file(output.clone());

    environment.execute().unwrap();

    assert_eq!(fs::read(&output).unwrap(), b"");
}

#[test]
fn json_lines_file_sink_does_not_write_event_time_timestamps() {
    let temp = TempDir::new();
    let output = temp.path().join("timestamped.jsonl");
    let environment = ExecutionEnvironment::new();
    environment
        .from_records([StreamRecord::with_timestamp(click(7, "/home", "ok"), 42)])
        .write_json_lines_file(output.clone());

    environment.execute().unwrap();

    assert_eq!(
        fs::read_to_string(output).unwrap(),
        "{\"user_id\":7,\"page\":\"/home\",\"note\":\"ok\"}\n"
    );
}

#[test]
fn json_lines_file_sink_reports_open_errors_with_the_output_path() {
    let temp = TempDir::new();
    temp.write("not_a_directory", "file");
    let output = temp.path().join("not_a_directory/output.jsonl");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([click(1, "/one", "ok")])
        .write_json_lines_file(output.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            ..
        }
    ));
    assert!(error.to_string().contains("output.jsonl"));
}

#[test]
fn json_lines_file_sink_flushes_records_written_before_an_upstream_failure() {
    let temp = TempDir::new();
    let output = temp.path().join("partial.jsonl");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([
            click(1, "/one", "ok"),
            click(2, "/two", "fail"),
            click(3, "/three", "unused"),
        ])
        .try_map(|value| {
            if value.user_id == 2 {
                Err("stop")
            } else {
                Ok(value.clone())
            }
        })
        .write_json_lines_file(output.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert_eq!(
        fs::read_to_string(output).unwrap(),
        "{\"user_id\":1,\"page\":\"/one\",\"note\":\"ok\"}\n"
    );
}

struct FailsToSerialize;

impl Serialize for FailsToSerialize {
    fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        Err(<S::Error as serde::ser::Error>::custom(
            "intentional serialization failure",
        ))
    }
}

#[test]
fn json_lines_file_sink_reports_serialization_errors_with_the_output_path() {
    let temp = TempDir::new();
    let output = temp.path().join("invalid.jsonl");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([FailsToSerialize])
        .write_json_lines_file(output.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert!(error.to_string().contains("invalid.jsonl"));
    assert!(
        error
            .to_string()
            .contains("intentional serialization failure")
    );
    assert_eq!(fs::read(&output).unwrap(), b"");
}

enum PanicOnceValue {
    Click(Click),
    PanicOnce(Arc<AtomicBool>),
}

impl Serialize for PanicOnceValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Click(value) => value.serialize(serializer),
            Self::PanicOnce(should_panic) => {
                if should_panic.swap(false, Ordering::SeqCst) {
                    panic!("intentional serializer panic");
                }
                serializer.serialize_str("recovered")
            }
        }
    }
}

#[test]
fn json_lines_file_sink_flushes_and_reopens_after_a_serializer_panics() {
    let temp = TempDir::new();
    let output = temp.path().join("panic_once.jsonl");
    let should_panic = Arc::new(AtomicBool::new(true));
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([
            PanicOnceValue::Click(click(1, "/one", "ok")),
            PanicOnceValue::PanicOnce(should_panic),
        ])
        .write_json_lines_file(output.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert_eq!(
        fs::read_to_string(&output).unwrap(),
        "{\"user_id\":1,\"page\":\"/one\",\"note\":\"ok\"}\n"
    );

    environment.execute().unwrap();

    assert_eq!(
        fs::read_to_string(output).unwrap(),
        "{\"user_id\":1,\"page\":\"/one\",\"note\":\"ok\"}\n\"recovered\"\n"
    );
}

// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use flink_rs_streaming::{ExecutionEnvironment, ExecutionError, OperatorStage, StreamRecord};

static NEXT_TEMP_DIR: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "flink_rs_text_file_sink_{}_{}",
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

#[test]
fn text_file_sink_creates_parent_directories_and_writes_one_value_per_line() {
    let temp = TempDir::new();
    let output = temp.path().join("nested/output.txt");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(["alpha", "beta"])
        .write_text_file(output.clone());

    environment.execute().unwrap();

    assert_eq!(fs::read_to_string(output).unwrap(), "alpha\nbeta\n");
}

#[test]
fn text_file_sink_truncates_existing_output_on_each_execution() {
    let temp = TempDir::new();
    let output = temp.write("output.txt", "stale data\n");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([1, 2])
        .write_text_file(output.clone());

    for _ in 0..2 {
        environment.execute().unwrap();
        assert_eq!(fs::read_to_string(&output).unwrap(), "1\n2\n");
    }
}

#[test]
fn text_file_sink_does_not_write_event_time_timestamps() {
    let temp = TempDir::new();
    let output = temp.path().join("output.txt");
    let environment = ExecutionEnvironment::new();
    environment
        .from_records([StreamRecord::with_timestamp("record", 42)])
        .write_text_file(output.clone());

    environment.execute().unwrap();

    assert_eq!(fs::read_to_string(output).unwrap(), "record\n");
}

#[test]
fn text_file_sink_creates_an_empty_file_for_empty_input() {
    let temp = TempDir::new();
    let output = temp.path().join("empty.txt");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(Vec::<String>::new())
        .write_text_file(output.clone());

    environment.execute().unwrap();

    assert_eq!(fs::read(&output).unwrap(), b"");
}

#[test]
fn text_file_sink_reports_open_errors_with_the_output_path() {
    let temp = TempDir::new();
    temp.write("not_a_directory", "file");
    let output = temp.path().join("not_a_directory/output.txt");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(["value"])
        .write_text_file(output.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            ..
        }
    ));
    assert!(error.to_string().contains("output.txt"));
}

#[test]
fn text_file_sink_flushes_records_written_before_an_upstream_failure() {
    let temp = TempDir::new();
    let output = temp.path().join("partial.txt");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([1, 2, 3])
        .try_map(|value| if *value == 2 { Err("stop") } else { Ok(*value) })
        .write_text_file(output.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert_eq!(fs::read_to_string(output).unwrap(), "1\n");
}

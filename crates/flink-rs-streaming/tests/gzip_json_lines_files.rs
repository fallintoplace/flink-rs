// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use flink_rs_streaming::{ExecutionEnvironment, ExecutionError, OperatorStage, StreamRecord};
use serde::{Deserialize, Serialize};

static NEXT_TEMP_DIR: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("flink_rs_gzip_jsonl_{}_{}", std::process::id(), id));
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
struct Event {
    sequence: u32,
    message: String,
}

fn event(sequence: u32, message: &str) -> Event {
    Event {
        sequence,
        message: message.to_owned(),
    }
}

fn gzip_member(contents: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(contents).unwrap();
    encoder.finish().unwrap()
}

fn read_gzip_bytes(path: &Path) -> Vec<u8> {
    let file = fs::File::open(path).unwrap();
    let mut decoder = MultiGzDecoder::new(file);
    let mut contents = Vec::new();
    decoder.read_to_end(&mut contents).unwrap();
    contents
}

fn read_json_lines(path: &Path) -> Vec<Event> {
    BufReader::new(MultiGzDecoder::new(fs::File::open(path).unwrap()))
        .lines()
        .map(|line| serde_json::from_str(&line.unwrap()).unwrap())
        .collect()
}

#[test]
fn gzip_json_lines_source_skips_blank_lines_across_concatenated_members() {
    let temp = TempDir::new();
    let path = temp.path().join("events.jsonl.gz");
    let mut contents = gzip_member(b"{\"sequence\":1,\"message\":\"first\"}\r\n  \n");
    contents.extend(gzip_member(b"\t\n{\"sequence\":2,\"message\":\"last\"}"));
    fs::write(&path, contents).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_gzip_json_lines_file::<Event>(&path)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        records.values().unwrap(),
        vec![
            StreamRecord::new(event(1, "first")),
            StreamRecord::new(event(2, "last")),
        ]
    );
}

#[test]
fn gzip_json_lines_source_reports_physical_line_after_skipped_blanks() {
    let temp = TempDir::new();
    let path = temp.path().join("invalid.jsonl.gz");
    fs::write(
        &path,
        gzip_member(b"{\"sequence\":1,\"message\":\"first\"}\n \n{\"sequence\":\"bad\",\"message\":\"broken\"}\n"),
    )
    .unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_gzip_json_lines_file::<Event>(&path)
        .collect_records();

    let error = environment.execute().unwrap_err();

    assert!(error.to_string().contains("gzip JSON Lines record"));
    assert!(error.to_string().contains(&path.display().to_string()));
    assert!(error.to_string().contains("line 3"));
    assert_eq!(
        records.values().unwrap(),
        vec![StreamRecord::new(event(1, "first"))]
    );
}

#[test]
fn gzip_json_lines_source_reopens_the_file_for_each_execution() {
    let temp = TempDir::new();
    let path = temp.path().join("events.jsonl.gz");
    fs::write(
        &path,
        gzip_member(b"{\"sequence\":1,\"message\":\"first\"}\n"),
    )
    .unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_gzip_json_lines_file::<Event>(&path)
        .collect_records();

    environment.execute().unwrap();
    assert_eq!(
        records.values().unwrap(),
        vec![StreamRecord::new(event(1, "first"))]
    );

    fs::write(
        &path,
        gzip_member(b"{\"sequence\":2,\"message\":\"second\"}\n"),
    )
    .unwrap();
    environment.execute().unwrap();
    assert_eq!(
        records.values().unwrap(),
        vec![StreamRecord::new(event(2, "second"))]
    );
}

#[test]
fn gzip_json_lines_sink_writes_compact_values_without_timestamps() {
    let temp = TempDir::new();
    let path = temp.path().join("nested/events.jsonl.gz");
    let expected = vec![
        event(1, "quotes: \"hello\""),
        event(2, "line one\nline two"),
    ];
    let environment = ExecutionEnvironment::new();
    environment
        .from_records([
            StreamRecord::with_timestamp(expected[0].clone(), 10),
            StreamRecord::new(expected[1].clone()),
        ])
        .write_gzip_json_lines_file(path.clone());

    environment.execute().unwrap();

    assert_eq!(read_json_lines(&path), expected);
    assert_eq!(
        read_gzip_bytes(&path)
            .iter()
            .filter(|byte| **byte == b'\n')
            .count(),
        2
    );
}

#[test]
fn empty_gzip_json_lines_sink_writes_a_valid_empty_member() {
    let temp = TempDir::new();
    let path = temp.path().join("empty.jsonl.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(Vec::<Event>::new())
        .write_gzip_json_lines_file(path.clone());

    environment.execute().unwrap();

    assert!(fs::metadata(&path).unwrap().len() > 0);
    assert!(read_gzip_bytes(&path).is_empty());
}

#[test]
fn gzip_json_lines_sink_truncates_output_on_each_execution() {
    let temp = TempDir::new();
    let path = temp.path().join("events.jsonl.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([event(1, "current")])
        .write_gzip_json_lines_file(path.clone());

    environment.execute().unwrap();
    fs::write(&path, gzip_member(b"stale data\n")).unwrap();
    environment.execute().unwrap();

    assert_eq!(read_json_lines(&path), vec![event(1, "current")]);
}

#[test]
fn gzip_json_lines_sink_reports_open_errors_with_the_output_path() {
    let temp = TempDir::new();
    let path = temp.path().to_path_buf();
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([event(1, "value")])
        .write_gzip_json_lines_file(&path);

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            ..
        }
    ));
    assert!(error.to_string().contains(&path.display().to_string()));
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
fn gzip_json_lines_sink_discards_a_partial_json_value_after_serialize_error() {
    let temp = TempDir::new();
    let path = temp.path().join("partial.jsonl.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([PartialSerialization])
        .write_gzip_json_lines_file(path.clone());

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
    assert!(read_gzip_bytes(&path).is_empty());
}

#[test]
fn gzip_json_lines_sink_finalizes_completed_records_after_upstream_failure() {
    let temp = TempDir::new();
    let path = temp.path().join("partial.jsonl.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([event(1, "written"), event(2, "stop")])
        .try_map(|value| {
            if value.sequence == 2 {
                Err("stop before writing the second JSON value")
            } else {
                Ok(value.clone())
            }
        })
        .write_gzip_json_lines_file(path.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert_eq!(read_json_lines(&path), vec![event(1, "written")]);
}

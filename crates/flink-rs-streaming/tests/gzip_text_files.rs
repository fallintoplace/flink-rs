// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fmt;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use flate2::Compression;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use flink_rs_streaming::{ExecutionEnvironment, ExecutionError, OperatorStage, StreamRecord};

static NEXT_TEMP_DIR: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("flink_rs_gzip_text_{}_{}", std::process::id(), id));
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

fn read_gzip_lines(path: &Path) -> Vec<String> {
    BufReader::new(MultiGzDecoder::new(fs::File::open(path).unwrap()))
        .lines()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

#[test]
fn gzip_text_sink_writes_utf8_lines_and_omits_timestamps() {
    let temp = TempDir::new();
    let path = temp.path().join("nested/events.txt.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_records([
            StreamRecord::with_timestamp("café 東京".to_owned(), 42),
            StreamRecord::new(String::new()),
            StreamRecord::new("last line".to_owned()),
        ])
        .write_gzip_text_file(path.clone());

    environment.execute().unwrap();

    assert_eq!(read_gzip_lines(&path), vec!["café 東京", "", "last line"]);
}

#[test]
fn gzip_text_source_reads_concatenated_members_and_supported_line_endings() {
    let temp = TempDir::new();
    let path = temp.path().join("events.txt.gz");
    let mut contents = gzip_member(b"first\r\n\nsecond");
    contents.extend(gzip_member(b"\r\nlast"));
    fs::write(&path, contents).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment.from_gzip_text_file(path).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        records.values().unwrap(),
        vec![
            StreamRecord::new("first".to_owned()),
            StreamRecord::new(String::new()),
            StreamRecord::new("second".to_owned()),
            StreamRecord::new("last".to_owned()),
        ]
    );
}

#[cfg(unix)]
#[test]
fn gzip_text_source_follows_symlinks_to_regular_files() {
    let temp = TempDir::new();
    let target = temp.path().join("events.data.gz");
    let link = temp.path().join("events.txt.gz");
    fs::write(&target, gzip_member(b"first\nsecond\n")).unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment.from_gzip_text_file(link).collect();

    environment.execute().unwrap();

    assert_eq!(records.values().unwrap(), vec!["first", "second"]);
}

#[test]
fn gzip_text_source_reopens_the_file_for_each_execution() {
    let temp = TempDir::new();
    let path = temp.path().join("events.txt.gz");
    fs::write(&path, gzip_member(b"first\n")).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_gzip_text_file(path.clone())
        .collect_records();

    environment.execute().unwrap();
    assert_eq!(
        records.values().unwrap(),
        vec![StreamRecord::new("first".to_owned())]
    );

    fs::write(&path, gzip_member(b"second\n")).unwrap();
    environment.execute().unwrap();
    assert_eq!(
        records.values().unwrap(),
        vec![StreamRecord::new("second".to_owned())]
    );
}

#[test]
fn empty_gzip_text_sink_writes_a_valid_empty_member() {
    let temp = TempDir::new();
    let path = temp.path().join("empty.txt.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(Vec::<String>::new())
        .write_gzip_text_file(path.clone());

    environment.execute().unwrap();

    assert!(fs::metadata(&path).unwrap().len() > 0);
    assert!(read_gzip_bytes(&path).is_empty());
}

#[test]
fn gzip_text_sink_truncates_the_file_on_each_execution() {
    let temp = TempDir::new();
    let path = temp.path().join("events.txt.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(["current".to_owned()])
        .write_gzip_text_file(path.clone());

    environment.execute().unwrap();
    fs::write(&path, gzip_member(b"stale data\nwith more bytes\n")).unwrap();
    environment.execute().unwrap();

    assert_eq!(read_gzip_lines(&path), vec!["current"]);
}

#[test]
fn gzip_text_sink_reports_open_errors_with_the_output_path() {
    let temp = TempDir::new();
    let path = temp.path().to_path_buf();
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(["value".to_owned()])
        .write_gzip_text_file(&path);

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

#[test]
fn gzip_text_source_reports_corruption_with_path_and_line_number() {
    let temp = TempDir::new();
    let path = temp.path().join("corrupt.txt.gz");
    fs::write(&path, b"not a gzip stream").unwrap();

    let environment = ExecutionEnvironment::new();
    environment.from_gzip_text_file(&path).collect();

    let error = environment.execute().unwrap_err();

    assert!(error.to_string().contains("failed to read gzip text file"));
    assert!(error.to_string().contains(&path.display().to_string()));
    assert!(error.to_string().contains("line 1"));
}

#[test]
fn gzip_text_source_reports_invalid_utf8_after_preserving_previous_records() {
    let temp = TempDir::new();
    let path = temp.path().join("invalid-utf8.txt.gz");
    fs::write(&path, gzip_member(b"first\n\xff\n")).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment.from_gzip_text_file(&path).collect_records();

    let error = environment.execute().unwrap_err();

    assert!(error.to_string().contains(&path.display().to_string()));
    assert!(error.to_string().contains("line 2"));
    assert_eq!(
        records.values().unwrap(),
        vec![StreamRecord::new("first".to_owned())]
    );
}

#[test]
fn gzip_text_sink_finalizes_completed_records_after_upstream_failure() {
    let temp = TempDir::new();
    let path = temp.path().join("partial.txt.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(["first", "stop"])
        .try_map(|value| {
            if *value == "stop" {
                Err("stop before writing the second line")
            } else {
                Ok(value.to_owned())
            }
        })
        .write_gzip_text_file(path.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert_eq!(read_gzip_lines(&path), vec!["first"]);
}

struct PanickingDisplay(&'static str);

impl fmt::Display for PanickingDisplay {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 == "panic" {
            panic!("display formatter panicked");
        }
        formatter.write_str(self.0)
    }
}

#[test]
fn gzip_text_sink_recovers_the_writer_after_a_formatter_panics() {
    let temp = TempDir::new();
    let path = temp.path().join("panic.txt.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([PanickingDisplay("written"), PanickingDisplay("panic")])
        .write_gzip_text_file(path.clone());

    assert!(environment.execute().is_err());

    assert_eq!(read_gzip_lines(&path), vec!["written"]);
}

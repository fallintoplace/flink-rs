// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fs;
use std::io::{Read, Write};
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
            std::env::temp_dir().join(format!("flink_rs_gzip_csv_{}_{}", std::process::id(), id));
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

fn read_csv_with_headers(path: &Path) -> Vec<Sale> {
    csv::Reader::from_reader(MultiGzDecoder::new(fs::File::open(path).unwrap()))
        .deserialize()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

#[test]
fn gzip_csv_source_reads_headers_multiline_fields_and_concatenated_members() {
    let temp = TempDir::new();
    let path = temp.path().join("sales.csv.gz");
    let mut contents =
        gzip_member(b"item,quantity,note\r\n\"Acme, Inc.\",3,\"said \"\"hi\"\"\nthen\"\r\n");
    contents.extend(gzip_member(b"tea,4,fresh\r\n"));
    fs::write(&path, contents).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_gzip_csv_file::<Sale>(&path)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        records.values().unwrap(),
        vec![
            StreamRecord::new(sale("Acme, Inc.", 3, "said \"hi\"\nthen")),
            StreamRecord::new(sale("tea", 4, "fresh")),
        ]
    );
}

#[cfg(unix)]
#[test]
fn gzip_csv_source_follows_symlinks_to_regular_files() {
    let temp = TempDir::new();
    let target = temp.path().join("sales.data.gz");
    let link = temp.path().join("sales.csv.gz");
    fs::write(&target, gzip_member(b"item,quantity,note\ntea,2,fresh\n")).unwrap();
    std::os::unix::fs::symlink(&target, &link).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment.from_gzip_csv_file::<Sale>(link).collect();

    environment.execute().unwrap();

    assert_eq!(records.values().unwrap(), vec![sale("tea", 2, "fresh")]);
}

#[test]
fn gzip_csv_source_reads_tuples_without_headers() {
    let temp = TempDir::new();
    let path = temp.path().join("sales.csv.gz");
    fs::write(&path, gzip_member(b"tea,3\ncoffee,2\n")).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_gzip_csv_file_without_headers::<(String, u32)>(&path)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        records.values().unwrap(),
        vec![
            StreamRecord::new(("tea".to_owned(), 3)),
            StreamRecord::new(("coffee".to_owned(), 2)),
        ]
    );
}

#[test]
fn gzip_csv_source_reopens_the_file_for_each_execution() {
    let temp = TempDir::new();
    let path = temp.path().join("sales.csv.gz");
    fs::write(&path, gzip_member(b"item,quantity,note\ntea,1,fresh\n")).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_gzip_csv_file::<Sale>(&path)
        .collect_records();

    environment.execute().unwrap();
    assert_eq!(
        records.values().unwrap(),
        vec![StreamRecord::new(sale("tea", 1, "fresh"))]
    );

    fs::write(&path, gzip_member(b"item,quantity,note\ncoffee,2,dark\n")).unwrap();
    environment.execute().unwrap();
    assert_eq!(
        records.values().unwrap(),
        vec![StreamRecord::new(sale("coffee", 2, "dark"))]
    );
}

#[test]
fn gzip_csv_source_reports_deserialization_errors_with_the_record_number() {
    let temp = TempDir::new();
    let path = temp.path().join("invalid.csv.gz");
    fs::write(
        &path,
        gzip_member(b"item,quantity,note\ntea,not-a-number,fresh\n"),
    )
    .unwrap();

    let environment = ExecutionEnvironment::new();
    environment.from_gzip_csv_file::<Sale>(&path).collect();

    let error = environment.execute().unwrap_err();

    assert!(error.to_string().contains("gzip CSV record 1"));
    assert!(error.to_string().contains(&path.display().to_string()));
}

#[test]
fn gzip_csv_sink_writes_headers_and_quoted_multiline_fields() {
    let temp = TempDir::new();
    let path = temp.path().join("nested/sales.csv.gz");
    let expected = vec![
        sale("Acme, Inc.", 3, "said \"hi\"\nthen"),
        sale("tea", 4, "fresh"),
    ];
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(expected.clone())
        .write_gzip_csv_file(path.clone());

    environment.execute().unwrap();

    let text = String::from_utf8(read_gzip_bytes(&path)).unwrap();
    assert!(text.starts_with("item,quantity,note\n"));
    assert!(text.contains("\"Acme, Inc.\""));
    assert!(text.contains("\"said \"\"hi\"\"\nthen\""));
    assert_eq!(read_csv_with_headers(&path), expected);
}

#[test]
fn gzip_csv_sink_writes_tuples_without_headers_when_requested() {
    let temp = TempDir::new();
    let path = temp.path().join("sales.csv.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([("tea".to_owned(), 3_u32), ("coffee".to_owned(), 2)])
        .write_gzip_csv_file_without_headers(path.clone());

    environment.execute().unwrap();

    assert_eq!(read_gzip_bytes(&path), b"tea,3\ncoffee,2\n");
}

#[test]
fn empty_gzip_csv_sink_writes_a_valid_empty_member() {
    let temp = TempDir::new();
    let path = temp.path().join("empty.csv.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection(Vec::<Sale>::new())
        .write_gzip_csv_file(path.clone());

    environment.execute().unwrap();

    assert!(fs::metadata(&path).unwrap().len() > 0);
    assert!(read_gzip_bytes(&path).is_empty());
}

#[test]
fn gzip_csv_sink_truncates_output_on_each_execution() {
    let temp = TempDir::new();
    let path = temp.path().join("sales.csv.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([sale("tea", 1, "fresh")])
        .write_gzip_csv_file(path.clone());

    environment.execute().unwrap();
    fs::write(&path, gzip_member(b"stale data\nwith more bytes\n")).unwrap();
    environment.execute().unwrap();

    assert_eq!(read_csv_with_headers(&path), vec![sale("tea", 1, "fresh")]);
}

#[test]
fn gzip_csv_sink_reports_open_errors_with_the_output_path() {
    let temp = TempDir::new();
    let path = temp.path().to_path_buf();
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([sale("tea", 1, "fresh")])
        .write_gzip_csv_file(&path);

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
fn gzip_csv_sink_does_not_write_a_partial_record_after_serialize_error() {
    let temp = TempDir::new();
    let path = temp.path().join("partial.csv.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([PartialSerialization])
        .write_gzip_csv_file_without_headers(&path);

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
fn gzip_csv_sink_finalizes_completed_records_after_upstream_failure() {
    let temp = TempDir::new();
    let path = temp.path().join("partial.csv.gz");
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([sale("tea", 1, "fresh"), sale("coffee", 2, "dark")])
        .try_map(|value| {
            if value.quantity == 2 {
                Err("stop before writing the second record")
            } else {
                Ok(value.clone())
            }
        })
        .write_gzip_csv_file(path.clone());

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert_eq!(read_csv_with_headers(&path), vec![sale("tea", 1, "fresh")]);
}

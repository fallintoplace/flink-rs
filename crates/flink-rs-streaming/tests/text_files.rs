// SPDX-License-Identifier: MIT OR Apache-2.0
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, GlobalWindows, OperatorStage, StreamRecord,
};

static NEXT_TEMP_DIR: AtomicUsize = AtomicUsize::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let id = NEXT_TEMP_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("flink_rs_text_files_{}_{}", std::process::id(), id));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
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
fn text_file_source_reads_line_endings_empty_lines_and_final_unterminated_line() {
    let temp = TempDir::new();
    let path = temp.write("lines.txt", b"first\r\n\nthird\rfourth");
    let environment = ExecutionEnvironment::new();
    let records = environment.from_text_file(path).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        records.values().unwrap(),
        vec![
            StreamRecord::new("first".to_owned()),
            StreamRecord::new(String::new()),
            StreamRecord::new("third".to_owned()),
            StreamRecord::new("fourth".to_owned()),
        ]
    );
    assert!(
        records
            .values()
            .unwrap()
            .iter()
            .all(|record| record.timestamp().is_none())
    );
}

#[test]
fn text_file_source_recurses_sorts_deduplicates_and_skips_hidden_entries() {
    let temp = TempDir::new();
    let data = temp.path().join("data");
    fs::create_dir_all(data.join("00_nested")).unwrap();
    fs::create_dir_all(data.join("_hidden_dir")).unwrap();
    fs::write(data.join("00_nested/value.txt"), "nested\n").unwrap();
    fs::write(data.join("00_nested/.hidden"), "hidden nested\n").unwrap();
    fs::write(data.join("a.txt"), "alpha\n").unwrap();
    fs::write(data.join("z.txt"), "zulu\n").unwrap();
    fs::write(data.join(".hidden"), "hidden file\n").unwrap();
    fs::write(data.join("_SUCCESS"), "marker\n").unwrap();
    fs::write(data.join("_hidden_dir/ignored.txt"), "hidden dir\n").unwrap();
    let extra = temp.write("extra.txt", "extra\n");

    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_text_files([data.clone(), data.join("00_nested/value.txt"), extra])
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        records.values().unwrap(),
        vec!["nested", "alpha", "zulu", "extra"]
    );
}

#[test]
fn text_file_source_ignores_symlinks() {
    let temp = TempDir::new();
    let data = temp.path().join("data");
    fs::create_dir_all(&data).unwrap();
    fs::write(data.join("visible.txt"), "visible\n").unwrap();

    #[cfg(unix)]
    std::os::unix::fs::symlink(temp.path(), data.join("loop")).unwrap();

    let environment = ExecutionEnvironment::new();
    let records = environment.from_text_file(data).collect();

    environment.execute().unwrap();

    assert_eq!(records.values().unwrap(), vec!["visible"]);
}

#[test]
fn text_file_source_rediscovers_files_on_each_execution() {
    let temp = TempDir::new();
    let data = temp.path().join("data");
    fs::create_dir_all(&data).unwrap();
    fs::write(data.join("first.txt"), "first\n").unwrap();
    let environment = ExecutionEnvironment::new();
    let records = environment.from_text_file(data.clone()).collect();

    environment.execute().unwrap();
    assert_eq!(records.values().unwrap(), vec!["first"]);

    fs::write(data.join("second.txt"), "second\n").unwrap();
    environment.execute().unwrap();
    assert_eq!(records.values().unwrap(), vec!["first", "second"]);
}

#[test]
fn text_file_source_completes_for_empty_directories_and_files() {
    let temp = TempDir::new();
    let empty_dir = temp.path().join("empty_dir");
    fs::create_dir(&empty_dir).unwrap();
    let empty_file = temp.write("empty.txt", b"");
    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_text_files([empty_dir, empty_file])
        .collect();

    environment.execute().unwrap();

    assert!(records.values().unwrap().is_empty());
}

#[test]
fn text_file_source_reports_missing_paths_during_open() {
    let temp = TempDir::new();
    let missing = temp.path().join("missing.txt");
    let environment = ExecutionEnvironment::new();
    environment.from_text_file(missing.clone()).collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            ..
        }
    ));
    assert!(error.to_string().contains("missing.txt"));
}

#[test]
fn text_file_source_reports_invalid_utf8_during_processing() {
    let temp = TempDir::new();
    let path = temp.write("invalid.txt", [b'o', b'k', b'\n', 0xff]);
    let environment = ExecutionEnvironment::new();
    let records = environment.from_text_file(path).collect();

    let error = environment.execute().unwrap_err();

    assert!(matches!(
        &error,
        ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            ..
        }
    ));
    assert!(error.to_string().contains("invalid.txt"));
    assert_eq!(records.values().unwrap(), vec!["ok"]);
}

#[test]
fn text_file_source_final_watermark_fires_end_of_stream_windows() {
    let temp = TempDir::new();
    let path = temp.write("values.txt", "a\nb\n");
    let environment = ExecutionEnvironment::new();
    let records = environment
        .from_text_file(path)
        .key_by(|_| ())
        .window(GlobalWindows::with_end_of_stream_trigger())
        .reduce(|left, right| format!("{left}{right}"))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        records.values().unwrap(),
        vec![StreamRecord::with_timestamp("ab".to_owned(), i64::MAX)]
    );
}

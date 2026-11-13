// SPDX-License-Identifier: MIT OR Apache-2.0
//! Lazy bounded source for local UTF-8 text files.

use super::*;

use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};

pub(super) struct TextFileSource {
    roots: Arc<Vec<PathBuf>>,
    files: Vec<PathBuf>,
    next_file: usize,
    current: Option<(PathBuf, LineReader<BufReader<File>>)>,
}

impl TextFileSource {
    pub(super) fn new(roots: Arc<Vec<PathBuf>>) -> Self {
        Self {
            roots,
            files: Vec::new(),
            next_file: 0,
            current: None,
        }
    }

    fn open_next_file(&mut self) -> Result<(), String> {
        let Some(path) = self.files.get(self.next_file).cloned() else {
            self.current = None;
            return Ok(());
        };
        self.next_file += 1;

        let file = File::open(&path)
            .map_err(|error| format!("failed to open text file {}: {error}", path.display()))?;
        self.current = Some((path, LineReader::new(BufReader::new(file))));
        Ok(())
    }
}

impl PollingSource<String> for TextFileSource {
    fn open(&mut self) -> Result<(), String> {
        self.files = discover_files(&self.roots)?;
        self.next_file = 0;
        self.open_next_file()
    }

    fn poll_next(
        &mut self,
        _max_wait: Option<Duration>,
    ) -> Result<PollingSourcePoll<String>, String> {
        loop {
            let line = match self.current.as_mut() {
                Some((path, reader)) => reader
                    .next_line()
                    .map(|line| (path.clone(), line))
                    .map_err(|error| (path.clone(), error)),
                None => return Ok(PollingSourcePoll::Finished),
            };

            match line {
                Ok((_, Some(line))) => {
                    return Ok(PollingSourcePoll::Event(StreamElement::Record(
                        StreamRecord::new(line),
                    )));
                }
                Ok((_, None)) => {
                    self.current = None;
                    self.open_next_file()?;
                }
                Err((path, error)) => {
                    return Err(format!(
                        "failed to read text file {}: {error}",
                        path.display()
                    ));
                }
            }
        }
    }

    fn close(&mut self) -> Result<(), String> {
        self.current = None;
        Ok(())
    }
}

fn discover_files(roots: &[PathBuf]) -> Result<Vec<PathBuf>, String> {
    let mut files = Vec::new();
    let mut seen_files = HashSet::new();
    let mut visited_directories = HashSet::new();

    for root in roots {
        enumerate_path(root, &mut files, &mut seen_files, &mut visited_directories)?;
    }

    files.sort();
    Ok(files)
}

fn enumerate_path(
    path: &Path,
    files: &mut Vec<PathBuf>,
    seen_files: &mut HashSet<PathBuf>,
    visited_directories: &mut HashSet<PathBuf>,
) -> Result<(), String> {
    let metadata = fs::symlink_metadata(path).map_err(|error| {
        format!(
            "failed to inspect text source path {}: {error}",
            path.display()
        )
    })?;
    let file_type = metadata.file_type();

    if file_type.is_symlink() {
        return Ok(());
    }
    if file_type.is_file() {
        let canonical_path = fs::canonicalize(path)
            .map_err(|error| format!("failed to resolve text file {}: {error}", path.display()))?;
        if seen_files.insert(canonical_path.clone()) {
            files.push(canonical_path);
        }
        return Ok(());
    }
    if !file_type.is_dir() {
        return Ok(());
    }

    let canonical_path = fs::canonicalize(path).map_err(|error| {
        format!(
            "failed to resolve text directory {}: {error}",
            path.display()
        )
    })?;
    if !visited_directories.insert(canonical_path) {
        return Ok(());
    }

    let entries = fs::read_dir(path)
        .map_err(|error| format!("failed to list text directory {}: {error}", path.display()))?;
    let mut entries = entries
        .map(|entry| {
            entry.map_err(|error| {
                format!("failed to list text directory {}: {error}", path.display())
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(|entry| entry.file_name());

    for entry in entries {
        if is_hidden(&entry.file_name()) {
            continue;
        }
        enumerate_path(&entry.path(), files, seen_files, visited_directories)?;
    }
    Ok(())
}

fn is_hidden(name: &std::ffi::OsStr) -> bool {
    let name = name.to_string_lossy();
    name.starts_with('.') || name.starts_with('_')
}

struct LineReader<R> {
    reader: R,
    skip_lf: bool,
}

impl<R: BufRead> LineReader<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            skip_lf: false,
        }
    }

    fn next_line(&mut self) -> io::Result<Option<String>> {
        if self.skip_lf {
            let buffer = self.reader.fill_buf()?;
            if buffer.first() == Some(&b'\n') {
                self.reader.consume(1);
            }
            self.skip_lf = false;
        }

        let mut bytes = Vec::new();
        loop {
            let buffer = self.reader.fill_buf()?;
            if buffer.is_empty() {
                return decode_line(bytes, false);
            }

            if let Some(index) = buffer
                .iter()
                .position(|byte| *byte == b'\n' || *byte == b'\r')
            {
                let delimiter = buffer[index];
                bytes.extend_from_slice(&buffer[..index]);
                let mut consumed = index + 1;
                if delimiter == b'\r' {
                    if buffer.get(consumed) == Some(&b'\n') {
                        consumed += 1;
                    } else if consumed == buffer.len() {
                        self.skip_lf = true;
                    }
                }
                self.reader.consume(consumed);
                return decode_line(bytes, true);
            }

            let consumed = buffer.len();
            bytes.extend_from_slice(buffer);
            self.reader.consume(consumed);
        }
    }
}

fn decode_line(bytes: Vec<u8>, terminated: bool) -> io::Result<Option<String>> {
    if bytes.is_empty() {
        return Ok(terminated.then(String::new));
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
}

#[cfg(test)]
mod tests {
    use super::LineReader;
    use std::io::{BufReader, Cursor};

    #[test]
    fn line_reader_handles_crlf_split_across_buffer_reads() {
        let mut reader = LineReader::new(BufReader::with_capacity(1, Cursor::new(b"a\r\nb\r\n")));

        assert_eq!(reader.next_line().unwrap().as_deref(), Some("a"));
        assert_eq!(reader.next_line().unwrap().as_deref(), Some("b"));
        assert_eq!(reader.next_line().unwrap(), None);
    }

    #[test]
    fn line_reader_emits_empty_delimited_lines_without_an_extra_eof_line() {
        let mut reader = LineReader::new(BufReader::with_capacity(2, Cursor::new(b"\n\n")));

        assert_eq!(reader.next_line().unwrap().as_deref(), Some(""));
        assert_eq!(reader.next_line().unwrap().as_deref(), Some(""));
        assert_eq!(reader.next_line().unwrap(), None);
    }

    #[test]
    fn line_reader_returns_a_final_unterminated_line() {
        let mut reader = LineReader::new(BufReader::with_capacity(2, Cursor::new(b"tail")));

        assert_eq!(reader.next_line().unwrap().as_deref(), Some("tail"));
        assert_eq!(reader.next_line().unwrap(), None);
    }
}

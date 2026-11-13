// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed bounded source for local JSON Lines files.

use super::*;

use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

impl ExecutionEnvironment {
    /// Creates a bounded source from a local JSON Lines file.
    ///
    /// Each nonblank line is deserialized into `T` using Serde. Lines are read
    /// lazily, and read or parse failures include the file path and line
    /// number. The file is reopened for every execution, and records have no
    /// event-time timestamps.
    pub fn from_json_lines_file<T>(&self, path: impl Into<PathBuf>) -> DataStream<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        let path = path.into();
        self.from_polling_source(move || JsonLinesFileSource::new(path.clone()))
    }
}

struct JsonLinesFileSource<T> {
    path: PathBuf,
    reader: Option<BufReader<File>>,
    line: String,
    line_number: usize,
    _value_type: PhantomData<fn() -> T>,
}

impl<T> JsonLinesFileSource<T> {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            reader: None,
            line: String::new(),
            line_number: 0,
            _value_type: PhantomData,
        }
    }
}

impl<T> PollingSource<T> for JsonLinesFileSource<T>
where
    T: serde::de::DeserializeOwned + Send + Sync + 'static,
{
    fn open(&mut self) -> Result<(), String> {
        self.reader = None;
        self.line.clear();
        self.line_number = 0;

        let metadata = fs::metadata(&self.path).map_err(|error| {
            format!(
                "failed to inspect JSON Lines file {}: {error}",
                self.path.display()
            )
        })?;
        if !metadata.is_file() {
            return Err(format!(
                "JSON Lines source path {} is not a regular file",
                self.path.display()
            ));
        }

        let file = File::open(&self.path).map_err(|error| {
            format!(
                "failed to open JSON Lines file {}: {error}",
                self.path.display()
            )
        })?;
        self.reader = Some(BufReader::new(file));
        Ok(())
    }

    fn poll_next(&mut self, _max_wait: Option<Duration>) -> Result<PollingSourcePoll<T>, String> {
        let Self {
            path,
            reader,
            line,
            line_number,
            ..
        } = self;
        let reader = reader
            .as_mut()
            .ok_or_else(|| format!("JSON Lines file {} is not open", path.display()))?;

        loop {
            line.clear();
            let next_line_number = *line_number + 1;
            let bytes_read = reader.read_line(line).map_err(|error| {
                format!(
                    "failed to read JSON Lines file {} at line {}: {error}",
                    path.display(),
                    next_line_number
                )
            })?;
            if bytes_read == 0 {
                return Ok(PollingSourcePoll::Finished);
            }

            *line_number += 1;
            if line.trim().is_empty() {
                continue;
            }

            let value = serde_json::from_str(line).map_err(|error| {
                format!(
                    "failed to deserialize JSON Lines record in {} at line {}: {error}",
                    path.display(),
                    *line_number
                )
            })?;
            return Ok(PollingSourcePoll::Event(StreamElement::Record(
                StreamRecord::new(value),
            )));
        }
    }

    fn close(&mut self) -> Result<(), String> {
        self.reader = None;
        self.line.clear();
        self.line_number = 0;
        Ok(())
    }
}

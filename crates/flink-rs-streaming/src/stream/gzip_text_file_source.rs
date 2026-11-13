// SPDX-License-Identifier: MIT OR Apache-2.0
//! Lazy bounded source for local gzip-compressed UTF-8 text files.

use super::*;

use flate2::read::MultiGzDecoder;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Lines};
use std::path::PathBuf;

type GzipTextLines = Lines<BufReader<MultiGzDecoder<File>>>;

impl ExecutionEnvironment {
    /// Creates a bounded source from a gzip-compressed UTF-8 text file.
    ///
    /// Each line becomes one record, including empty lines. CRLF and LF line
    /// endings are supported, as is a final line without a newline. The source
    /// reads concatenated gzip members, reopens the file for each execution,
    /// and emits records without event-time timestamps. Read errors include
    /// the file path and line number.
    pub fn from_gzip_text_file(&self, path: impl Into<PathBuf>) -> DataStream<String> {
        let path = path.into();
        self.from_polling_source(move || GzipTextFileSource::new(path.clone()))
    }
}

struct GzipTextFileSource {
    path: PathBuf,
    lines: Option<GzipTextLines>,
    line_number: u64,
}

impl GzipTextFileSource {
    fn new(path: PathBuf) -> Self {
        Self {
            path,
            lines: None,
            line_number: 0,
        }
    }
}

impl PollingSource<String> for GzipTextFileSource {
    fn open(&mut self) -> Result<(), String> {
        self.lines = None;
        self.line_number = 0;

        let metadata = fs::symlink_metadata(&self.path).map_err(|error| {
            format!(
                "failed to inspect gzip text file {}: {error}",
                self.path.display()
            )
        })?;
        if !metadata.file_type().is_file() {
            return Err(format!(
                "gzip text source path {} is not a regular file",
                self.path.display()
            ));
        }

        let file = File::open(&self.path).map_err(|error| {
            format!(
                "failed to open gzip text file {}: {error}",
                self.path.display()
            )
        })?;
        self.lines = Some(BufReader::new(MultiGzDecoder::new(file)).lines());
        Ok(())
    }

    fn poll_next(
        &mut self,
        _max_wait: Option<Duration>,
    ) -> Result<PollingSourcePoll<String>, String> {
        let lines = self
            .lines
            .as_mut()
            .ok_or_else(|| format!("gzip text file {} is not open", self.path.display()))?;

        match lines.next() {
            Some(Ok(line)) => {
                self.line_number = self.line_number.saturating_add(1);
                Ok(PollingSourcePoll::Event(StreamElement::Record(
                    StreamRecord::new(line),
                )))
            }
            Some(Err(error)) => Err(format!(
                "failed to read gzip text file {} at line {}: {error}",
                self.path.display(),
                self.line_number.saturating_add(1)
            )),
            None => {
                self.lines = None;
                Ok(PollingSourcePoll::Finished)
            }
        }
    }

    fn close(&mut self) -> Result<(), String> {
        self.lines = None;
        Ok(())
    }
}

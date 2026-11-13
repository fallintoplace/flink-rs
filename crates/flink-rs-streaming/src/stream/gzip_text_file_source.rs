// SPDX-License-Identifier: MIT OR Apache-2.0
//! Lazy bounded source for local gzip-compressed UTF-8 text files.

use super::*;

use flate2::read::MultiGzDecoder;
use std::fs::{self, File};
use std::io::{BufRead, BufReader, Lines};
use std::path::PathBuf;

type GzipTextLines = Lines<BufReader<MultiGzDecoder<File>>>;
type GzipLineParser<T> = dyn Fn(String, u64) -> Result<Option<T>, String> + Send + Sync;

impl ExecutionEnvironment {
    /// Creates a bounded source from a gzip-compressed UTF-8 text file.
    ///
    /// Each line becomes one record, including empty lines. CRLF and LF line
    /// endings are supported, as is a final line without a newline. The source
    /// reads concatenated gzip members, reopens the file for each execution,
    /// and emits records without event-time timestamps. Read errors include
    /// the file path and line number.
    pub fn from_gzip_text_file(&self, path: impl Into<PathBuf>) -> DataStream<String> {
        self.add_gzip_lines_source(path.into(), "gzip text file", |line, _line_number| {
            Ok(Some(line))
        })
    }

    pub(super) fn add_gzip_lines_source<T, F>(
        &self,
        path: PathBuf,
        format_name: &'static str,
        parser: F,
    ) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        F: Fn(String, u64) -> Result<Option<T>, String> + Send + Sync + 'static,
    {
        let parser: Arc<GzipLineParser<T>> = Arc::new(parser);
        self.from_polling_source(move || {
            GzipLinesSource::new(path.clone(), format_name, Arc::clone(&parser))
        })
    }
}

struct GzipLinesSource<T> {
    path: PathBuf,
    format_name: &'static str,
    lines: Option<GzipTextLines>,
    line_number: u64,
    parser: Arc<GzipLineParser<T>>,
}

impl<T> GzipLinesSource<T> {
    fn new(path: PathBuf, format_name: &'static str, parser: Arc<GzipLineParser<T>>) -> Self {
        Self {
            path,
            format_name,
            lines: None,
            line_number: 0,
            parser,
        }
    }
}

impl<T> PollingSource<T> for GzipLinesSource<T>
where
    T: Send + Sync + 'static,
{
    fn open(&mut self) -> Result<(), String> {
        self.lines = None;
        self.line_number = 0;

        let metadata = fs::metadata(&self.path).map_err(|error| {
            format!(
                "failed to inspect {} {}: {error}",
                self.format_name,
                self.path.display()
            )
        })?;
        if !metadata.is_file() {
            return Err(format!(
                "{} source path {} is not a regular file",
                self.format_name,
                self.path.display()
            ));
        }

        let file = File::open(&self.path).map_err(|error| {
            format!(
                "failed to open {} {}: {error}",
                self.format_name,
                self.path.display()
            )
        })?;
        self.lines = Some(BufReader::new(MultiGzDecoder::new(file)).lines());
        Ok(())
    }

    fn poll_next(&mut self, _max_wait: Option<Duration>) -> Result<PollingSourcePoll<T>, String> {
        loop {
            let next_line = self
                .lines
                .as_mut()
                .ok_or_else(|| format!("{} {} is not open", self.format_name, self.path.display()))?
                .next();

            match next_line {
                Some(Ok(line)) => {
                    self.line_number = self.line_number.saturating_add(1);
                    if let Some(value) = (self.parser)(line, self.line_number)? {
                        return Ok(PollingSourcePoll::Event(StreamElement::Record(
                            StreamRecord::new(value),
                        )));
                    }
                }
                Some(Err(error)) => {
                    return Err(format!(
                        "failed to read {} {} at line {}: {error}",
                        self.format_name,
                        self.path.display(),
                        self.line_number.saturating_add(1)
                    ));
                }
                None => {
                    self.lines = None;
                    return Ok(PollingSourcePoll::Finished);
                }
            }
        }
    }

    fn close(&mut self) -> Result<(), String> {
        self.lines = None;
        self.line_number = 0;
        Ok(())
    }
}

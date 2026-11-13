// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed bounded sink for local gzip-compressed CSV files.

use super::*;

use std::marker::PhantomData;
use std::path::PathBuf;

impl<T> DataStream<T>
where
    T: serde::Serialize + Send + Sync + 'static,
{
    /// Writes each value as one CSV record to a gzip-compressed file.
    ///
    /// Struct values include a header row with their field names. Tuple values
    /// have no field names and are written by position. Empty streams create a
    /// valid empty gzip member. The sink truncates the file for each execution,
    /// omits event-time timestamps, and finalizes output when it closes.
    pub fn write_gzip_csv_file(&self, path: impl Into<PathBuf>) -> DataStreamSink {
        self.add_gzip_csv_file_sink(path.into(), true)
    }

    /// Writes gzip-compressed CSV records by field order without a header row.
    ///
    /// The sink truncates the file for each execution, omits event-time
    /// timestamps, and finalizes output when it closes.
    pub fn write_gzip_csv_file_without_headers(&self, path: impl Into<PathBuf>) -> DataStreamSink {
        self.add_gzip_csv_file_sink(path.into(), false)
    }

    fn add_gzip_csv_file_sink(&self, path: PathBuf, has_headers: bool) -> DataStreamSink {
        let formatter_path = path.clone();
        self.map_rich(move || GzipCsvLineFormatter {
            path: formatter_path.clone(),
            has_headers,
            first_record: true,
            _value_type: PhantomData,
        })
        .write_gzip_text_file(path)
    }
}

struct GzipCsvLineFormatter<T> {
    path: PathBuf,
    has_headers: bool,
    first_record: bool,
    _value_type: PhantomData<fn() -> T>,
}

impl<T> RichMapFunction<T, String> for GzipCsvLineFormatter<T>
where
    T: serde::Serialize + Send + 'static,
{
    fn open(&mut self) -> Result<(), String> {
        self.first_record = true;
        Ok(())
    }

    fn map(&mut self, value: &T) -> Result<String, String> {
        let mut row = Vec::new();
        {
            let mut writer = csv::WriterBuilder::new()
                .has_headers(self.has_headers && self.first_record)
                .from_writer(&mut row);
            match writer.serialize(value) {
                Ok(()) => writer.flush().map_err(csv::Error::from),
                Err(error) => Err(error),
            }
        }
        .map_err(|error| {
            format!(
                "failed to serialize gzip CSV output {}: {error}",
                self.path.display()
            )
        })?;

        if row.last() == Some(&b'\n') {
            row.pop();
        }
        let line = String::from_utf8(row).map_err(|error| {
            format!(
                "failed to encode gzip CSV output {} as UTF-8: {error}",
                self.path.display()
            )
        })?;
        self.first_record = false;
        Ok(line)
    }
}

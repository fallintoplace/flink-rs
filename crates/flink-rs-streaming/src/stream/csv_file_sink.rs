// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed bounded sink for local CSV files.

use super::*;

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;

impl<T> DataStream<T>
where
    T: serde::Serialize + Send + Sync + 'static,
{
    /// Writes each value as one CSV record to a local file.
    ///
    /// Struct values include a header row with their field names. Tuple values
    /// have no field names and are written by position. Empty streams create
    /// empty files. The sink creates parent directories, truncates the target
    /// file for every execution, ignores event-time timestamps, and flushes
    /// the file when it closes.
    pub fn write_csv_file(&self, path: impl Into<PathBuf>) -> DataStreamSink {
        self.add_csv_file_sink(path.into(), true)
    }

    /// Writes CSV records by field order without a header row.
    ///
    /// The sink creates parent directories, truncates the target file for
    /// every execution, ignores event-time timestamps, and flushes the file
    /// when it closes.
    pub fn write_csv_file_without_headers(&self, path: impl Into<PathBuf>) -> DataStreamSink {
        self.add_csv_file_sink(path.into(), false)
    }

    fn add_csv_file_sink(&self, path: PathBuf, has_headers: bool) -> DataStreamSink {
        self.sink_function(CsvFileSink {
            path,
            has_headers,
            writer: Mutex::new(None),
        })
    }
}

struct CsvFileSink {
    path: PathBuf,
    has_headers: bool,
    writer: Mutex<Option<CsvFileWriter>>,
}

struct CsvFileWriter {
    writer: BufWriter<File>,
    row: Vec<u8>,
    first_record: bool,
}

impl CsvFileSink {
    fn lock_writer(&self) -> MutexGuard<'_, Option<CsvFileWriter>> {
        match self.writer.lock() {
            Ok(writer) => writer,
            Err(poisoned) => {
                // A user serializer can panic while the writer is locked.
                self.writer.clear_poison();
                poisoned.into_inner()
            }
        }
    }
}

impl<T: serde::Serialize> SinkFunction<T> for CsvFileSink {
    fn open(&self) -> Result<(), String> {
        if let Some(parent) = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(|error| {
                format!(
                    "failed to create parent directory for CSV output {}: {error}",
                    self.path.display()
                )
            })?;
        }

        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&self.path)
            .map_err(|error| {
                format!("failed to open CSV output {}: {error}", self.path.display())
            })?;

        *self.lock_writer() = Some(CsvFileWriter {
            writer: BufWriter::new(file),
            row: Vec::new(),
            first_record: true,
        });
        Ok(())
    }

    fn invoke(&self, value: &T, _timestamp: Option<i64>) -> Result<(), String> {
        let mut writer = self.lock_writer();
        let writer = writer
            .as_mut()
            .ok_or_else(|| format!("CSV output {} is not open", self.path.display()))?;
        writer.row.clear();

        // Stage each row in memory so a failed user serializer cannot leave a
        // partial CSV record in the output file.
        let row_result = {
            let mut row_writer = csv::WriterBuilder::new()
                .has_headers(self.has_headers && writer.first_record)
                .from_writer(&mut writer.row);
            match row_writer.serialize(value) {
                Ok(()) => row_writer.flush().map_err(csv::Error::from),
                Err(error) => Err(error),
            }
        };
        row_result.map_err(|error| {
            format!(
                "failed to serialize CSV output {}: {error}",
                self.path.display()
            )
        })?;

        writer.first_record = false;
        writer.writer.write_all(&writer.row).map_err(|error| {
            format!(
                "failed to write CSV output {}: {error}",
                self.path.display()
            )
        })
    }

    fn close(&self) -> Result<(), String> {
        let writer = self.lock_writer().take();
        if let Some(mut writer) = writer {
            writer.writer.flush().map_err(|error| {
                format!(
                    "failed to flush CSV output {}: {error}",
                    self.path.display()
                )
            })?;
        }
        Ok(())
    }
}

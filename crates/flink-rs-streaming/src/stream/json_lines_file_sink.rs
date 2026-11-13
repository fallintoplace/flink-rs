// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed bounded sink for local JSON Lines files.

use super::*;

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;

impl<T> DataStream<T>
where
    T: serde::Serialize + Send + Sync + 'static,
{
    /// Writes each value as one JSON value per line to a local file.
    ///
    /// The sink creates parent directories, truncates the target file when
    /// each execution opens, ignores event-time timestamps, and flushes the
    /// file when the sink closes. Records already written remain in the file
    /// if upstream processing fails.
    pub fn write_json_lines_file(&self, path: impl Into<PathBuf>) -> DataStreamSink {
        self.sink_function(JsonLinesFileSink {
            path: path.into(),
            writer: Mutex::new(None),
        })
    }
}

struct JsonLinesFileSink {
    path: PathBuf,
    writer: Mutex<Option<JsonLinesFileWriter>>,
}

struct JsonLinesFileWriter {
    writer: BufWriter<File>,
    line: Vec<u8>,
}

impl JsonLinesFileSink {
    fn lock_writer(&self) -> MutexGuard<'_, Option<JsonLinesFileWriter>> {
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

impl<T: serde::Serialize> SinkFunction<T> for JsonLinesFileSink {
    fn open(&self) -> Result<(), String> {
        if let Some(parent) = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(|error| {
                format!(
                    "failed to create parent directory for JSON Lines output {}: {error}",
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
                format!(
                    "failed to open JSON Lines output {}: {error}",
                    self.path.display()
                )
            })?;

        let mut writer = self.lock_writer();
        *writer = Some(JsonLinesFileWriter {
            writer: BufWriter::new(file),
            line: Vec::new(),
        });
        Ok(())
    }

    fn invoke(&self, value: &T, _timestamp: Option<i64>) -> Result<(), String> {
        let mut writer = self.lock_writer();
        let writer = writer
            .as_mut()
            .ok_or_else(|| format!("JSON Lines output {} is not open", self.path.display()))?;

        // Keep a serialization error from leaving a partial value in the file.
        writer.line.clear();
        serde_json::to_writer(&mut writer.line, value).map_err(|error| {
            format!(
                "failed to serialize JSON Lines output {}: {error}",
                self.path.display()
            )
        })?;
        writer.line.push(b'\n');
        writer.writer.write_all(&writer.line).map_err(|error| {
            format!(
                "failed to write JSON Lines output {}: {error}",
                self.path.display()
            )
        })
    }

    fn close(&self) -> Result<(), String> {
        let writer = self.lock_writer().take();
        if let Some(mut writer) = writer {
            writer.writer.flush().map_err(|error| {
                format!(
                    "failed to flush JSON Lines output {}: {error}",
                    self.path.display()
                )
            })?;
        }
        Ok(())
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Bounded local text-file sink for displayable stream values.

use super::*;

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;

impl<T> DataStream<T>
where
    T: fmt::Display + Send + Sync + 'static,
{
    /// Writes each value to a local UTF-8 text file, one value per line.
    ///
    /// The sink creates parent directories, truncates the target file when
    /// each execution opens, writes values without their event-time timestamps,
    /// and flushes the file when the sink closes. If processing fails, records
    /// already written remain in the file.
    pub fn write_text_file(&self, path: impl Into<PathBuf>) -> DataStreamSink {
        self.sink_function(TextFileSink {
            path: path.into(),
            writer: Mutex::new(None),
        })
    }
}

struct TextFileSink {
    path: PathBuf,
    writer: Mutex<Option<BufWriter<File>>>,
}

impl<T: fmt::Display> SinkFunction<T> for TextFileSink {
    fn open(&self) -> Result<(), String> {
        if let Some(parent) = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(|error| {
                format!(
                    "failed to create parent directory for text output {}: {error}",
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
                    "failed to open text output {}: {error}",
                    self.path.display()
                )
            })?;

        let mut writer = self
            .writer
            .lock()
            .map_err(|_| format!("text output {} lock is poisoned", self.path.display()))?;
        *writer = Some(BufWriter::new(file));
        Ok(())
    }

    fn invoke(&self, value: &T, _timestamp: Option<i64>) -> Result<(), String> {
        let mut writer = self
            .writer
            .lock()
            .map_err(|_| format!("text output {} lock is poisoned", self.path.display()))?;
        let writer = writer
            .as_mut()
            .ok_or_else(|| format!("text output {} is not open", self.path.display()))?;
        writeln!(writer, "{value}").map_err(|error| {
            format!(
                "failed to write text output {}: {error}",
                self.path.display()
            )
        })
    }

    fn close(&self) -> Result<(), String> {
        let writer = self
            .writer
            .lock()
            .map_err(|_| format!("text output {} lock is poisoned", self.path.display()))?
            .take();
        if let Some(mut writer) = writer {
            writer.flush().map_err(|error| {
                format!(
                    "failed to flush text output {}: {error}",
                    self.path.display()
                )
            })?;
        }
        Ok(())
    }
}

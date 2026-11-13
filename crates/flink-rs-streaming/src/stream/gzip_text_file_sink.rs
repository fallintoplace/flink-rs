// SPDX-License-Identifier: MIT OR Apache-2.0
//! Bounded sink for local gzip-compressed UTF-8 text files.

use super::*;

use flate2::write::GzEncoder;
use flate2::{Compression, GzBuilder};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::PathBuf;

impl<T> DataStream<T>
where
    T: fmt::Display + Send + Sync + 'static,
{
    /// Writes each value as one UTF-8 text line to a gzip-compressed file.
    ///
    /// The sink creates parent directories, truncates the target file for
    /// each execution, omits event-time timestamps, and finalizes the gzip
    /// member when it closes. If processing fails, records already written
    /// remain in a valid gzip stream.
    pub fn write_gzip_text_file(&self, path: impl Into<PathBuf>) -> DataStreamSink {
        self.sink_function(GzipTextFileSink {
            path: path.into(),
            writer: Mutex::new(None),
        })
    }
}

struct GzipTextFileSink {
    path: PathBuf,
    writer: Mutex<Option<GzEncoder<BufWriter<File>>>>,
}

impl GzipTextFileSink {
    fn lock_writer(&self) -> MutexGuard<'_, Option<GzEncoder<BufWriter<File>>>> {
        match self.writer.lock() {
            Ok(writer) => writer,
            Err(poisoned) => {
                // A user formatter can panic while the writer is locked.
                self.writer.clear_poison();
                poisoned.into_inner()
            }
        }
    }
}

impl<T: fmt::Display> SinkFunction<T> for GzipTextFileSink {
    fn open(&self) -> Result<(), String> {
        if let Some(parent) = self
            .path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(|error| {
                format!(
                    "failed to create parent directory for gzip text output {}: {error}",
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
                    "failed to open gzip text output {}: {error}",
                    self.path.display()
                )
            })?;

        let encoder = GzBuilder::new()
            .mtime(0)
            .write(BufWriter::new(file), Compression::default());
        *self.lock_writer() = Some(encoder);
        Ok(())
    }

    fn invoke(&self, value: &T, _timestamp: Option<i64>) -> Result<(), String> {
        let mut writer = self.lock_writer();
        let writer = writer
            .as_mut()
            .ok_or_else(|| format!("gzip text output {} is not open", self.path.display()))?;
        writeln!(writer, "{value}").map_err(|error| {
            format!(
                "failed to write gzip text output {}: {error}",
                self.path.display()
            )
        })
    }

    fn close(&self) -> Result<(), String> {
        let writer = self.lock_writer().take();
        if let Some(writer) = writer {
            let mut output = writer.finish().map_err(|error| {
                format!(
                    "failed to finalize gzip text output {}: {error}",
                    self.path.display()
                )
            })?;
            output.flush().map_err(|error| {
                format!(
                    "failed to flush gzip text output {}: {error}",
                    self.path.display()
                )
            })?;
        }
        Ok(())
    }
}

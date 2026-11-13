// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed bounded sink for local gzip-compressed JSON Lines files.

use super::*;

use std::path::PathBuf;

impl<T> DataStream<T>
where
    T: serde::Serialize + Send + Sync + 'static,
{
    /// Writes each value as one JSON value per line to a gzip-compressed file.
    ///
    /// Serialization uses compact JSON. The sink creates parent directories,
    /// truncates the target file for each execution, omits event-time
    /// timestamps, and finalizes the gzip member when it closes. If upstream
    /// processing fails, records already written remain readable.
    pub fn write_gzip_json_lines_file(&self, path: impl Into<PathBuf>) -> DataStreamSink {
        let path = path.into();
        let error_path = path.clone();
        self.try_map(move |value| {
            serde_json::to_string(value).map_err(|error| {
                format!(
                    "failed to serialize gzip JSON Lines output {}: {error}",
                    error_path.display()
                )
            })
        })
        .write_gzip_text_file(path)
    }
}

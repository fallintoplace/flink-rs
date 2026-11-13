// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed bounded source for local gzip-compressed JSON Lines files.

use super::*;

use std::path::PathBuf;

impl ExecutionEnvironment {
    /// Creates a bounded source from a gzip-compressed JSON Lines file.
    ///
    /// Each nonblank line is deserialized into `T` using Serde. Lines are read
    /// lazily, and parse failures include the file path and line number. The
    /// source reopens the file for every execution and emits records without
    /// event-time timestamps.
    pub fn from_gzip_json_lines_file<T>(&self, path: impl Into<PathBuf>) -> DataStream<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        let path = path.into();
        let error_path = path.clone();
        self.add_gzip_lines_source(path, "gzip JSON Lines file", move |line, line_number| {
            if line.trim().is_empty() {
                return Ok(None);
            }

            serde_json::from_str(&line).map(Some).map_err(|error| {
                format!(
                    "failed to deserialize gzip JSON Lines record in {} at line {line_number}: {error}",
                    error_path.display()
                )
            })
        })
    }
}

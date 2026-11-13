// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed bounded source for local CSV files.

use super::*;

use std::fs::{self, File};
use std::path::PathBuf;

impl ExecutionEnvironment {
    /// Creates a bounded source from a local CSV file with a header row.
    ///
    /// CSV columns are deserialized into `T` using Serde. Struct fields match
    /// header names; record types without named fields follow CSV field order.
    /// Rows are read lazily, and malformed records or I/O failures include the
    /// file path. The file is reopened for every execution, and records have
    /// no event-time timestamps.
    pub fn from_csv_file<T>(&self, path: impl Into<PathBuf>) -> DataStream<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        self.add_csv_file_source(path.into(), true)
    }

    /// Creates a bounded source from a local CSV file without a header row.
    ///
    /// Every row is deserialized into `T` by field order. Rows are read lazily,
    /// and malformed records or I/O failures include the file path. The source
    /// reopens the file for every execution and emits records without
    /// event-time timestamps.
    pub fn from_csv_file_without_headers<T>(&self, path: impl Into<PathBuf>) -> DataStream<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        self.add_csv_file_source(path.into(), false)
    }

    fn add_csv_file_source<T>(&self, path: PathBuf, has_headers: bool) -> DataStream<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        self.from_polling_source(move || CsvFileSource::new(path.clone(), has_headers))
    }
}

struct CsvFileSource<T> {
    path: PathBuf,
    has_headers: bool,
    reader: Option<csv::Reader<File>>,
    headers: Option<csv::StringRecord>,
    record: csv::StringRecord,
    _value_type: PhantomData<fn() -> T>,
}

impl<T> CsvFileSource<T> {
    fn new(path: PathBuf, has_headers: bool) -> Self {
        Self {
            path,
            has_headers,
            reader: None,
            headers: None,
            record: csv::StringRecord::new(),
            _value_type: PhantomData,
        }
    }
}

impl<T> PollingSource<T> for CsvFileSource<T>
where
    T: serde::de::DeserializeOwned + Send + Sync + 'static,
{
    fn open(&mut self) -> Result<(), String> {
        self.reader = None;
        self.headers = None;
        self.record.clear();
        let metadata = fs::metadata(&self.path).map_err(|error| {
            format!(
                "failed to inspect CSV file {}: {error}",
                self.path.display()
            )
        })?;
        if !metadata.is_file() {
            return Err(format!(
                "CSV source path {} is not a regular file",
                self.path.display()
            ));
        }

        let file = File::open(&self.path)
            .map_err(|error| format!("failed to open CSV file {}: {error}", self.path.display()))?;
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(file);
        if self.has_headers {
            let mut headers = csv::StringRecord::new();
            reader.read_record(&mut headers).map_err(|error| {
                format!(
                    "failed to read CSV header in {}: {error}",
                    self.path.display()
                )
            })?;
            self.headers = Some(headers);
        }
        self.reader = Some(reader);
        Ok(())
    }

    fn poll_next(&mut self, _max_wait: Option<Duration>) -> Result<PollingSourcePoll<T>, String> {
        let Self {
            path,
            reader,
            headers,
            record,
            ..
        } = self;
        let reader = reader
            .as_mut()
            .ok_or_else(|| format!("CSV file {} is not open", path.display()))?;
        if !reader
            .read_record(record)
            .map_err(|error| format!("failed to parse CSV record in {}: {error}", path.display()))?
        {
            return Ok(PollingSourcePoll::Finished);
        }

        let value = record.deserialize(headers.as_ref()).map_err(|error| {
            format!(
                "failed to deserialize CSV record in {}: {error}",
                path.display()
            )
        })?;
        Ok(PollingSourcePoll::Event(StreamElement::Record(
            StreamRecord::new(value),
        )))
    }

    fn close(&mut self) -> Result<(), String> {
        self.reader = None;
        self.headers = None;
        self.record.clear();
        Ok(())
    }
}

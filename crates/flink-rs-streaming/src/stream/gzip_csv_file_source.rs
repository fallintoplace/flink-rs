// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed bounded source for local gzip-compressed CSV files.

use super::*;

use flate2::read::MultiGzDecoder;
use std::fs::{self, File};
use std::path::PathBuf;

type GzipCsvReader = csv::Reader<MultiGzDecoder<File>>;

impl ExecutionEnvironment {
    /// Creates a bounded source from a gzip-compressed CSV file with headers.
    ///
    /// CSV columns are deserialized into `T` using Serde. Struct fields match
    /// header names; record types without named fields follow CSV field order.
    /// Rows are read lazily across concatenated gzip members. Parse and read
    /// failures include the file path and record number. The file is reopened
    /// for each execution, and records have no event-time timestamps.
    pub fn from_gzip_csv_file<T>(&self, path: impl Into<PathBuf>) -> DataStream<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        self.add_gzip_csv_file_source(path.into(), true)
    }

    /// Creates a bounded source from a gzip-compressed CSV file without headers.
    ///
    /// Every row is deserialized into `T` by field order. Rows are read lazily
    /// across concatenated gzip members. Parse and read failures include the
    /// file path and record number. The source reopens the file for each
    /// execution and emits records without event-time timestamps.
    pub fn from_gzip_csv_file_without_headers<T>(&self, path: impl Into<PathBuf>) -> DataStream<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        self.add_gzip_csv_file_source(path.into(), false)
    }

    fn add_gzip_csv_file_source<T>(&self, path: PathBuf, has_headers: bool) -> DataStream<T>
    where
        T: serde::de::DeserializeOwned + Send + Sync + 'static,
    {
        self.from_polling_source(move || GzipCsvFileSource::new(path.clone(), has_headers))
    }
}

struct GzipCsvFileSource<T> {
    path: PathBuf,
    has_headers: bool,
    reader: Option<GzipCsvReader>,
    headers: Option<csv::StringRecord>,
    record: csv::StringRecord,
    record_number: u64,
    _value_type: PhantomData<fn() -> T>,
}

impl<T> GzipCsvFileSource<T> {
    fn new(path: PathBuf, has_headers: bool) -> Self {
        Self {
            path,
            has_headers,
            reader: None,
            headers: None,
            record: csv::StringRecord::new(),
            record_number: 0,
            _value_type: PhantomData,
        }
    }
}

impl<T> PollingSource<T> for GzipCsvFileSource<T>
where
    T: serde::de::DeserializeOwned + Send + Sync + 'static,
{
    fn open(&mut self) -> Result<(), String> {
        self.reader = None;
        self.headers = None;
        self.record.clear();
        self.record_number = 0;

        let metadata = fs::symlink_metadata(&self.path).map_err(|error| {
            format!(
                "failed to inspect gzip CSV file {}: {error}",
                self.path.display()
            )
        })?;
        if !metadata.file_type().is_file() {
            return Err(format!(
                "gzip CSV source path {} is not a regular file",
                self.path.display()
            ));
        }

        let file = File::open(&self.path).map_err(|error| {
            format!(
                "failed to open gzip CSV file {}: {error}",
                self.path.display()
            )
        })?;
        let mut reader = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(MultiGzDecoder::new(file));
        if self.has_headers {
            let mut headers = csv::StringRecord::new();
            reader.read_record(&mut headers).map_err(|error| {
                format!(
                    "failed to read gzip CSV header in {}: {error}",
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
            record_number,
            ..
        } = self;
        let reader = reader
            .as_mut()
            .ok_or_else(|| format!("gzip CSV file {} is not open", path.display()))?;
        let next_record_number = record_number.saturating_add(1);
        if !reader.read_record(record).map_err(|error| {
            format!(
                "failed to parse gzip CSV record {} in {}: {error}",
                next_record_number,
                path.display()
            )
        })? {
            return Ok(PollingSourcePoll::Finished);
        }
        *record_number = next_record_number;

        let value = record.deserialize(headers.as_ref()).map_err(|error| {
            format!(
                "failed to deserialize gzip CSV record {} in {}: {error}",
                record_number,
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
        self.record_number = 0;
        Ok(())
    }
}

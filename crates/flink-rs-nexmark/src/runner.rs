// SPDX-License-Identifier: MIT OR Apache-2.0
//! Local query execution and summary metrics.

use std::error::Error;
use std::fmt;
use std::fs::{self, File};
use std::io::{self, BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use flink_rs_streaming::{ExecutionEnvironment, ExecutionError};

use crate::NexmarkQuery;
use crate::model::NexmarkOutput;
use crate::queries::{build_input, build_query};

mod config;
pub use config::{NexmarkConfig, NexmarkRunError, NexmarkRunReport};

#[derive(Default)]
struct SinkMetrics {
    output_records: u64,
    checksum: u64,
}

impl SinkMetrics {
    fn record(&mut self, output: &NexmarkOutput) {
        self.output_records += 1;
        self.checksum = self.checksum.rotate_left(7) ^ output.fingerprint();
    }
}

/// Runs one numbered query over a deterministic generated input stream.
pub fn run_query(
    query: NexmarkQuery,
    config: &NexmarkConfig,
) -> Result<NexmarkRunReport, NexmarkRunError> {
    config.validate()?;

    let processing_time = (query == NexmarkQuery::Q12).then(|| Arc::new(AtomicI64::new(0)));
    let environment = if let Some(clock) = processing_time.as_ref() {
        let clock = Arc::clone(clock);
        ExecutionEnvironment::with_processing_time_provider(move || clock.load(Ordering::SeqCst))
    } else {
        ExecutionEnvironment::new()
    };
    let input = build_input(
        &environment,
        config.event_count,
        config.processing_time_window_ms,
        processing_time,
    );
    let output = build_query(input, query, config);
    let metrics = Arc::new(Mutex::new(SinkMetrics::default()));
    let log_path = if query == NexmarkQuery::Q10 {
        Some(config.output_dir.join("q10-events.log"))
    } else {
        None
    };

    let started = Instant::now();
    if let Some(path) = log_path.as_ref() {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let writer = Arc::new(Mutex::new(BufWriter::new(File::create(path)?)));
        let sink_writer = Arc::clone(&writer);
        let sink_metrics = Arc::clone(&metrics);
        let _sink = output.sink_with_timestamp(move |result, timestamp| {
            let mut writer = sink_writer
                .lock()
                .map_err(|_| io::Error::other("Q10 file lock was poisoned"))?;
            writeln!(writer, "{timestamp:?}\t{result:?}")?;
            sink_metrics
                .lock()
                .map_err(|_| io::Error::other("Q10 metrics lock was poisoned"))?
                .record(result);
            Ok::<_, io::Error>(())
        });
        environment.execute()?;
        writer
            .lock()
            .map_err(|_| NexmarkRunError::MetricsPoisoned)?
            .flush()?;
    } else {
        let sink_metrics = Arc::clone(&metrics);
        let _sink = output.sink(move |result| {
            sink_metrics
                .lock()
                .map_err(|_| "Nexmark metrics lock was poisoned".to_owned())?
                .record(result);
            Ok::<_, String>(())
        });
        environment.execute()?;
    }
    let elapsed = started.elapsed();
    let metrics = metrics
        .lock()
        .map_err(|_| NexmarkRunError::MetricsPoisoned)?;
    let events_per_second = if elapsed.is_zero() {
        0.0
    } else {
        config.event_count as f64 / elapsed.as_secs_f64()
    };

    Ok(NexmarkRunReport {
        query,
        input_events: config.event_count,
        output_records: metrics.output_records,
        elapsed,
        events_per_second,
        checksum: metrics.checksum,
        log_path,
    })
}

/// Runs a query and retains its output for correctness checks.
#[cfg(test)]
pub(crate) fn collect_query(
    query: NexmarkQuery,
    config: &NexmarkConfig,
) -> Result<Vec<NexmarkOutput>, NexmarkRunError> {
    config.validate()?;
    let processing_time = (query == NexmarkQuery::Q12).then(|| Arc::new(AtomicI64::new(0)));
    let environment = if let Some(clock) = processing_time.as_ref() {
        let clock = Arc::clone(clock);
        ExecutionEnvironment::with_processing_time_provider(move || clock.load(Ordering::SeqCst))
    } else {
        ExecutionEnvironment::new()
    };
    let input = build_input(
        &environment,
        config.event_count,
        config.processing_time_window_ms,
        processing_time,
    );
    let output = build_query(input, query, config);
    let collected = output.collect();
    environment.execute()?;
    collected
        .values()
        .map_err(|error| NexmarkRunError::Collection(error.to_string()))
}

#[cfg(test)]
mod tests;

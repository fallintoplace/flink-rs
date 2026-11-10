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

/// Input and time-window settings for the local Nexmark runner.
#[derive(Clone, Debug)]
pub struct NexmarkConfig {
    /// Number of generated input events for each query.
    pub event_count: usize,
    /// Event-time and query-window size in milliseconds.
    pub window_size_ms: i64,
    /// Sliding period for Q5 in milliseconds.
    pub sliding_period_ms: i64,
    /// Event-time session gap for Q11 in milliseconds.
    pub session_gap_ms: i64,
    /// Processing-time window size for Q12 in milliseconds.
    pub processing_time_window_ms: i64,
    /// Directory where Q10 writes its event log.
    pub output_dir: PathBuf,
}

impl Default for NexmarkConfig {
    fn default() -> Self {
        Self {
            event_count: 100_000,
            window_size_ms: 10_000,
            sliding_period_ms: 5_000,
            session_gap_ms: 10_000,
            processing_time_window_ms: 10_000,
            output_dir: PathBuf::from("target/nexmark"),
        }
    }
}

impl NexmarkConfig {
    /// Checks window settings before a job is built.
    pub fn validate(&self) -> Result<(), NexmarkRunError> {
        if self.window_size_ms <= 0 {
            return Err(NexmarkRunError::InvalidConfig(
                "window size must be positive".to_owned(),
            ));
        }
        if self.sliding_period_ms <= 0 || self.sliding_period_ms > self.window_size_ms {
            return Err(NexmarkRunError::InvalidConfig(
                "Q5 sliding period must be in 1..=window size".to_owned(),
            ));
        }
        if self.session_gap_ms <= 0 {
            return Err(NexmarkRunError::InvalidConfig(
                "session gap must be positive".to_owned(),
            ));
        }
        if self.processing_time_window_ms <= 0 {
            return Err(NexmarkRunError::InvalidConfig(
                "processing-time window size must be positive".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Metrics from one local Nexmark query execution.
#[derive(Clone, Debug)]
pub struct NexmarkRunReport {
    /// Query that ran.
    pub query: NexmarkQuery,
    /// Number of generated input events.
    pub input_events: usize,
    /// Number of records written to the query sink.
    pub output_records: u64,
    /// Wall-clock duration of source, query, and sink execution.
    pub elapsed: Duration,
    /// Generated input events per wall-clock second.
    pub events_per_second: f64,
    /// Stable checksum of output records.
    pub checksum: u64,
    /// Output path for Q10, if it wrote a file.
    pub log_path: Option<PathBuf>,
}

/// An error from runner configuration, execution, or the Q10 file sink.
#[derive(Debug)]
pub enum NexmarkRunError {
    /// A query or window option is invalid.
    InvalidConfig(String),
    /// The stream runtime failed the job.
    Execution(ExecutionError),
    /// Reading a collected query result failed.
    Collection(String),
    /// Creating or writing the Q10 output failed.
    Io(io::Error),
    /// The local sink's shared metric state was poisoned.
    MetricsPoisoned,
}

impl fmt::Display for NexmarkRunError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => write!(formatter, "invalid Nexmark config: {message}"),
            Self::Execution(error) => write!(formatter, "Nexmark query failed: {error}"),
            Self::Collection(message) => write!(formatter, "cannot read Nexmark output: {message}"),
            Self::Io(error) => write!(formatter, "Nexmark output failed: {error}"),
            Self::MetricsPoisoned => write!(formatter, "Nexmark sink metrics lock was poisoned"),
        }
    }
}

impl Error for NexmarkRunError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Execution(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::InvalidConfig(_) | Self::Collection(_) | Self::MetricsPoisoned => None,
        }
    }
}

impl From<ExecutionError> for NexmarkRunError {
    fn from(error: ExecutionError) -> Self {
        Self::Execution(error)
    }
}

impl From<io::Error> for NexmarkRunError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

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
mod tests {
    use std::fs;
    use std::time::{SystemTime, UNIX_EPOCH};

    use crate::model::NexmarkOutput;
    use crate::{NexmarkConfig, NexmarkQuery};

    use super::{collect_query, run_query};

    fn test_config() -> NexmarkConfig {
        NexmarkConfig {
            event_count: 1_200,
            ..NexmarkConfig::default()
        }
    }

    #[test]
    fn all_numbered_queries_run_and_return_their_query_results() {
        for query in NexmarkQuery::ALL {
            let output = collect_query(query, &test_config()).unwrap();

            assert!(!output.is_empty(), "{query} returned no results");
            assert!(
                output
                    .iter()
                    .all(|record| record.query_number() == query.number()),
                "{query} returned a result for another query"
            );

            match query {
                NexmarkQuery::Q0 => assert_eq!(output.len(), 1_200),
                NexmarkQuery::Q1 => assert_eq!(output.len(), 944),
                NexmarkQuery::Q2 => assert_eq!(output.len(), 4),
                NexmarkQuery::Q3 => assert!(output.iter().all(|record| matches!(
                    record,
                    NexmarkOutput::Query3LocalSuggestion {
                        seller_state,
                        ..
                    } if matches!(seller_state.as_str(), "CA" | "OR" | "ID")
                ))),
                NexmarkQuery::Q4 => assert!(output.iter().all(|record| matches!(
                    record,
                    NexmarkOutput::Query4AveragePriceByCategory {
                        winning_bid_count,
                        total_price_cents,
                        ..
                    } if *winning_bid_count > 0 && *total_price_cents > 0
                ))),
                NexmarkQuery::Q5 => assert!(output.iter().all(|record| matches!(
                    record,
                    NexmarkOutput::Query5HotItem { bid_count, .. } if *bid_count > 0
                ))),
                NexmarkQuery::Q6 => {
                    assert_eq!(output.len(), 236);
                    assert!(output.iter().all(|record| matches!(
                        record,
                        NexmarkOutput::Query6AverageSellingPriceBySeller {
                            auction_count,
                            total_price_cents,
                            ..
                        } if (1..=10).contains(auction_count) && *total_price_cents > 0
                    )));
                }
                NexmarkQuery::Q7 => assert!(output.iter().all(|record| matches!(
                    record,
                    NexmarkOutput::Query7HighestBid { price_cents, .. } if *price_cents > 0
                ))),
                NexmarkQuery::Q8 => assert_eq!(output.len(), 20),
                NexmarkQuery::Q9 => {
                    assert_eq!(output.len(), 236);
                    assert!(output.iter().all(|record| matches!(
                        record,
                        NexmarkOutput::Query9WinningBid {
                            auction_id,
                            price_cents,
                            ..
                        } if *price_cents == 10_000 + ((auction_id - 1) % 1_000) * 10 + 150
                    )));
                }
                NexmarkQuery::Q10 => assert_eq!(output.len(), 1_200),
                NexmarkQuery::Q11 => assert!(output.iter().all(|record| matches!(
                    record,
                    NexmarkOutput::Query11UserSession { bid_count, .. } if *bid_count > 0
                ))),
                NexmarkQuery::Q12 => assert!(output.iter().all(|record| matches!(
                    record,
                    NexmarkOutput::Query12ProcessingTimeWindow { bid_count, .. } if *bid_count > 0
                ))),
            }
        }
    }

    #[test]
    fn q10_writes_one_log_line_for_each_input_event() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let output_dir = std::env::temp_dir().join(format!("flink-rs-nexmark-{unique}"));
        let config = NexmarkConfig {
            event_count: 60,
            output_dir: output_dir.clone(),
            ..NexmarkConfig::default()
        };

        let report = run_query(NexmarkQuery::Q10, &config).unwrap();
        let log_path = report.log_path.unwrap();
        let lines = fs::read_to_string(&log_path).unwrap();

        assert_eq!(report.output_records, 60);
        assert_eq!(lines.lines().count(), 60);
        fs::remove_dir_all(output_dir).unwrap();
    }

    #[test]
    fn rejects_invalid_sliding_and_processing_time_windows() {
        let config = NexmarkConfig {
            sliding_period_ms: 20_000,
            ..NexmarkConfig::default()
        };
        assert!(config.validate().is_err());

        let config = NexmarkConfig {
            processing_time_window_ms: 0,
            ..NexmarkConfig::default()
        };
        assert!(config.validate().is_err());
    }
}

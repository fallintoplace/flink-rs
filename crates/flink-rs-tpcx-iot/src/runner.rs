// SPDX-License-Identifier: MIT OR Apache-2.0
//! Concurrent ingestion and query execution for the local TPCx-IoT-style workload.

use std::error::Error;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flink_rs_streaming::{ExecutionEnvironment, SinkFunction};

use crate::database::DatabaseClient;
use crate::generator::{TpcxSource, expected_value_sum};
use crate::model::{MAX_EVENT_COUNT_FOR_MS_TIMESTAMPS, QUERY_WINDOW_SIZE_MS, SensorRecord};

const WINDOW_SIZE_MS: i64 = QUERY_WINDOW_SIZE_MS;
const MAX_WORKERS: usize = 256;
const MAX_BATCH_BUFFER_BYTES: usize = 256 * 1024 * 1024;
const CSV_BYTES_PER_RECORD: usize = 1_025;
const MAX_BUFFERED_RECORDS: usize = MAX_BATCH_BUFFER_BYTES / CSV_BYTES_PER_RECORD;
static NEXT_RUN_ID: AtomicU64 = AtomicU64::new(0);

/// Settings for the local TPCx-IoT-style ingestion and analytics workload.
#[derive(Clone, Debug)]
pub struct TpcxIotConfig {
    /// Number of generated 1 KB sensor records.
    pub event_count: usize,
    /// Number of records sent in each database HTTP request.
    pub batch_size: usize,
    /// Number of independent local DataStream jobs that ingest concurrently.
    pub worker_count: usize,
    /// Number of batches between concurrent two-window query cycles.
    pub query_every_batches: usize,
    /// HTTP URLs with distinct host/port pairs for two or more database endpoints.
    pub db_urls: Vec<String>,
    /// TAGDATA table name. It is created if missing and is never truncated.
    pub table_name: String,
}

impl Default for TpcxIotConfig {
    fn default() -> Self {
        Self {
            event_count: 20_000,
            batch_size: 250,
            worker_count: 4,
            query_every_batches: 10,
            db_urls: vec![
                "http://127.0.0.1:5654".to_owned(),
                "http://127.0.0.1:5655".to_owned(),
            ],
            table_name: "FLINK_RS_TPCX_IOT".to_owned(),
        }
    }
}

impl TpcxIotConfig {
    /// Validates the workload dimensions, database URLs, and table name.
    ///
    /// Endpoint validation compares host and port text. DNS aliases can still
    /// point at the same database server.
    pub fn validate(&self) -> Result<(), TpcxIotError> {
        if self.event_count == 0 {
            return Err(TpcxIotError::InvalidConfig(
                "event count must be positive".to_owned(),
            ));
        }
        if self.event_count > MAX_EVENT_COUNT_FOR_MS_TIMESTAMPS {
            return Err(TpcxIotError::InvalidConfig(format!(
                "event count cannot exceed {MAX_EVENT_COUNT_FOR_MS_TIMESTAMPS} with millisecond timestamps"
            )));
        }
        if self.batch_size == 0 {
            return Err(TpcxIotError::InvalidConfig(
                "batch size must be positive".to_owned(),
            ));
        }
        if self.worker_count < 2
            || self.worker_count > self.event_count
            || self.worker_count > MAX_WORKERS
        {
            return Err(TpcxIotError::InvalidConfig(format!(
                "worker count must be between two and the event count, with a maximum of {MAX_WORKERS}"
            )));
        }
        let events_per_worker = self.event_count / self.worker_count
            + usize::from(self.event_count % self.worker_count != 0);
        let max_batch_records = MAX_BUFFERED_RECORDS / self.worker_count;
        if self.batch_size.min(events_per_worker) > max_batch_records {
            return Err(TpcxIotError::InvalidConfig(format!(
                "batch buffers exceed the {} MiB per-run limit; reduce batch size or worker count",
                MAX_BATCH_BUFFER_BYTES / (1024 * 1024)
            )));
        }
        if self.query_every_batches == 0 {
            return Err(TpcxIotError::InvalidConfig(
                "query interval must be positive".to_owned(),
            ));
        }
        if self.db_urls.len() < 2 {
            return Err(TpcxIotError::InvalidConfig(
                "at least two database URLs are required for dual writes".to_owned(),
            ));
        }
        let clients = self
            .db_urls
            .iter()
            .map(|url| DatabaseClient::parse(url))
            .collect::<Result<Vec<_>, _>>()
            .map_err(TpcxIotError::InvalidConfig)?;
        let mut identities = clients
            .iter()
            .map(DatabaseClient::identity)
            .collect::<Vec<_>>();
        identities.sort_unstable();
        identities.dedup();
        if identities.len() != clients.len() {
            return Err(TpcxIotError::InvalidConfig(
                "database URLs must use distinct host and port values; aliases may still reach the same server"
                    .to_owned(),
            ));
        }
        validate_table_name(&self.table_name).map_err(TpcxIotError::InvalidConfig)?;
        u64::try_from(self.event_count)
            .map_err(|_| TpcxIotError::InvalidConfig("event count exceeds u64".to_owned()))?;
        Ok(())
    }
}

/// Per-endpoint write and in-flight query measurements.
#[derive(Clone, Debug, Default)]
pub struct DatabaseRunMetrics {
    /// URL used for this database endpoint.
    pub endpoint: String,
    /// Successfully appended input records.
    pub records_written: u64,
    /// Five-second range queries completed during ingestion.
    pub window_queries: u64,
    /// Rows returned by those range queries, summed across query calls.
    pub window_records_read: u64,
    /// Sum of sensor values returned by those range queries.
    pub window_values_read: f64,
    /// Slowest five-second range query in milliseconds.
    pub max_query_latency_ms: u64,
    /// Rows verified for this run after ingestion finished.
    pub verified_rows: u64,
}

/// Measurements from one local TPCx-IoT-style execution.
#[derive(Clone, Debug)]
pub struct TpcxIotReport {
    /// Number of generated records.
    pub input_events: usize,
    /// Wall-clock time for concurrent ingestion and in-flight queries.
    pub elapsed: Duration,
    /// Generated records per wall-clock second for this local runner.
    pub records_per_second: f64,
    /// Deterministic sum of values generated for this run.
    pub expected_value_sum: u128,
    /// Database endpoint write and query metrics.
    pub databases: Vec<DatabaseRunMetrics>,
    /// Unique prefix used to isolate this run's records.
    pub run_id: String,
}

/// An error while configuring or running the local TPCx-IoT-style workload.
#[derive(Debug)]
pub enum TpcxIotError {
    /// A workload option or database URL is invalid.
    InvalidConfig(String),
    /// A database request failed.
    Database(String),
    /// The local DataStream executor failed.
    Execution(String),
    /// A worker thread terminated unexpectedly.
    WorkerPanicked,
    /// The operating system clock could not provide a Unix timestamp.
    Clock(String),
    /// A shared run-metrics lock was poisoned.
    MetricsPoisoned,
    /// A database did not retain the expected rows or values.
    Integrity {
        /// Endpoint that failed verification.
        endpoint: String,
        /// Expected number of rows for the run.
        expected_rows: u64,
        /// Rows observed for the run.
        actual_rows: u64,
        /// Expected sum of generated readings.
        expected_sum: u128,
        /// Sum returned by the database.
        actual_sum: f64,
    },
}

impl fmt::Display for TpcxIotError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => write!(formatter, "invalid TPCx-IoT config: {message}"),
            Self::Database(message) => {
                write!(formatter, "TPCx-IoT database request failed: {message}")
            }
            Self::Execution(message) => {
                write!(formatter, "TPCx-IoT stream execution failed: {message}")
            }
            Self::WorkerPanicked => write!(formatter, "TPCx-IoT worker thread panicked"),
            Self::Clock(message) => write!(formatter, "TPCx-IoT clock failed: {message}"),
            Self::MetricsPoisoned => write!(formatter, "TPCx-IoT metrics lock was poisoned"),
            Self::Integrity {
                endpoint,
                expected_rows,
                actual_rows,
                expected_sum,
                actual_sum,
            } => write!(
                formatter,
                "{endpoint} stored {actual_rows} rows and sum {actual_sum}, expected {expected_rows} rows and sum {expected_sum}"
            ),
        }
    }
}

impl Error for TpcxIotError {}

/// Runs concurrent DataStream ingestion, periodic two-window queries, and final row verification.
///
/// Each generated batch is sent to every configured endpoint. This checks
/// application-level dual writes, not database-managed replication or an
/// official TPCx-IoT result.
pub fn run_tpcx_iot(config: &TpcxIotConfig) -> Result<TpcxIotReport, TpcxIotError> {
    config.validate()?;
    let clients = config
        .db_urls
        .iter()
        .map(|url| DatabaseClient::parse(url))
        .collect::<Result<Vec<_>, _>>()
        .map_err(TpcxIotError::InvalidConfig)?;
    for client in &clients {
        client
            .create_table(&config.table_name)
            .map_err(TpcxIotError::Database)?;
    }

    let event_count = u64::try_from(config.event_count)
        .map_err(|_| TpcxIotError::InvalidConfig("event count exceeds u64".to_owned()))?;
    let expected_sum = expected_value_sum(event_count).map_err(TpcxIotError::InvalidConfig)?;
    let base_timestamp_ms = current_time_ms()?;
    let run_id = create_run_id(base_timestamp_ms)?;
    let shared_clients: Arc<[DatabaseClient]> = clients.clone().into();
    let metrics = Arc::new(Mutex::new(
        clients
            .iter()
            .map(|client| DatabaseRunMetrics {
                endpoint: client.endpoint().to_owned(),
                ..DatabaseRunMetrics::default()
            })
            .collect::<Vec<_>>(),
    ));

    let started = Instant::now();
    let mut handles = Vec::with_capacity(config.worker_count);
    for worker_id in 0..config.worker_count {
        let worker_id = u64::try_from(worker_id)
            .map_err(|_| TpcxIotError::InvalidConfig("worker index exceeds u64".to_owned()))?;
        let worker_count = u64::try_from(config.worker_count)
            .map_err(|_| TpcxIotError::InvalidConfig("worker count exceeds u64".to_owned()))?;
        let run_id = run_id.clone();
        let clients = Arc::clone(&shared_clients);
        let metrics = Arc::clone(&metrics);
        let table_name = config.table_name.clone();
        let batch_size = config.batch_size;
        let query_every_batches = config.query_every_batches;
        let worker = move || {
            let environment = ExecutionEnvironment::new();
            let source_run_id = run_id.clone();
            let input = environment.from_polling_source(move || {
                TpcxSource::new(
                    event_count,
                    worker_id,
                    worker_count,
                    base_timestamp_ms,
                    source_run_id.clone(),
                )
            });
            input.sink_function(TpcxDatabaseSink::new(
                clients,
                metrics,
                table_name,
                run_id,
                base_timestamp_ms,
                batch_size,
                query_every_batches,
            ));
            environment
                .execute()
                .map(|_| ())
                .map_err(|error| error.to_string())
        };
        match thread::Builder::new()
            .name(format!("tpcx-iot-{worker_id}"))
            .spawn(worker)
        {
            Ok(handle) => handles.push(handle),
            Err(error) => {
                for handle in handles {
                    let _ = handle.join();
                }
                return Err(TpcxIotError::Execution(error.to_string()));
            }
        }
    }

    let mut worker_error = None;
    for handle in handles {
        match handle.join() {
            Ok(Ok(())) => {}
            Ok(Err(message)) if worker_error.is_none() => {
                worker_error = Some(TpcxIotError::Execution(message));
            }
            Err(_) if worker_error.is_none() => worker_error = Some(TpcxIotError::WorkerPanicked),
            _ => {}
        }
    }
    if let Some(error) = worker_error {
        return Err(error);
    }
    let elapsed = started.elapsed();

    let mut endpoint_metrics = metrics
        .lock()
        .map_err(|_| TpcxIotError::MetricsPoisoned)?
        .clone();
    for (client, database_metrics) in clients.iter().zip(endpoint_metrics.iter_mut()) {
        let actual = verify_until_complete(
            client,
            &config.table_name,
            &run_id,
            base_timestamp_ms,
            event_count,
            expected_sum,
        )?;
        database_metrics.verified_rows = actual.rows;
    }

    Ok(TpcxIotReport {
        input_events: config.event_count,
        elapsed,
        records_per_second: if elapsed.is_zero() {
            0.0
        } else {
            config.event_count as f64 / elapsed.as_secs_f64()
        },
        expected_value_sum: expected_sum,
        databases: endpoint_metrics,
        run_id,
    })
}

fn verify_until_complete(
    client: &DatabaseClient,
    table: &str,
    run_id: &str,
    base_timestamp_ms: i64,
    expected_rows: u64,
    expected_sum: u128,
) -> Result<crate::database::QueryAggregate, TpcxIotError> {
    let expected_sum_f64 = expected_sum as f64;
    let tolerance = (expected_sum_f64.abs() * f64::EPSILON * 4.0).max(1.0);
    let mut actual = crate::database::QueryAggregate::default();
    for attempt in 0..100 {
        actual = client
            .verify_run(table, run_id)
            .map_err(TpcxIotError::Database)?;
        let first_window = client
            .query_window(
                table,
                run_id,
                base_timestamp_ms,
                base_timestamp_ms + WINDOW_SIZE_MS,
            )
            .map_err(TpcxIotError::Database)?;
        let second_start = base_timestamp_ms + WINDOW_SIZE_MS;
        let second_window = client
            .query_window(table, run_id, second_start, second_start + WINDOW_SIZE_MS)
            .map_err(TpcxIotError::Database)?;
        let window_rows = first_window.rows.checked_add(second_window.rows);
        let window_sum = first_window.value_sum + second_window.value_sum;
        if actual.rows == expected_rows
            && (actual.value_sum - expected_sum_f64).abs() <= tolerance
            && window_rows == Some(expected_rows)
            && (window_sum - expected_sum_f64).abs() <= tolerance
        {
            return Ok(actual);
        }
        if attempt < 99 {
            thread::sleep(Duration::from_millis(100));
        }
    }
    Err(TpcxIotError::Integrity {
        endpoint: client.endpoint().to_owned(),
        expected_rows,
        actual_rows: actual.rows,
        expected_sum,
        actual_sum: actual.value_sum,
    })
}

fn validate_table_name(table: &str) -> Result<(), String> {
    let mut bytes = table.bytes();
    let Some(first) = bytes.next() else {
        return Err("table name cannot be empty".to_owned());
    };
    if !first.is_ascii_alphabetic()
        || table.len() > 128
        || !bytes.all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
    {
        return Err(
            "table name must start with a letter and contain only letters, digits, and underscores"
                .to_owned(),
        );
    }
    Ok(())
}

fn current_time_ms() -> Result<i64, TpcxIotError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| TpcxIotError::Clock(error.to_string()))?;
    i64::try_from(elapsed.as_millis())
        .map_err(|_| TpcxIotError::Clock("Unix timestamp exceeds i64".to_owned()))
}

fn create_run_id(timestamp_ms: i64) -> Result<String, TpcxIotError> {
    let timestamp_ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| TpcxIotError::Clock(error.to_string()))?
        .as_nanos();
    Ok(format!(
        "run-{timestamp_ms}-{timestamp_ns}-{}-{}",
        std::process::id(),
        NEXT_RUN_ID.fetch_add(1, Ordering::Relaxed)
    ))
}

struct SinkState {
    records: Vec<SensorRecord>,
    batch_count: usize,
}

struct TpcxDatabaseSink {
    clients: Arc<[DatabaseClient]>,
    metrics: Arc<Mutex<Vec<DatabaseRunMetrics>>>,
    table_name: String,
    run_id: String,
    base_timestamp_ms: i64,
    batch_size: usize,
    query_every_batches: usize,
    state: Mutex<SinkState>,
}

impl TpcxDatabaseSink {
    fn new(
        clients: Arc<[DatabaseClient]>,
        metrics: Arc<Mutex<Vec<DatabaseRunMetrics>>>,
        table_name: String,
        run_id: String,
        base_timestamp_ms: i64,
        batch_size: usize,
        query_every_batches: usize,
    ) -> Self {
        Self {
            clients,
            metrics,
            table_name,
            run_id,
            base_timestamp_ms,
            batch_size,
            query_every_batches,
            state: Mutex::new(SinkState {
                records: Vec::new(),
                batch_count: 0,
            }),
        }
    }

    fn flush(&self, state: &mut SinkState) -> Result<(), String> {
        if state.records.is_empty() {
            return Ok(());
        }
        let records = std::mem::take(&mut state.records);
        state.records = Vec::new();
        let capacity = records
            .len()
            .checked_mul(CSV_BYTES_PER_RECORD)
            .ok_or_else(|| "TPCx-IoT batch CSV size exceeds usize".to_owned())?;
        let mut csv = String::with_capacity(capacity);
        for record in &records {
            csv.push_str(&record.csv_row()?);
            csv.push('\n');
        }
        for (index, client) in self.clients.iter().enumerate() {
            client.append_rows(&self.table_name, &csv)?;
            let mut metrics = self
                .metrics
                .lock()
                .map_err(|_| "TPCx-IoT metrics lock was poisoned".to_owned())?;
            let endpoint = metrics
                .get_mut(index)
                .ok_or_else(|| "TPCx-IoT endpoint metrics are missing".to_owned())?;
            let record_count = u64::try_from(records.len())
                .map_err(|_| "TPCx-IoT batch size exceeds u64".to_owned())?;
            endpoint.records_written = endpoint
                .records_written
                .checked_add(record_count)
                .ok_or_else(|| "TPCx-IoT write count exceeds u64".to_owned())?;
        }
        state.batch_count = state
            .batch_count
            .checked_add(1)
            .ok_or_else(|| "TPCx-IoT batch count exceeds usize".to_owned())?;
        if state.batch_count % self.query_every_batches == 0 {
            self.run_two_window_queries()?;
        }
        Ok(())
    }

    fn run_two_window_queries(&self) -> Result<(), String> {
        for window_index in 0..2_i64 {
            let start_ms = self
                .base_timestamp_ms
                .checked_add(window_index * WINDOW_SIZE_MS)
                .ok_or_else(|| "query window start exceeds i64".to_owned())?;
            let end_ms = start_ms
                .checked_add(WINDOW_SIZE_MS)
                .ok_or_else(|| "query window end exceeds i64".to_owned())?;
            for (index, client) in self.clients.iter().enumerate() {
                let started = Instant::now();
                let aggregate =
                    client.query_window(&self.table_name, &self.run_id, start_ms, end_ms)?;
                let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                let mut metrics = self
                    .metrics
                    .lock()
                    .map_err(|_| "TPCx-IoT metrics lock was poisoned".to_owned())?;
                let endpoint = metrics
                    .get_mut(index)
                    .ok_or_else(|| "TPCx-IoT endpoint metrics are missing".to_owned())?;
                endpoint.window_queries = endpoint
                    .window_queries
                    .checked_add(1)
                    .ok_or_else(|| "TPCx-IoT query count exceeds u64".to_owned())?;
                endpoint.window_records_read = endpoint
                    .window_records_read
                    .checked_add(aggregate.rows)
                    .ok_or_else(|| "TPCx-IoT query row count exceeds u64".to_owned())?;
                endpoint.window_values_read += aggregate.value_sum;
                endpoint.max_query_latency_ms = endpoint.max_query_latency_ms.max(elapsed_ms);
            }
        }
        Ok(())
    }
}

impl SinkFunction<SensorRecord> for TpcxDatabaseSink {
    fn invoke(&self, record: &SensorRecord, _timestamp: Option<i64>) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "TPCx-IoT sink buffer lock was poisoned".to_owned())?;
        state.records.push(record.clone());
        if state.records.len() >= self.batch_size {
            self.flush(&mut state)?;
        }
        Ok(())
    }

    fn close(&self) -> Result<(), String> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| "TPCx-IoT sink buffer lock was poisoned".to_owned())?;
        self.flush(&mut state)?;
        self.run_two_window_queries()
    }
}

#[cfg(test)]
mod tests {
    use super::{
        MAX_BUFFERED_RECORDS, MAX_WORKERS, TpcxIotConfig, TpcxIotError, create_run_id,
        validate_table_name,
    };
    use crate::model::MAX_EVENT_COUNT_FOR_MS_TIMESTAMPS;

    #[test]
    fn defaults_use_two_distinct_endpoints_and_validate() {
        let config = TpcxIotConfig::default();
        assert_eq!(config.event_count, 20_000);
        assert_eq!(config.worker_count, 4);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn rejects_empty_dimensions_and_missing_database_replica() {
        let config = TpcxIotConfig {
            event_count: 0,
            ..TpcxIotConfig::default()
        };
        assert!(matches!(
            config.validate(),
            Err(TpcxIotError::InvalidConfig(_))
        ));

        let config = TpcxIotConfig {
            event_count: MAX_EVENT_COUNT_FOR_MS_TIMESTAMPS + 1,
            worker_count: 2,
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_err());

        let config = TpcxIotConfig {
            batch_size: 0,
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_err());

        let config = TpcxIotConfig {
            event_count: 2,
            batch_size: usize::MAX,
            worker_count: 2,
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_ok());

        let config = TpcxIotConfig {
            event_count: MAX_EVENT_COUNT_FOR_MS_TIMESTAMPS,
            batch_size: MAX_BUFFERED_RECORDS / 2 + 1,
            worker_count: 2,
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_err());

        let config = TpcxIotConfig {
            worker_count: 0,
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_err());

        let config = TpcxIotConfig {
            worker_count: 1,
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_err());

        let config = TpcxIotConfig {
            event_count: MAX_WORKERS + 1,
            worker_count: MAX_WORKERS + 1,
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_err());

        let config = TpcxIotConfig {
            query_every_batches: 0,
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_err());

        let config = TpcxIotConfig {
            db_urls: vec!["http://127.0.0.1:5654".to_owned()],
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn rejects_duplicate_database_endpoints() {
        let config = TpcxIotConfig {
            db_urls: vec![
                "http://localhost:5654".to_owned(),
                "http://localhost:5654/".to_owned(),
            ],
            ..TpcxIotConfig::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn table_names_are_safe_sql_identifiers() {
        for valid in ["T", "FLINK_RS_TPCX_IOT", "SENSOR_007"] {
            assert!(validate_table_name(valid).is_ok());
        }
        for invalid in ["", "7TABLE", "TABLE-NAME", "TABLE; DROP TABLE T", "A.B"] {
            assert!(validate_table_name(invalid).is_err(), "{invalid:?}");
        }
        assert!(validate_table_name(&"A".repeat(129)).is_err());
    }

    #[test]
    fn run_ids_are_safe_and_unique_within_a_process() {
        let first = create_run_id(1_700_000_000_000).unwrap();
        let second = create_run_id(1_700_000_000_000).unwrap();
        assert!(first.starts_with("run-1700000000000-"));
        assert_ne!(first, second);
    }
}

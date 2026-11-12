// SPDX-License-Identifier: MIT OR Apache-2.0
//! Nexmark configuration, run reports, and typed errors.

use super::*;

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

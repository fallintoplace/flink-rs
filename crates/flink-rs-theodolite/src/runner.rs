// SPDX-License-Identifier: MIT OR Apache-2.0
//! Build and run local adapters for Theodolite's four workload shapes.

use std::error::Error;
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use flink_rs_streaming::{
    DataStream, ExecutionEnvironment, ExecutionError, SlidingEventTimeWindows, TriggerContext,
    TriggerResult, TumblingEventTimeWindows, WindowTrigger,
};

use crate::generator::MeasurementSource;
use crate::model::{
    DimensionValue, FormattedOutput, Measurement, StatisticsFunction, StatisticsOutput,
    format_measurement,
};

const DAY_MILLIS: i64 = 86_400_000;
const HOUR_MILLIS: i64 = 3_600_000;

/// One of the four Theodolite stream-processing workload shapes.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TheodoliteWorkload {
    /// UC1: convert each generated sensor record to a local JSON summary.
    Uc1,
    /// UC2: aggregate sensor statistics in non-overlapping event-time windows.
    Uc2,
    /// UC3: group by sensor and local hour, then aggregate sliding windows.
    Uc3,
    /// UC4: expand each sensor reading to its configured ancestor groups.
    Uc4,
}

impl TheodoliteWorkload {
    /// Parses a workload number or its `ucN` spelling.
    pub fn parse(value: &str) -> Result<Self, String> {
        match value {
            "1" | "uc1" | "UC1" => Ok(Self::Uc1),
            "2" | "uc2" | "UC2" => Ok(Self::Uc2),
            "3" | "uc3" | "UC3" => Ok(Self::Uc3),
            "4" | "uc4" | "UC4" => Ok(Self::Uc4),
            _ => Err(format!(
                "unknown Theodolite workload {value:?}; use 1, 2, 3, or 4"
            )),
        }
    }

    /// Returns the lowercase UC identifier for this workload.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Uc1 => "uc1",
            Self::Uc2 => "uc2",
            Self::Uc3 => "uc3",
            Self::Uc4 => "uc4",
        }
    }
}

/// Input and workload settings for one local Theodolite-shaped run.
#[derive(Clone, Debug)]
pub struct TheodoliteConfig {
    /// Workload to execute. Defaults to UC2 downsampling.
    pub workload: TheodoliteWorkload,
    /// Number of generated sensor events.
    pub event_count: usize,
    /// Logical timestamp rate and optional source pacing rate, in events/sec.
    pub load_target_hz: u64,
    /// Whether the source waits to match `load_target_hz`.
    pub paced: bool,
    /// Number of deterministic sensor identifiers in the source.
    pub sensor_count: usize,
    /// Event-time window size in milliseconds for UC2, UC3, and UC4.
    pub window_size_ms: i64,
    /// Sliding window advance in milliseconds for UC3.
    pub window_advance_ms: i64,
    /// Fixed UTC offset used by UC3's hour-of-day key, in minutes.
    pub utc_offset_minutes: i32,
    /// Processing-time interval for UC3's early window updates, in milliseconds.
    pub trigger_interval_ms: i64,
    /// Number of parent levels per sensor in the UC4 hierarchy fan-out.
    pub hierarchy_levels: usize,
    /// Number of child identifiers per parent in the UC4 hierarchy.
    pub branching_factor: u64,
}

impl Default for TheodoliteConfig {
    fn default() -> Self {
        Self {
            workload: TheodoliteWorkload::Uc2,
            event_count: 10_000,
            load_target_hz: 1_000,
            paced: true,
            sensor_count: 1_000,
            window_size_ms: 60_000,
            window_advance_ms: 10_000,
            utc_offset_minutes: 0,
            trigger_interval_ms: 1_000,
            hierarchy_levels: 3,
            branching_factor: 4,
        }
    }
}

impl TheodoliteConfig {
    /// Checks source, window, timezone, and hierarchy settings.
    pub fn validate(&self) -> Result<(), TheodoliteRunError> {
        if self.load_target_hz == 0 {
            return Err(TheodoliteRunError::InvalidConfig(
                "load target must be positive".to_owned(),
            ));
        }
        if self.sensor_count == 0 {
            return Err(TheodoliteRunError::InvalidConfig(
                "sensor count must be positive".to_owned(),
            ));
        }
        if self.workload != TheodoliteWorkload::Uc1 && self.window_size_ms <= 0 {
            return Err(TheodoliteRunError::InvalidConfig(
                "window size must be positive".to_owned(),
            ));
        }
        if self.workload == TheodoliteWorkload::Uc3
            && (self.window_advance_ms <= 0 || self.window_advance_ms > DAY_MILLIS * 366)
        {
            return Err(TheodoliteRunError::InvalidConfig(
                "UC3 window advance must be in 1..=31,622,400,000 milliseconds".to_owned(),
            ));
        }
        if self.workload == TheodoliteWorkload::Uc3 && self.trigger_interval_ms <= 0 {
            return Err(TheodoliteRunError::InvalidConfig(
                "UC3 trigger interval must be positive".to_owned(),
            ));
        }
        if !(-14 * 60..=14 * 60).contains(&self.utc_offset_minutes) {
            return Err(TheodoliteRunError::InvalidConfig(
                "UTC offset must be between -840 and 840 minutes".to_owned(),
            ));
        }
        if self.hierarchy_levels == 0 || self.hierarchy_levels > 32 {
            return Err(TheodoliteRunError::InvalidConfig(
                "hierarchy levels must be in 1..=32".to_owned(),
            ));
        }
        if self.branching_factor == 0 {
            return Err(TheodoliteRunError::InvalidConfig(
                "hierarchy branching factor must be positive".to_owned(),
            ));
        }
        let last_index = self.event_count.saturating_sub(1) as u128;
        let last_timestamp = last_index.checked_mul(1_000).ok_or_else(|| {
            TheodoliteRunError::InvalidConfig("event timestamp exceeds i64".to_owned())
        })? / u128::from(self.load_target_hz);
        i64::try_from(last_timestamp).map_err(|_| {
            TheodoliteRunError::InvalidConfig("event timestamp exceeds i64".to_owned())
        })?;
        if self.paced {
            let last_offset = last_index.checked_mul(1_000_000_000).ok_or_else(|| {
                TheodoliteRunError::InvalidConfig("event schedule exceeds u64".to_owned())
            })? / u128::from(self.load_target_hz);
            u64::try_from(last_offset).map_err(|_| {
                TheodoliteRunError::InvalidConfig("event schedule exceeds u64".to_owned())
            })?;
        }
        Ok(())
    }
}

/// Measurements from one local workload run.
#[derive(Clone, Debug)]
pub struct TheodoliteRunReport {
    /// Workload executed by this run.
    pub workload: TheodoliteWorkload,
    /// Number of generated input events.
    pub input_events: usize,
    /// Number of records sent to the local output sink.
    pub output_records: usize,
    /// Wall-clock time spent executing the graph.
    pub elapsed: Duration,
    /// Input events processed per wall-clock second.
    pub input_events_per_second: f64,
    /// Average last-input-to-output latency in milliseconds.
    pub average_latency_ms: f64,
    /// Median latency upper bound in milliseconds from a base-2 histogram.
    pub p50_latency_ms_upper_bound: u64,
    /// 95th percentile latency upper bound in milliseconds from a base-2 histogram.
    pub p95_latency_ms_upper_bound: u64,
    /// Maximum last-input-to-output latency in milliseconds.
    pub max_latency_ms: u64,
    /// FNV-1a checksum over serialized output records.
    pub checksum: u64,
}

/// Configuration or execution failure from the local Theodolite runner.
#[derive(Debug)]
pub enum TheodoliteRunError {
    /// A workload setting is invalid.
    InvalidConfig(String),
    /// The local stream executor failed the graph.
    Execution(ExecutionError),
    /// An output record could not be serialized as JSON.
    Serialization(serde_json::Error),
    /// The output metrics lock was poisoned.
    MetricsPoisoned,
}

impl fmt::Display for TheodoliteRunError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => {
                write!(formatter, "invalid Theodolite config: {message}")
            }
            Self::Execution(error) => write!(formatter, "Theodolite workload failed: {error}"),
            Self::Serialization(error) => {
                write!(formatter, "Theodolite output serialization failed: {error}")
            }
            Self::MetricsPoisoned => write!(formatter, "Theodolite metrics lock was poisoned"),
        }
    }
}

impl Error for TheodoliteRunError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Execution(error) => Some(error),
            Self::Serialization(error) => Some(error),
            Self::InvalidConfig(_) | Self::MetricsPoisoned => None,
        }
    }
}

impl From<ExecutionError> for TheodoliteRunError {
    fn from(error: ExecutionError) -> Self {
        Self::Execution(error)
    }
}

impl From<serde_json::Error> for TheodoliteRunError {
    fn from(error: serde_json::Error) -> Self {
        Self::Serialization(error)
    }
}

/// Runs one deterministic Theodolite-shaped pipeline on the local executor.
pub fn run_theodolite(
    config: &TheodoliteConfig,
) -> Result<TheodoliteRunReport, TheodoliteRunError> {
    config.validate()?;
    let environment = ExecutionEnvironment::new();
    let source_config = config.clone();
    let input = environment.from_polling_source(move || MeasurementSource::new(&source_config));
    let output = build_workload(input, config)?;

    let metrics = Arc::new(Mutex::new(OutputMetrics::default()));
    output.sink({
        let metrics = Arc::clone(&metrics);
        move |record| {
            let mut metrics = metrics
                .lock()
                .map_err(|_| "Theodolite output metrics lock was poisoned".to_owned())?;
            metrics.record(record);
            Ok::<(), String>(())
        }
    });

    let started = Instant::now();
    environment.execute()?;
    let elapsed = started.elapsed();
    let metrics = metrics
        .lock()
        .map_err(|_| TheodoliteRunError::MetricsPoisoned)?;
    let input_events_per_second = if elapsed.is_zero() {
        0.0
    } else {
        config.event_count as f64 / elapsed.as_secs_f64()
    };

    Ok(TheodoliteRunReport {
        workload: config.workload,
        input_events: config.event_count,
        output_records: metrics.output_records,
        elapsed,
        input_events_per_second,
        average_latency_ms: if metrics.latency_count == 0 {
            0.0
        } else {
            metrics.latency_sum_ms as f64 / metrics.latency_count as f64
        },
        p50_latency_ms_upper_bound: metrics.percentile_upper_bound(50),
        p95_latency_ms_upper_bound: metrics.percentile_upper_bound(95),
        max_latency_ms: metrics.max_latency_ms,
        checksum: metrics.checksum,
    })
}

fn build_workload(
    input: DataStream<Measurement>,
    config: &TheodoliteConfig,
) -> Result<DataStream<FormattedOutput>, TheodoliteRunError> {
    if config.workload == TheodoliteWorkload::Uc1 {
        return Ok(input.try_map(format_measurement));
    }

    let dimensions = match config.workload {
        TheodoliteWorkload::Uc1 => unreachable!("UC1 returns before dimension mapping"),
        TheodoliteWorkload::Uc2 => input.map(|record| DimensionValue {
            key: format!("sensor-{}", record.sensor_id),
            timestamp_ms: record.timestamp_ms,
            value_w: record.value_w,
            created_at: record.created_at,
        }),
        TheodoliteWorkload::Uc3 => {
            let utc_offset_minutes = config.utc_offset_minutes;
            input.try_map(move |record| {
                let offset_ms = i64::from(utc_offset_minutes) * 60_000;
                let local_timestamp_ms = record
                    .timestamp_ms
                    .checked_add(offset_ms)
                    .ok_or_else(|| "local sensor timestamp exceeds i64".to_owned())?;
                let hour = local_timestamp_ms.rem_euclid(DAY_MILLIS) / HOUR_MILLIS;
                Ok::<_, String>(DimensionValue {
                    key: format!("sensor-{}:hour-{hour:02}", record.sensor_id),
                    timestamp_ms: record.timestamp_ms,
                    value_w: record.value_w,
                    created_at: record.created_at,
                })
            })
        }
        TheodoliteWorkload::Uc4 => {
            let hierarchy_levels = config.hierarchy_levels;
            let branching_factor = config.branching_factor;
            input.flat_map(move |record| {
                let mut child = record.sensor_id;
                let mut groups = Vec::with_capacity(hierarchy_levels);
                for level in 1..=hierarchy_levels {
                    child /= branching_factor;
                    groups.push(DimensionValue {
                        key: format!("level-{level}:group-{child}"),
                        timestamp_ms: record.timestamp_ms,
                        value_w: record.value_w,
                        created_at: record.created_at,
                    });
                }
                groups
            })
        }
    };

    let keyed = dimensions.key_by(|value| value.key.clone());
    let aggregated: DataStream<StatisticsOutput> = match config.workload {
        TheodoliteWorkload::Uc2 | TheodoliteWorkload::Uc4 => {
            let window = TumblingEventTimeWindows::new(config.window_size_ms, 0)
                .map_err(|error| TheodoliteRunError::InvalidConfig(error.to_string()))?;
            keyed.window(window).aggregate(StatisticsFunction)
        }
        TheodoliteWorkload::Uc3 => {
            let window =
                SlidingEventTimeWindows::new(config.window_size_ms, config.window_advance_ms, 0)
                    .map_err(|error| TheodoliteRunError::InvalidConfig(error.to_string()))?;
            keyed
                .window(window)
                .trigger(ContinuousProcessingTimeTrigger {
                    interval_ms: config.trigger_interval_ms,
                })
                .map_err(|error| TheodoliteRunError::InvalidConfig(error.to_string()))?
                .aggregate(StatisticsFunction)
        }
        TheodoliteWorkload::Uc1 => unreachable!("UC1 returns before window aggregation"),
    };
    Ok(aggregated.try_map(StatisticsOutput::formatted))
}

struct OutputMetrics {
    output_records: usize,
    checksum: u64,
    latency_count: u64,
    latency_sum_ms: u128,
    latency_buckets: [u64; 65],
    max_latency_ms: u64,
}

impl Default for OutputMetrics {
    fn default() -> Self {
        Self {
            output_records: 0,
            checksum: 0xcbf2_9ce4_8422_2325,
            latency_count: 0,
            latency_sum_ms: 0,
            latency_buckets: [0; 65],
            max_latency_ms: 0,
        }
    }
}

impl OutputMetrics {
    fn record(&mut self, output: &FormattedOutput) {
        self.output_records = self.output_records.saturating_add(1);
        for byte in output.json.bytes().chain(std::iter::once(0xff)) {
            self.checksum ^= u64::from(byte);
            self.checksum = self.checksum.wrapping_mul(0x0000_0100_0000_01b3);
        }
        self.latency_count = self.latency_count.saturating_add(1);
        self.latency_sum_ms = self
            .latency_sum_ms
            .saturating_add(u128::from(output.latency_ms));
        self.max_latency_ms = self.max_latency_ms.max(output.latency_ms);
        let bucket = latency_bucket(output.latency_ms);
        self.latency_buckets[bucket] = self.latency_buckets[bucket].saturating_add(1);
    }

    fn percentile_upper_bound(&self, percentile: u64) -> u64 {
        if self.latency_count == 0 {
            return 0;
        }
        let percentile = percentile.clamp(1, 100);
        let rank = (u128::from(self.latency_count) * u128::from(percentile)).div_ceil(100) as u64;
        let mut seen = 0_u64;
        for (bucket, count) in self.latency_buckets.iter().enumerate() {
            seen = seen.saturating_add(*count);
            if seen >= rank {
                return bucket_upper_bound(bucket);
            }
        }
        u64::MAX
    }
}

fn latency_bucket(milliseconds: u64) -> usize {
    if milliseconds == 0 {
        0
    } else {
        (u64::BITS - milliseconds.leading_zeros()) as usize
    }
}

fn bucket_upper_bound(bucket: usize) -> u64 {
    if bucket == 0 {
        0
    } else if bucket == u64::BITS as usize {
        u64::MAX
    } else {
        (1_u64 << bucket) - 1
    }
}

struct ContinuousProcessingTimeTrigger {
    interval_ms: i64,
}

impl WindowTrigger<DimensionValue> for ContinuousProcessingTimeTrigger {
    fn on_element(
        &self,
        _value: &DimensionValue,
        _timestamp: Option<i64>,
        window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        let next_fire = *context
            .state::<Option<i64>>("next-periodic-update")
            .map_err(|error| error.to_string())?;
        if next_fire.is_none() {
            let current_time = context.current_processing_time();
            let aligned_time = current_time - current_time.rem_euclid(self.interval_ms);
            let timestamp = window.max_timestamp().min(
                aligned_time
                    .checked_add(self.interval_ms)
                    .ok_or_else(|| "UC3 trigger timestamp exceeds i64".to_owned())?,
            );
            *context
                .state::<Option<i64>>("next-periodic-update")
                .map_err(|error| error.to_string())? = Some(timestamp);
            context.register_processing_time_timer(timestamp);
        }
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: flink_rs_streaming::TimeWindow,
        _context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        Ok(if timestamp == window.max_timestamp() {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<TriggerResult, String> {
        if timestamp == window.max_timestamp() {
            return Ok(TriggerResult::Fire);
        }

        let next_fire = *context
            .state::<Option<i64>>("next-periodic-update")
            .map_err(|error| error.to_string())?;
        if next_fire != Some(timestamp) {
            return Ok(TriggerResult::Continue);
        }

        // Skip missed ticks when execution falls behind instead of replaying
        // every interval and building an unbounded timer backlog.
        let next_timestamp = window.max_timestamp().min(
            context
                .current_processing_time()
                .checked_add(self.interval_ms)
                .ok_or_else(|| "UC3 trigger timestamp exceeds i64".to_owned())?,
        );
        *context
            .state::<Option<i64>>("next-periodic-update")
            .map_err(|error| error.to_string())? = Some(next_timestamp);
        context.register_processing_time_timer(next_timestamp);
        Ok(TriggerResult::Fire)
    }

    fn clear(
        &self,
        _window: flink_rs_streaming::TimeWindow,
        context: &mut TriggerContext<'_>,
    ) -> Result<(), String> {
        if let Some(Some(timestamp)) = context.remove_state::<Option<i64>>("next-periodic-update") {
            context.delete_processing_time_timer(timestamp);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        FormattedOutput, Measurement, OutputMetrics, TheodoliteConfig, TheodoliteRunError,
        TheodoliteWorkload, bucket_upper_bound, build_workload, latency_bucket, run_theodolite,
    };

    #[test]
    fn parses_each_workload_name() {
        assert_eq!(
            TheodoliteWorkload::parse("1").unwrap(),
            TheodoliteWorkload::Uc1
        );
        assert_eq!(
            TheodoliteWorkload::parse("uc2").unwrap(),
            TheodoliteWorkload::Uc2
        );
        assert_eq!(
            TheodoliteWorkload::parse("UC3").unwrap(),
            TheodoliteWorkload::Uc3
        );
        assert_eq!(
            TheodoliteWorkload::parse("4").unwrap(),
            TheodoliteWorkload::Uc4
        );
        assert!(TheodoliteWorkload::parse("uc5").is_err());
    }

    #[test]
    fn validates_source_rate_and_sensor_count() {
        let config = TheodoliteConfig {
            load_target_hz: 0,
            ..TheodoliteConfig::default()
        };
        assert!(matches!(
            config.validate(),
            Err(TheodoliteRunError::InvalidConfig(_))
        ));

        let config = TheodoliteConfig {
            sensor_count: 0,
            ..TheodoliteConfig::default()
        };
        assert!(matches!(
            config.validate(),
            Err(TheodoliteRunError::InvalidConfig(_))
        ));
    }

    #[test]
    fn validates_windows_only_for_windowed_workloads() {
        let config = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc1,
            window_size_ms: 0,
            ..TheodoliteConfig::default()
        };
        assert!(config.validate().is_ok());

        let config = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc2,
            window_size_ms: 0,
            ..config
        };
        assert!(matches!(
            config.validate(),
            Err(TheodoliteRunError::InvalidConfig(_))
        ));
    }

    #[test]
    fn validates_uc3_timezone_and_advance_bounds() {
        let mut config = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc3,
            utc_offset_minutes: 841,
            ..TheodoliteConfig::default()
        };
        assert!(config.validate().is_err());
        config.utc_offset_minutes = -840;
        assert!(config.validate().is_ok());
        config.window_advance_ms = 0;
        assert!(config.validate().is_err());
        config.window_advance_ms = 1;
        config.trigger_interval_ms = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn validates_uc4_hierarchy_limits() {
        let mut config = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc4,
            hierarchy_levels: 0,
            ..TheodoliteConfig::default()
        };
        assert!(config.validate().is_err());
        config.hierarchy_levels = 33;
        assert!(config.validate().is_err());
        config.hierarchy_levels = 1;
        config.branching_factor = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn validates_timestamp_and_pacing_duration_overflow() {
        let config = TheodoliteConfig {
            event_count: usize::MAX,
            load_target_hz: 1,
            paced: true,
            ..TheodoliteConfig::default()
        };
        assert!(matches!(
            config.validate(),
            Err(TheodoliteRunError::InvalidConfig(_))
        ));
    }

    #[test]
    fn latency_buckets_return_upper_bounds_at_power_edges() {
        assert_eq!(latency_bucket(0), 0);
        assert_eq!(latency_bucket(1), 1);
        assert_eq!(latency_bucket(2), 2);
        assert_eq!(latency_bucket(3), 2);
        assert_eq!(bucket_upper_bound(0), 0);
        assert_eq!(bucket_upper_bound(1), 1);
        assert_eq!(bucket_upper_bound(2), 3);
        assert_eq!(bucket_upper_bound(64), u64::MAX);
    }

    #[test]
    fn maximum_latency_fits_the_last_histogram_bucket() {
        let mut metrics = OutputMetrics::default();
        metrics.record(&FormattedOutput {
            json: "max-latency".to_owned(),
            latency_ms: u64::MAX,
        });

        assert_eq!(metrics.max_latency_ms, u64::MAX);
        assert_eq!(metrics.percentile_upper_bound(95), u64::MAX);
    }

    #[test]
    fn histogram_reports_percentiles_as_upper_bounds() {
        let mut latency_buckets = [0; 65];
        latency_buckets[1] = 1;
        latency_buckets[2] = 2;
        latency_buckets[4] = 1;
        let metrics = OutputMetrics {
            latency_count: 4,
            latency_buckets,
            ..OutputMetrics::default()
        };
        assert_eq!(metrics.percentile_upper_bound(50), 3);
        assert_eq!(metrics.percentile_upper_bound(95), 15);
    }

    #[test]
    fn uc1_runs_one_output_per_input_and_checksums_results() {
        let config = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc1,
            event_count: 8,
            sensor_count: 2,
            load_target_hz: 1_000_000,
            paced: false,
            ..TheodoliteConfig::default()
        };
        let report = run_theodolite(&config).unwrap();
        assert_eq!(report.input_events, 8);
        assert_eq!(report.output_records, 8);
        assert_ne!(report.checksum, 0);
    }

    #[test]
    fn uc2_emits_one_window_statistic_per_sensor() {
        let config = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc2,
            event_count: 10,
            sensor_count: 2,
            load_target_hz: 1_000_000,
            paced: false,
            window_size_ms: 1_000,
            ..TheodoliteConfig::default()
        };
        let report = run_theodolite(&config).unwrap();
        assert_eq!(report.input_events, 10);
        assert_eq!(report.output_records, 2);
        assert_ne!(report.checksum, 0);
    }

    #[test]
    fn uc3_sliding_windows_share_one_sensor_hour_key() {
        let config = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc3,
            event_count: 3,
            sensor_count: 1,
            load_target_hz: 1,
            paced: false,
            window_size_ms: 2 * 60 * 60 * 1_000,
            window_advance_ms: 60 * 60 * 1_000,
            ..TheodoliteConfig::default()
        };
        let report = run_theodolite(&config).unwrap();
        assert_eq!(report.output_records, 2);
    }

    #[test]
    fn uc3_applies_timezone_offset_before_extracting_hour() {
        let base = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc3,
            event_count: 1,
            sensor_count: 1,
            load_target_hz: 1_000_000,
            paced: false,
            window_size_ms: 60_000,
            window_advance_ms: 60_000,
            ..TheodoliteConfig::default()
        };
        let utc = run_theodolite(&base).unwrap();
        let local = run_theodolite(&TheodoliteConfig {
            utc_offset_minutes: 60,
            ..base
        })
        .unwrap();
        assert_eq!(utc.output_records, 1);
        assert_eq!(local.output_records, 1);
        assert_ne!(utc.checksum, local.checksum);
    }

    #[test]
    fn uc3_processing_time_trigger_emits_before_event_time_window_close() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
        use std::time::Instant;

        use flink_rs_streaming::{ExecutionEnvironment, StreamElement, StreamRecord};

        let current_time = Arc::new(AtomicI64::new(0));
        let clock = Arc::clone(&current_time);
        let environment = ExecutionEnvironment::with_processing_time_provider(move || {
            clock.fetch_add(1_000, Ordering::SeqCst)
        });
        let input = environment.from_elements((0..8).map(|timestamp_ms| {
            StreamElement::Record(StreamRecord::with_timestamp(
                Measurement {
                    sensor_id: 1,
                    timestamp_ms,
                    value_w: timestamp_ms as f64,
                    created_at: Instant::now(),
                },
                timestamp_ms,
            ))
        }));
        let output = build_workload(
            input,
            &TheodoliteConfig {
                workload: TheodoliteWorkload::Uc3,
                event_count: 8,
                sensor_count: 1,
                paced: false,
                window_size_ms: 10_000,
                window_advance_ms: 10_000,
                trigger_interval_ms: 2,
                ..TheodoliteConfig::default()
            },
        )
        .unwrap();
        let updates = Arc::new(AtomicUsize::new(0));
        let updates_sink = Arc::clone(&updates);
        output.sink(move |_| {
            updates_sink.fetch_add(1, Ordering::SeqCst);
            Ok::<(), String>(())
        });

        environment.execute().unwrap();

        let update_count = updates.load(Ordering::SeqCst);
        assert!(update_count > 1);
        assert!(
            update_count < 16,
            "missed ticks were replayed: {update_count}"
        );
    }

    #[test]
    fn uc3_processing_trigger_stops_rescheduling_at_window_end() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
        use std::time::Instant;

        use flink_rs_streaming::{ExecutionEnvironment, StreamElement, StreamRecord};

        let current_time = Arc::new(AtomicI64::new(0));
        let clock = Arc::clone(&current_time);
        let environment = ExecutionEnvironment::with_processing_time_provider(move || {
            clock.fetch_add(1, Ordering::SeqCst)
        });
        let input = environment.from_elements((0..100).map(|_| {
            StreamElement::Record(StreamRecord::with_timestamp(
                Measurement {
                    sensor_id: 1,
                    timestamp_ms: 0,
                    value_w: 1.0,
                    created_at: Instant::now(),
                },
                0,
            ))
        }));
        let output = build_workload(
            input,
            &TheodoliteConfig {
                workload: TheodoliteWorkload::Uc3,
                event_count: 100,
                sensor_count: 1,
                paced: false,
                window_size_ms: 1,
                window_advance_ms: 1,
                trigger_interval_ms: 2,
                ..TheodoliteConfig::default()
            },
        )
        .unwrap();
        let updates = Arc::new(AtomicUsize::new(0));
        let updates_sink = Arc::clone(&updates);
        output.sink(move |_| {
            updates_sink.fetch_add(1, Ordering::SeqCst);
            Ok::<(), String>(())
        });

        environment.execute().unwrap();

        assert_eq!(updates.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn uc4_fanout_emits_one_aggregate_for_each_nonempty_ancestor_group() {
        let config = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc4,
            event_count: 16,
            sensor_count: 16,
            load_target_hz: 1_000_000,
            paced: false,
            hierarchy_levels: 2,
            branching_factor: 4,
            window_size_ms: 1_000,
            ..TheodoliteConfig::default()
        };
        let report = run_theodolite(&config).unwrap();
        assert_eq!(report.output_records, 5);
    }

    #[test]
    fn uc4_supports_one_level_and_single_sensor() {
        let config = TheodoliteConfig {
            workload: TheodoliteWorkload::Uc4,
            event_count: 1,
            sensor_count: 1,
            load_target_hz: 1_000_000,
            paced: false,
            hierarchy_levels: 1,
            branching_factor: 1,
            ..TheodoliteConfig::default()
        };
        assert_eq!(run_theodolite(&config).unwrap().output_records, 1);
    }

    #[test]
    fn empty_runs_produce_no_sink_records_for_every_workload() {
        for workload in [
            TheodoliteWorkload::Uc1,
            TheodoliteWorkload::Uc2,
            TheodoliteWorkload::Uc3,
            TheodoliteWorkload::Uc4,
        ] {
            let config = TheodoliteConfig {
                workload,
                event_count: 0,
                paced: false,
                ..TheodoliteConfig::default()
            };
            let report = run_theodolite(&config).unwrap();
            assert_eq!(report.input_events, 0);
            assert_eq!(report.output_records, 0);
        }
    }
}

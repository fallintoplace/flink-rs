// SPDX-License-Identifier: MIT OR Apache-2.0
//! Run the Yahoo advertising workload with the local stream executor.

use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flink_rs_streaming::{ExecutionEnvironment, ExecutionError, SinkFunction};

use crate::generator::YsbEventSource;
use crate::model::CampaignWindowCount;
use crate::pipeline::{PipelineCounters, build_query};

const REDIS_KEY_TTL_SECONDS: u64 = 86_400;
static NEXT_RUN_ID: AtomicU64 = AtomicU64::new(0);

/// Configuration for the local Yahoo Streaming Benchmark workload.
#[derive(Clone, Debug)]
pub struct YsbConfig {
    /// Number of generated ad events.
    pub event_count: usize,
    /// Requested generator rate in events per second.
    pub load_target_hz: u64,
    /// Event-time tumbling window size in milliseconds.
    pub window_size_ms: i64,
    /// Interval between early window updates in milliseconds.
    pub early_update_interval_ms: i64,
    /// Time to retain a closed window for late event updates, in milliseconds.
    pub allowed_lateness_ms: i64,
    /// Number of campaigns in the generated campaign table.
    pub campaign_count: u64,
    /// Number of ads assigned to each campaign.
    pub ads_per_campaign: u64,
    /// Optional Redis URL. If set, campaign lookups and window updates use Redis.
    pub redis_url: Option<String>,
}

impl Default for YsbConfig {
    fn default() -> Self {
        Self {
            event_count: 240_000,
            load_target_hz: 1_000,
            window_size_ms: 10_000,
            early_update_interval_ms: 1_000,
            allowed_lateness_ms: 0,
            campaign_count: 100,
            ads_per_campaign: 10,
            redis_url: None,
        }
    }
}

impl YsbConfig {
    /// Checks rate, window, lateness, and campaign table settings.
    pub fn validate(&self) -> Result<(), YsbRunError> {
        if self.load_target_hz == 0 {
            return Err(YsbRunError::InvalidConfig(
                "load target must be positive".to_owned(),
            ));
        }
        if self.window_size_ms <= 0 {
            return Err(YsbRunError::InvalidConfig(
                "window size must be positive".to_owned(),
            ));
        }
        if self.early_update_interval_ms <= 0 {
            return Err(YsbRunError::InvalidConfig(
                "early update interval must be positive".to_owned(),
            ));
        }
        if self.allowed_lateness_ms < 0 {
            return Err(YsbRunError::InvalidConfig(
                "allowed lateness cannot be negative".to_owned(),
            ));
        }
        if self.campaign_count == 0 || self.ads_per_campaign == 0 {
            return Err(YsbRunError::InvalidConfig(
                "campaign and ad counts must be positive".to_owned(),
            ));
        }
        self.campaign_count
            .checked_mul(self.ads_per_campaign)
            .ok_or_else(|| {
                YsbRunError::InvalidConfig("campaign table size exceeds u64".to_owned())
            })?;
        let last_index = self.event_count.saturating_sub(1) as u128;
        let last_offset_ns = last_index.checked_mul(1_000_000_000).ok_or_else(|| {
            YsbRunError::InvalidConfig("event schedule exceeds duration range".to_owned())
        })? / u128::from(self.load_target_hz);
        u64::try_from(last_offset_ns).map_err(|_| {
            YsbRunError::InvalidConfig("event schedule exceeds duration range".to_owned())
        })?;
        let last_offset_ms = last_index
            .checked_mul(1_000)
            .ok_or_else(|| YsbRunError::InvalidConfig("event schedule exceeds i64".to_owned()))?
            / u128::from(self.load_target_hz);
        i64::try_from(last_offset_ms)
            .map_err(|_| YsbRunError::InvalidConfig("event schedule exceeds i64".to_owned()))?;
        Ok(())
    }
}

/// Measurements from one YSB execution.
#[derive(Clone, Debug)]
pub struct YsbRunReport {
    /// Number of generated input events.
    pub input_events: usize,
    /// Number of parsed events whose type is `view`.
    pub view_events: u64,
    /// View events with a campaign lookup match.
    pub matched_views: u64,
    /// View events with no campaign lookup match.
    pub unmatched_views: u64,
    /// Number of campaign/window keys with final counts.
    pub output_windows: usize,
    /// Number of window update records sent to the result sink.
    pub sink_updates: u64,
    /// Sum of the latest count for each campaign/window key.
    pub counted_views: u64,
    /// Wall-clock time spent executing the graph.
    pub elapsed: Duration,
    /// Generated input events per wall-clock second.
    pub input_events_per_second: f64,
    /// Average event-to-sink latency across all sink updates.
    pub average_latency_ms: f64,
    /// Median event-to-sink latency using the nearest-rank method.
    pub p50_latency_ms: u64,
    /// 95th percentile event-to-sink latency using the nearest-rank method.
    pub p95_latency_ms: u64,
    /// Maximum event-to-sink latency across all sink updates.
    pub max_latency_ms: u64,
    /// Checksum over the latest campaign/window counts for this run.
    pub checksum: u64,
    /// Namespace used for Redis keys when Redis output is enabled.
    pub redis_namespace: Option<String>,
}

/// An error from YSB configuration or execution.
#[derive(Debug)]
pub enum YsbRunError {
    /// A benchmark option is invalid.
    InvalidConfig(String),
    /// The local stream executor failed the graph.
    Execution(ExecutionError),
    /// Redis setup, lookup, or sink I/O failed.
    Redis(String),
    /// The system clock could not provide a Unix timestamp.
    Clock(String),
    /// A shared result or counter lock was poisoned.
    MetricsPoisoned,
}

impl fmt::Display for YsbRunError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => write!(formatter, "invalid YSB config: {message}"),
            Self::Execution(error) => write!(formatter, "YSB workload failed: {error}"),
            Self::Redis(message) => write!(formatter, "YSB Redis operation failed: {message}"),
            Self::Clock(message) => write!(formatter, "YSB clock failed: {message}"),
            Self::MetricsPoisoned => write!(formatter, "YSB metrics lock was poisoned"),
        }
    }
}

impl Error for YsbRunError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Execution(error) => Some(error),
            Self::InvalidConfig(_) | Self::Redis(_) | Self::Clock(_) | Self::MetricsPoisoned => {
                None
            }
        }
    }
}

impl From<ExecutionError> for YsbRunError {
    fn from(error: ExecutionError) -> Self {
        Self::Execution(error)
    }
}

/// Runs JSON generation, view filtering, campaign enrichment, event-time
/// aggregation, periodic updates, and a local or Redis-backed result sink.
pub fn run_ysb(config: &YsbConfig) -> Result<YsbRunReport, YsbRunError> {
    config.validate()?;

    let campaigns = Arc::new(campaign_table(
        config.campaign_count,
        config.ads_per_campaign,
    )?);
    let redis_client = config
        .redis_url
        .as_deref()
        .map(redis::Client::open)
        .transpose()
        .map_err(|error| YsbRunError::Redis(error.to_string()))?;
    let redis_namespace = redis_client
        .as_ref()
        .map(|_| create_redis_namespace())
        .transpose()?;
    if let (Some(client), Some(namespace)) = (redis_client.as_ref(), redis_namespace.as_deref()) {
        prepare_redis_campaign_table(client, namespace, &campaigns)?;
    }

    let environment = ExecutionEnvironment::new();
    let base_event_time_ms = Arc::new(AtomicI64::new(i64::MIN));
    let source_config = config.clone();
    let source_clock = Arc::clone(&base_event_time_ms);
    let input = environment.from_polling_source(move || {
        YsbEventSource::new(&source_config, Arc::clone(&source_clock))
    });
    let counters = PipelineCounters::new();
    let output = build_query(
        input,
        config,
        campaigns,
        redis_client.clone(),
        redis_namespace.clone(),
        &counters,
    )?;

    let sink_metrics = Arc::new(Mutex::new(SinkMetrics::default()));
    output.sink_function(YsbResultSink {
        window_size_ms: config.window_size_ms,
        redis_client,
        redis_namespace: redis_namespace.clone(),
        connection: Mutex::new(None),
        metrics: Arc::clone(&sink_metrics),
    });

    let started = Instant::now();
    environment.execute()?;
    let elapsed = started.elapsed();

    let input_events_per_second = if elapsed.is_zero() {
        0.0
    } else {
        config.event_count as f64 / elapsed.as_secs_f64()
    };
    let view_events = counters.view_events.load(Ordering::Relaxed);
    let matched_views = counters.campaign_hits.load(Ordering::Relaxed);
    let unmatched_views = counters.campaign_misses.load(Ordering::Relaxed);
    let metrics = sink_metrics
        .lock()
        .map_err(|_| YsbRunError::MetricsPoisoned)?;
    let (output_windows, counted_views, checksum) = metrics.final_counts();
    let (average_latency_ms, p50_latency_ms, p95_latency_ms, max_latency_ms) =
        metrics.latency_summary();

    Ok(YsbRunReport {
        input_events: config.event_count,
        view_events,
        matched_views,
        unmatched_views,
        output_windows,
        sink_updates: metrics.sink_updates,
        counted_views,
        elapsed,
        input_events_per_second,
        average_latency_ms,
        p50_latency_ms,
        p95_latency_ms,
        max_latency_ms,
        checksum,
        redis_namespace,
    })
}

pub(crate) fn campaign_table(
    campaign_count: u64,
    ads_per_campaign: u64,
) -> Result<HashMap<String, String>, YsbRunError> {
    let table_size = campaign_count
        .checked_mul(ads_per_campaign)
        .ok_or_else(|| YsbRunError::InvalidConfig("campaign table size exceeds u64".to_owned()))?;
    let capacity = usize::try_from(table_size)
        .map_err(|_| YsbRunError::InvalidConfig("campaign table size exceeds usize".to_owned()))?;
    let mut campaigns = HashMap::new();
    campaigns.try_reserve(capacity).map_err(|error| {
        YsbRunError::InvalidConfig(format!("campaign table cannot be allocated: {error}"))
    })?;
    for campaign_index in 0..campaign_count {
        for ad_index in 0..ads_per_campaign {
            let ad_id = campaign_index * ads_per_campaign + ad_index;
            campaigns.insert(format!("ad-{ad_id}"), format!("campaign-{campaign_index}"));
        }
    }
    Ok(campaigns)
}

fn create_redis_namespace() -> Result<String, YsbRunError> {
    let timestamp = unix_time_ms()?;
    let sequence = NEXT_RUN_ID.fetch_add(1, Ordering::Relaxed);
    Ok(format!(
        "ysb:run:{timestamp}:{}:{sequence}",
        std::process::id()
    ))
}

fn prepare_redis_campaign_table(
    client: &redis::Client,
    namespace: &str,
    campaigns: &HashMap<String, String>,
) -> Result<(), YsbRunError> {
    let mut connection = client
        .get_connection()
        .map_err(|error| YsbRunError::Redis(error.to_string()))?;
    let mut pipeline = redis::pipe();
    for (ad_id, campaign_id) in campaigns {
        pipeline
            .cmd("SET")
            .arg(format!("{namespace}:campaign:{ad_id}"))
            .arg(campaign_id)
            .arg("EX")
            .arg(REDIS_KEY_TTL_SECONDS)
            .ignore();
    }
    pipeline
        .query::<()>(&mut connection)
        .map_err(|error| YsbRunError::Redis(error.to_string()))
}

fn unix_time_ms() -> Result<i64, YsbRunError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| YsbRunError::Clock(error.to_string()))?;
    i64::try_from(duration.as_millis())
        .map_err(|_| YsbRunError::Clock("timestamp exceeds i64".to_owned()))
}

#[derive(Default)]
struct SinkMetrics {
    sink_updates: u64,
    windows: HashMap<(String, i64), StoredWindow>,
    latencies_ms: Vec<u64>,
}

struct StoredWindow {
    count: u64,
}

impl SinkMetrics {
    fn record(&mut self, result: &CampaignWindowCount, window_start_ms: i64, latency_ms: u64) {
        self.sink_updates += 1;
        self.windows.insert(
            (result.campaign_id.clone(), window_start_ms),
            StoredWindow {
                count: result.count,
            },
        );
        self.latencies_ms.push(latency_ms);
    }

    fn final_counts(&self) -> (usize, u64, u64) {
        let mut windows = self.windows.iter().collect::<Vec<_>>();
        windows.sort_by(|left, right| left.0.cmp(right.0));
        let mut checksum = 0xcbf29ce484222325_u64;
        let mut total_count = 0_u64;
        for ((campaign_id, window_start_ms), result) in windows.iter() {
            total_count += result.count;
            for byte in campaign_id.bytes().chain(window_start_ms.to_le_bytes()) {
                checksum ^= u64::from(byte);
                checksum = checksum.wrapping_mul(0x100000001b3);
            }
            for byte in result.count.to_le_bytes() {
                checksum ^= u64::from(byte);
                checksum = checksum.wrapping_mul(0x100000001b3);
            }
        }
        (self.windows.len(), total_count, checksum)
    }

    fn latency_summary(&self) -> (f64, u64, u64, u64) {
        if self.latencies_ms.is_empty() {
            return (0.0, 0, 0, 0);
        }
        let mut sorted = self.latencies_ms.clone();
        sorted.sort_unstable();
        let total = sorted
            .iter()
            .map(|latency| u128::from(*latency))
            .sum::<u128>();
        let average = total as f64 / sorted.len() as f64;
        let p50 = nearest_rank_percentile(&sorted, 50);
        let p95 = nearest_rank_percentile(&sorted, 95);
        let maximum = *sorted.last().expect("latency list is not empty");
        (average, p50, p95, maximum)
    }
}

fn nearest_rank_percentile(sorted: &[u64], percentile: usize) -> u64 {
    debug_assert!(!sorted.is_empty());
    debug_assert!((1..=100).contains(&percentile));
    let rank = sorted.len() / 100 * percentile + (sorted.len() % 100 * percentile).div_ceil(100);
    sorted[rank.saturating_sub(1)]
}

struct YsbResultSink {
    window_size_ms: i64,
    redis_client: Option<redis::Client>,
    redis_namespace: Option<String>,
    connection: Mutex<Option<redis::Connection>>,
    metrics: Arc<Mutex<SinkMetrics>>,
}

impl SinkFunction<CampaignWindowCount> for YsbResultSink {
    fn open(&self) -> Result<(), String> {
        if let Some(client) = self.redis_client.as_ref() {
            let connection = client.get_connection().map_err(|error| error.to_string())?;
            *self
                .connection
                .lock()
                .map_err(|_| "YSB Redis connection lock was poisoned".to_owned())? =
                Some(connection);
        }
        Ok(())
    }

    fn invoke(&self, result: &CampaignWindowCount, timestamp: Option<i64>) -> Result<(), String> {
        let updated_at_ms = unix_time_ms().map_err(|error| error.to_string())?;
        let latency_ms = updated_at_ms
            .saturating_sub(result.latest_event_time_ms)
            .max(0) as u64;
        let window_end_ms = timestamp
            .and_then(|timestamp| timestamp.checked_add(1))
            .unwrap_or(result.latest_event_time_ms);
        let window_start_ms = window_end_ms.saturating_sub(self.window_size_ms);

        if let Some(namespace) = self.redis_namespace.as_deref() {
            let mut connection = self
                .connection
                .lock()
                .map_err(|_| "YSB Redis connection lock was poisoned".to_owned())?;
            let connection = connection
                .as_mut()
                .ok_or_else(|| "YSB Redis sink was not opened".to_owned())?;
            let key = format!("{namespace}:results:{}", result.campaign_id);
            let window_field = window_start_ms.to_string();
            let updated_field = format!("updated:{window_field}");
            redis::pipe()
                .cmd("HSET")
                .arg(&key)
                .arg(&window_field)
                .arg(result.count)
                .ignore()
                .cmd("HSET")
                .arg(&key)
                .arg(&updated_field)
                .arg(updated_at_ms)
                .ignore()
                .cmd("EXPIRE")
                .arg(&key)
                .arg(REDIS_KEY_TTL_SECONDS)
                .ignore()
                .query::<()>(connection)
                .map_err(|error| error.to_string())?;
        }

        self.metrics
            .lock()
            .map_err(|_| "YSB metrics lock was poisoned".to_owned())?
            .record(result, window_start_ms, latency_ms);
        Ok(())
    }

    fn close(&self) -> Result<(), String> {
        *self
            .connection
            .lock()
            .map_err(|_| "YSB Redis connection lock was poisoned".to_owned())? = None;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{YsbConfig, YsbRunError, run_ysb};

    fn has_invalid_config(config: &YsbConfig) -> bool {
        matches!(config.validate(), Err(YsbRunError::InvalidConfig(_)))
    }

    #[test]
    fn defaults_and_empty_input_are_valid() {
        assert!(YsbConfig::default().validate().is_ok());
        assert!(
            YsbConfig {
                event_count: 0,
                ..YsbConfig::default()
            }
            .validate()
            .is_ok()
        );
    }

    #[test]
    fn rejects_nonpositive_rates_windows_and_early_updates() {
        assert!(has_invalid_config(&YsbConfig {
            load_target_hz: 0,
            ..YsbConfig::default()
        }));
        for window_size_ms in [0, -1] {
            assert!(has_invalid_config(&YsbConfig {
                window_size_ms,
                ..YsbConfig::default()
            }));
        }
        for early_update_interval_ms in [0, -1] {
            assert!(has_invalid_config(&YsbConfig {
                early_update_interval_ms,
                ..YsbConfig::default()
            }));
        }
    }

    #[test]
    fn rejects_negative_lateness_and_empty_campaign_tables() {
        assert!(has_invalid_config(&YsbConfig {
            allowed_lateness_ms: -1,
            ..YsbConfig::default()
        }));
        assert!(has_invalid_config(&YsbConfig {
            campaign_count: 0,
            ..YsbConfig::default()
        }));
        assert!(has_invalid_config(&YsbConfig {
            ads_per_campaign: 0,
            ..YsbConfig::default()
        }));
    }

    #[test]
    fn rejects_campaign_table_and_event_schedule_overflow() {
        assert!(has_invalid_config(&YsbConfig {
            campaign_count: u64::MAX,
            ads_per_campaign: 2,
            ..YsbConfig::default()
        }));
        if usize::BITS >= 64 {
            assert!(has_invalid_config(&YsbConfig {
                event_count: usize::MAX,
                load_target_hz: 1,
                ..YsbConfig::default()
            }));
            assert!(has_invalid_config(&YsbConfig {
                event_count: usize::try_from(20_000_000_000_u64).unwrap(),
                load_target_hz: 1,
                ..YsbConfig::default()
            }));
        }
    }

    #[test]
    fn end_to_end_report_counts_only_generated_views() {
        let config = YsbConfig {
            event_count: 30,
            load_target_hz: 1_000_000,
            ..YsbConfig::default()
        };

        let report = run_ysb(&config).unwrap();

        assert_eq!(report.input_events, 30);
        assert_eq!(report.view_events, 10);
        assert_eq!(report.matched_views, 10);
        assert_eq!(report.unmatched_views, 0);
        assert_eq!(report.counted_views, 10);
        assert!(report.output_windows > 0);
        assert!(report.sink_updates >= report.output_windows as u64);
    }

    #[test]
    fn campaign_table_rejects_unallocatable_capacity() {
        assert!(super::campaign_table(u64::MAX, 1).is_err());
    }

    #[test]
    fn latency_percentiles_use_nearest_rank_for_small_samples() {
        let metrics = super::SinkMetrics {
            latencies_ms: (1..=19).collect(),
            ..super::SinkMetrics::default()
        };

        let (_, p50, p95, maximum) = metrics.latency_summary();

        assert_eq!(p50, 10);
        assert_eq!(p95, 19);
        assert_eq!(maximum, 19);
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Execute the local DEBS 2022 event-time market-data pipeline.

use std::error::Error;
use std::fmt;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use flink_rs_streaming::{
    DataStream, ExecutionEnvironment, ExecutionError, TumblingEventTimeWindows,
};

use crate::model::{AdviceKind, DebsOutput, EmaProcessor, MarketEvent, WindowPriceFunction};
use crate::source::{DebsCsvSource, SourceCounters};

const WINDOW_SIZE_MS: i64 = 5 * 60 * 1_000;

/// Input files and optional row limit for one offline DEBS 2022 replay.
#[derive(Clone, Debug, Default)]
pub struct DebsConfig {
    /// Official CSV files to read, in event-time order.
    pub input_files: Vec<PathBuf>,
    /// Optional maximum number of CSV data rows to read across all files.
    pub max_input_rows: Option<u64>,
}

impl DebsConfig {
    /// Checks that at least one official CSV file was supplied.
    pub fn validate(&self) -> Result<(), DebsRunError> {
        if self.input_files.is_empty() {
            return Err(DebsRunError::InvalidConfig(
                "provide at least one DEBS CSV file with --input".to_owned(),
            ));
        }
        Ok(())
    }
}

/// Measurements from one local DEBS 2022 replay.
#[derive(Clone, Debug)]
pub struct DebsRunReport {
    /// Number of CSV data rows read, including rows without a trade price.
    pub input_rows: u64,
    /// Number of rows with a trade price sent into the stream graph.
    pub priced_events: u64,
    /// Number of symbol/window EMA outputs.
    pub output_windows: u64,
    /// Number of buy or sell crossovers detected.
    pub crossover_events: u64,
    /// Wall-clock time spent reading, processing, and consuming the replay.
    pub elapsed: Duration,
    /// CSV rows processed per wall-clock second.
    pub input_rows_per_second: f64,
    /// FNV-1a checksum over the ordered query outputs.
    pub checksum: u64,
}

/// An error from DEBS configuration, stream execution, or output metrics.
#[derive(Debug)]
pub enum DebsRunError {
    /// A benchmark option is invalid.
    InvalidConfig(String),
    /// The local stream executor failed the graph.
    Execution(ExecutionError),
    /// The output metrics lock was poisoned.
    MetricsPoisoned,
}

impl fmt::Display for DebsRunError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig(message) => write!(formatter, "invalid DEBS config: {message}"),
            Self::Execution(error) => write!(formatter, "DEBS workload failed: {error}"),
            Self::MetricsPoisoned => write!(formatter, "DEBS output metrics lock was poisoned"),
        }
    }
}

impl Error for DebsRunError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Execution(error) => Some(error),
            Self::InvalidConfig(_) | Self::MetricsPoisoned => None,
        }
    }
}

impl From<ExecutionError> for DebsRunError {
    fn from(error: ExecutionError) -> Self {
        Self::Execution(error)
    }
}

/// Runs the two DEBS 2022 query shapes over one or more official CSV exports.
pub fn run_debs2022(config: &DebsConfig) -> Result<DebsRunReport, DebsRunError> {
    config.validate()?;

    let counters = Arc::new(SourceCounters::default());
    let environment = ExecutionEnvironment::new();
    let source_config = config.clone();
    let source_counters = Arc::clone(&counters);
    let input = environment.from_polling_source(move || {
        DebsCsvSource::new(&source_config, Arc::clone(&source_counters))
    });
    let output = build_query(input)?;

    let metrics = Arc::new(Mutex::new(OutputMetrics::default()));
    output.sink({
        let metrics = Arc::clone(&metrics);
        move |record| {
            metrics
                .lock()
                .map_err(|_| "DEBS output metrics lock was poisoned".to_owned())?
                .record(record);
            Ok::<(), String>(())
        }
    });

    let started = Instant::now();
    environment.execute()?;
    let elapsed = started.elapsed();
    let input_rows = counters.input_rows.load(Ordering::Relaxed);
    let priced_events = counters.priced_events.load(Ordering::Relaxed);
    let metrics = metrics.lock().map_err(|_| DebsRunError::MetricsPoisoned)?;
    Ok(DebsRunReport {
        input_rows,
        priced_events,
        output_windows: metrics.output_windows,
        crossover_events: metrics.crossover_events,
        elapsed,
        input_rows_per_second: if elapsed.is_zero() {
            0.0
        } else {
            input_rows as f64 / elapsed.as_secs_f64()
        },
        checksum: metrics.checksum,
    })
}

fn build_query(input: DataStream<MarketEvent>) -> Result<DataStream<DebsOutput>, DebsRunError> {
    let window = TumblingEventTimeWindows::new(WINDOW_SIZE_MS, 0)
        .map_err(|error| DebsRunError::InvalidConfig(error.to_string()))?;
    Ok(input
        .key_by(|event| event.symbol.clone())
        .window(window)
        .aggregate(WindowPriceFunction)
        .flat_map_rich(EmaProcessor::default))
}

#[derive(Default)]
struct OutputMetrics {
    output_windows: u64,
    crossover_events: u64,
    checksum: u64,
}

impl OutputMetrics {
    fn record(&mut self, output: &DebsOutput) {
        self.output_windows = self.output_windows.saturating_add(1);
        self.crossover_events = self
            .crossover_events
            .saturating_add(u64::from(output.latest_advice.is_some()));
        update_checksum(&mut self.checksum, output);
    }
}

fn update_checksum(checksum: &mut u64, output: &DebsOutput) {
    if *checksum == 0 {
        *checksum = 0xcbf2_9ce4_8422_2325;
    }
    for byte in output
        .symbol
        .bytes()
        .chain(std::iter::once(0xff))
        .chain(output.window_start_ms.to_le_bytes())
        .chain(output.window_end_ms.to_le_bytes())
        .chain(output.closing_price.to_bits().to_le_bytes())
        .chain(output.ema_38.to_bits().to_le_bytes())
        .chain(output.ema_100.to_bits().to_le_bytes())
        .chain(advice_bytes(output.latest_advice.map(|advice| advice.kind)))
    {
        *checksum ^= u64::from(byte);
        *checksum = checksum.wrapping_mul(0x0000_0100_0000_01b3);
    }
    for advice in &output.recent_advices {
        for byte in advice_bytes(Some(advice.kind)).chain(advice.timestamp_ms.to_le_bytes()) {
            *checksum ^= u64::from(byte);
            *checksum = checksum.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

fn advice_bytes(kind: Option<AdviceKind>) -> impl Iterator<Item = u8> {
    let code: u8 = kind.map_or(0, |kind| match kind {
        AdviceKind::Buy => 1,
        AdviceKind::Sell => 2,
    });
    code.to_le_bytes().into_iter()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use flink_rs_streaming::{ExecutionEnvironment, StreamElement, StreamRecord, Watermark};

    use super::{DebsConfig, DebsRunError, OutputMetrics, build_query};
    use crate::model::MarketEvent;

    #[test]
    fn validates_that_at_least_one_input_file_is_provided() {
        assert!(matches!(
            DebsConfig::default().validate(),
            Err(DebsRunError::InvalidConfig(_))
        ));
    }

    #[test]
    fn query_aggregates_last_price_per_symbol_and_window_then_updates_emas() {
        let environment = ExecutionEnvironment::new();
        let input = environment.from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(
                MarketEvent {
                    symbol: "ABC.FR".to_owned(),
                    timestamp_ms: 1,
                    submillisecond_tick: 0,
                    price: 39.0,
                    sequence: 0,
                },
                1,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                MarketEvent {
                    symbol: "ABC.FR".to_owned(),
                    timestamp_ms: 2,
                    submillisecond_tick: 0,
                    price: 78.0,
                    sequence: 1,
                },
                2,
            )),
            StreamElement::Record(StreamRecord::with_timestamp(
                MarketEvent {
                    symbol: "ABC.FR".to_owned(),
                    timestamp_ms: 300_001,
                    submillisecond_tick: 0,
                    price: 0.0,
                    sequence: 2,
                },
                300_001,
            )),
            StreamElement::Watermark(Watermark::MAX),
        ]);
        let output = build_query(input).unwrap();
        let outputs = Arc::new(std::sync::Mutex::new(Vec::new()));
        let outputs_sink = Arc::clone(&outputs);
        output.sink(move |record| {
            outputs_sink.lock().unwrap().push((
                record.window_start_ms,
                record.closing_price,
                record.ema_38,
                record.ema_100,
                record.latest_advice.map(|advice| advice.kind),
            ));
            Ok::<(), String>(())
        });

        environment.execute().unwrap();

        let outputs = outputs.lock().unwrap();
        assert_eq!(outputs.len(), 2);
        assert_eq!(outputs[0].0, 0);
        assert_eq!(outputs[0].1, 78.0);
        assert!((outputs[0].2 - 4.0).abs() < f64::EPSILON);
        assert_eq!(outputs[0].4, Some(crate::model::AdviceKind::Buy));
        assert_eq!(outputs[1].0, 300_000);
        assert_eq!(outputs[1].1, 0.0);
        assert!(outputs[1].2 < outputs[0].2);
    }

    #[test]
    fn output_checksum_starts_from_the_fnv_offset_basis() {
        let mut metrics = OutputMetrics::default();
        assert_eq!(metrics.checksum, 0);
        let output = crate::model::EmaProcessor::default().process(&crate::model::WindowPrice {
            symbol: "ABC.FR".to_owned(),
            window_start_ms: 0,
            window_end_ms: 300_000,
            price: 39.0,
        });
        metrics.record(&output);
        assert_eq!(metrics.output_windows, 1);
        assert_eq!(metrics.crossover_events, 1);
        assert_ne!(metrics.checksum, 0);
    }
}

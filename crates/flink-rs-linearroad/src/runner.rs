// SPDX-License-Identifier: MIT OR Apache-2.0
//! Incremental file runner for the Linear Road workload.

use std::collections::{HashMap, VecDeque};
use std::error::Error;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use flink_rs_streaming::{
    ExecutionEnvironment, PollingSource, PollingSourcePoll, RichFlatMapFunction, StreamElement,
    StreamRecord,
};

use crate::processor::{LEGACY_VALIDATOR_STOP_DURATION, LegacyAccidentWindows};
use crate::{
    HistoryLoadError, InputReadError, InputReader, InputRecord, LinearRoadProcessor, OutputKind,
    OutputRecord, ProcessError, SegmentHistoryStore, TollHistoryStore,
};

/// Paths and limits for one local Linear Road input replay.
#[derive(Clone, Debug)]
pub struct LinearRoadRunConfig {
    /// Input path containing official 15-column records.
    pub input_path: PathBuf,
    /// Directory for the five validator-compatible output CSV files.
    pub output_dir: PathBuf,
    /// Optional `Day,Min,XWay,Dir,Seg,Lav,Cnt,Toll` history CSV.
    pub segment_history_path: Option<PathBuf>,
    /// Optional `VID,Day,XWay,Tolls` history CSV.
    pub toll_history_path: Option<PathBuf>,
    /// Zero-based day of week at simulation time zero (Sunday is 0).
    pub start_day_of_week: i64,
    /// How to interpret travel-time DOW/TOD values that fit both encodings.
    pub zero_based_travel_time: bool,
    /// Match the bundled 2004 validator's fixed 120-second accident lifetime.
    pub legacy_validator_compat: bool,
    /// Stop after this many input records, for a bounded smoke run.
    pub max_records: Option<u64>,
    /// Deliver input rows on their simulation timestamps.
    pub pace_input: bool,
    /// Run the file through the local DataStream executor (small inputs only).
    pub use_local_runtime: bool,
}

impl Default for LinearRoadRunConfig {
    fn default() -> Self {
        Self {
            input_path: PathBuf::new(),
            output_dir: PathBuf::from("target/linearroad"),
            segment_history_path: None,
            toll_history_path: None,
            start_day_of_week: 0,
            zero_based_travel_time: true,
            legacy_validator_compat: false,
            max_records: None,
            pace_input: false,
            use_local_runtime: false,
        }
    }
}

/// Counts and elapsed time from one input replay.
#[derive(Clone, Debug)]
pub struct LinearRoadRunReport {
    /// Number of input records consumed.
    pub input_records: u64,
    /// Number of type 0 toll alert rows written.
    pub toll_alerts: u64,
    /// Number of type 1 accident alert rows written.
    pub accident_alerts: u64,
    /// Number of type 2 account balance rows written.
    pub account_balances: u64,
    /// Number of type 3 daily expenditure rows written.
    pub daily_expenditures: u64,
    /// Number of type 4 travel-time estimate rows written.
    pub travel_time_estimates: u64,
    /// Wall-clock time for input, processing, and output.
    pub elapsed: Duration,
    /// Output directory containing the five CSV files.
    pub output_dir: PathBuf,
}

/// An error from history loading, parsing, processing, or writing results.
#[derive(Debug)]
pub enum LinearRoadRunError {
    /// A history CSV could not be read or validated.
    History(HistoryLoadError),
    /// An input CSV row could not be read or parsed.
    Input(String),
    /// An input or output file operation failed.
    Io(io::Error),
    /// The processor rejected a record or configuration value.
    Processing(ProcessError),
    /// The local DataStream executor failed the job.
    Runtime(flink_rs_streaming::ExecutionError),
}

impl fmt::Display for LinearRoadRunError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::History(error) => write!(formatter, "Linear Road history failed: {error}"),
            Self::Input(error) => write!(formatter, "Linear Road input failed: {error}"),
            Self::Io(error) => write!(formatter, "Linear Road file operation failed: {error}"),
            Self::Processing(error) => write!(formatter, "Linear Road processing failed: {error}"),
            Self::Runtime(error) => write!(formatter, "Linear Road local runtime failed: {error}"),
        }
    }
}

impl Error for LinearRoadRunError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::History(error) => Some(error),
            Self::Io(error) => Some(error),
            Self::Processing(error) => Some(error),
            Self::Runtime(error) => Some(error),
            Self::Input(_) => None,
        }
    }
}

impl From<HistoryLoadError> for LinearRoadRunError {
    fn from(error: HistoryLoadError) -> Self {
        Self::History(error)
    }
}

impl From<io::Error> for LinearRoadRunError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

impl From<ProcessError> for LinearRoadRunError {
    fn from(error: ProcessError) -> Self {
        Self::Processing(error)
    }
}

/// Replays one official input file and writes validator-compatible CSV rows.
pub fn run_file(config: &LinearRoadRunConfig) -> Result<LinearRoadRunReport, LinearRoadRunError> {
    if config.use_local_runtime {
        return run_file_through_local_runtime(config);
    }
    let input = File::open(&config.input_path)?;
    if config.legacy_validator_compat {
        let run_started = Instant::now();
        let windows = load_legacy_accident_windows(
            BufReader::new(File::open(&config.input_path)?),
            config.max_records,
        )?;
        let mut report = run_reader_with_windows(BufReader::new(input), config, windows)?;
        report.elapsed = run_started.elapsed();
        Ok(report)
    } else {
        run_reader(BufReader::new(input), config)
    }
}

/// Runs one input file through flink-rs's local DataStream executor.
///
/// The local executor processes polling-source events incrementally. With
/// `pace_input`, the file source waits until each record's simulation time.
pub fn run_file_through_local_runtime(
    config: &LinearRoadRunConfig,
) -> Result<LinearRoadRunReport, LinearRoadRunError> {
    let job_started = Instant::now();
    let legacy_accident_windows = if config.legacy_validator_compat {
        load_legacy_accident_windows(
            BufReader::new(File::open(&config.input_path)?),
            config.max_records,
        )?
    } else {
        LegacyAccidentWindows::default()
    };
    let (segment_history, toll_history) = load_history(config)?;
    // Validate the shared processor configuration before capturing it in a factory.
    let _ = LinearRoadProcessor::with_history(
        segment_history.clone(),
        toll_history.clone(),
        config.start_day_of_week,
    )?;

    fs::create_dir_all(&config.output_dir)?;
    let writers = Arc::new(Mutex::new(OutputWriters::create(&config.output_dir)?));
    let counts = Arc::new(Mutex::new(OutputCounts::default()));
    let input_records = Arc::new(AtomicU64::new(0));
    let input_path = config.input_path.clone();
    let max_records = config.max_records;
    let pace_input = config.pace_input;
    let start_day_of_week = config.start_day_of_week;
    let zero_based_travel_time = config.zero_based_travel_time;
    let legacy_validator_compat = config.legacy_validator_compat;
    let started = Arc::new(Instant::now());
    let source_started = Arc::clone(&started);
    let environment = ExecutionEnvironment::new();
    let input = environment.from_polling_source(move || CsvPollingSource {
        path: input_path.clone(),
        max_records,
        pace_input,
        started: Arc::clone(&source_started),
        input: None,
        records: 0,
    });
    let records_seen = Arc::clone(&input_records);
    let output = input.flat_map_rich::<OutputRecord, _, _>(move || {
        let mut processor = LinearRoadProcessor::with_history(
            segment_history.clone(),
            toll_history.clone(),
            start_day_of_week,
        )
        .expect("start day was validated above");
        if legacy_validator_compat {
            processor.set_legacy_validator_accident_windows(legacy_accident_windows.clone());
        }
        LinearRoadTransform {
            processor,
            zero_based_travel_time,
            records_seen: Arc::clone(&records_seen),
        }
    });
    let sink_writers = Arc::clone(&writers);
    let sink_counts = Arc::clone(&counts);
    let sink_started = Arc::clone(&started);
    let _sink = output.sink(move |record| {
        let mut emitted = record.clone();
        emitted.set_emit_time(sink_started.elapsed().as_secs() as i64);
        sink_writers
            .lock()
            .map_err(|_| "Linear Road output writer lock was poisoned".to_owned())?
            .write(&emitted)
            .map_err(|error| error.to_string())?;
        sink_counts
            .lock()
            .map_err(|_| "Linear Road output count lock was poisoned".to_owned())?
            .record(record.kind());
        Ok::<_, String>(())
    });

    environment.execute().map_err(LinearRoadRunError::Runtime)?;
    writers
        .lock()
        .map_err(|_| LinearRoadRunError::Io(io::Error::other("output writer lock was poisoned")))?
        .flush()?;
    let counts = counts
        .lock()
        .map_err(|_| LinearRoadRunError::Io(io::Error::other("output count lock was poisoned")))?;
    Ok(LinearRoadRunReport {
        input_records: input_records.load(Ordering::SeqCst),
        toll_alerts: counts.toll_alerts,
        accident_alerts: counts.accident_alerts,
        account_balances: counts.account_balances,
        daily_expenditures: counts.daily_expenditures,
        travel_time_estimates: counts.travel_time_estimates,
        elapsed: if config.legacy_validator_compat {
            job_started.elapsed()
        } else {
            started.elapsed()
        },
        output_dir: config.output_dir.clone(),
    })
}

/// Replays a buffered input source and writes validator-compatible CSV rows.
pub fn run_reader<R: BufRead>(
    mut reader: R,
    config: &LinearRoadRunConfig,
) -> Result<LinearRoadRunReport, LinearRoadRunError> {
    let run_started = Instant::now();
    if config.legacy_validator_compat {
        fs::create_dir_all(&config.output_dir)?;
        let (temporary_input, mut file) = TemporaryInputFile::create(&config.output_dir)?;
        io::copy(&mut reader, &mut file)?;
        drop(file);
        let windows = load_legacy_accident_windows(
            BufReader::new(File::open(&temporary_input.path)?),
            config.max_records,
        )?;
        let mut report = run_reader_with_windows(
            BufReader::new(File::open(&temporary_input.path)?),
            config,
            windows,
        )?;
        report.elapsed = run_started.elapsed();
        return Ok(report);
    }
    run_reader_with_windows(reader, config, LegacyAccidentWindows::default())
}

fn run_reader_with_windows<R: BufRead>(
    reader: R,
    config: &LinearRoadRunConfig,
    legacy_accident_windows: LegacyAccidentWindows,
) -> Result<LinearRoadRunReport, LinearRoadRunError> {
    let (segment_history, toll_history) = load_history(config)?;
    let mut processor =
        LinearRoadProcessor::with_history(segment_history, toll_history, config.start_day_of_week)?;
    processor.set_zero_based_travel_time(config.zero_based_travel_time);
    if config.legacy_validator_compat {
        processor.set_legacy_validator_accident_windows(legacy_accident_windows);
    }

    fs::create_dir_all(&config.output_dir)?;
    let mut outputs = OutputWriters::create(&config.output_dir)?;
    let mut report = LinearRoadRunReport {
        input_records: 0,
        toll_alerts: 0,
        accident_alerts: 0,
        account_balances: 0,
        daily_expenditures: 0,
        travel_time_estimates: 0,
        elapsed: Duration::ZERO,
        output_dir: config.output_dir.clone(),
    };
    let started = Instant::now();

    for input in InputReader::new(reader) {
        if config
            .max_records
            .is_some_and(|limit| report.input_records >= limit)
        {
            break;
        }
        let record = input.map_err(format_input_error)?;
        if config.pace_input {
            let simulation_offset = Duration::from_secs(input_time(&record) as u64);
            let deadline = started + simulation_offset;
            std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
        }
        let results = processor
            .process(record)
            .map_err(LinearRoadRunError::from)?;
        report.input_records += 1;
        for mut result in results {
            result.set_emit_time(started.elapsed().as_secs() as i64);
            outputs.write(&result)?;
            match result.kind() {
                OutputKind::TollAlerts => report.toll_alerts += 1,
                OutputKind::AccidentAlerts => report.accident_alerts += 1,
                OutputKind::AccountBalances => report.account_balances += 1,
                OutputKind::DailyExpenditures => report.daily_expenditures += 1,
                OutputKind::TravelTimeEstimates => report.travel_time_estimates += 1,
            }
        }
    }
    outputs.flush()?;
    report.elapsed = started.elapsed();
    Ok(report)
}

fn format_input_error(error: InputReadError) -> LinearRoadRunError {
    LinearRoadRunError::Input(error.to_string())
}

fn input_time(record: &InputRecord) -> i64 {
    match record {
        InputRecord::Position(report) => report.time,
        InputRecord::AccountBalance(request) => request.time,
        InputRecord::DailyExpenditure(request) => request.time,
        InputRecord::TravelTime(request) => request.time,
    }
}

fn load_history(
    config: &LinearRoadRunConfig,
) -> Result<(SegmentHistoryStore, TollHistoryStore), LinearRoadRunError> {
    let segment_history = match config.segment_history_path.as_ref() {
        Some(path) => SegmentHistoryStore::from_reader(BufReader::new(File::open(path)?))?,
        None => SegmentHistoryStore::default(),
    };
    let toll_history = match config.toll_history_path.as_ref() {
        Some(path) => TollHistoryStore::from_reader(BufReader::new(File::open(path)?))?,
        None => TollHistoryStore::default(),
    };
    Ok((segment_history, toll_history))
}

const LEGACY_VALIDATOR_STOP_PAIR_INTERVAL: i64 = 30;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct LegacyStopPosition {
    lane: i64,
    direction: i64,
    segment: i64,
    position_feet: i64,
}

struct LegacyStopPositionAggregate {
    first_pair_time: i64,
    last_pair_time: i64,
}

fn load_legacy_accident_windows<R: BufRead>(
    reader: R,
    max_records: Option<u64>,
) -> Result<LegacyAccidentWindows, LinearRoadRunError> {
    let mut recent_stop_reports: HashMap<(LegacyStopPosition, i64), VecDeque<i64>> = HashMap::new();
    let mut report_expirations = VecDeque::new();
    let mut completed_stop_pairs: HashMap<LegacyStopPosition, VecDeque<(i64, i64)>> =
        HashMap::new();
    let mut position_groups: HashMap<(i64, i64, i64), LegacyStopPositionAggregate> = HashMap::new();
    let mut previous_time = None;
    let mut records_read = 0_u64;

    for input in InputReader::new(reader) {
        if max_records.is_some_and(|limit| records_read >= limit) {
            break;
        }
        let record = input.map_err(format_input_error)?;
        records_read += 1;
        let time = input_time(&record);
        if let Some(previous) = previous_time {
            if time < previous {
                return Err(LinearRoadRunError::Processing(
                    ProcessError::TimeWentBackwards {
                        previous,
                        current: time,
                    },
                ));
            }
        }
        previous_time = Some(time);

        while report_expirations.front().is_some_and(|(report_time, _)| {
            time.saturating_sub(*report_time) > LEGACY_VALIDATOR_STOP_DURATION
        }) {
            let (report_time, key) = report_expirations.pop_front().expect("front was present");
            if let Some(times) = recent_stop_reports.get_mut(&key) {
                if times.front() == Some(&report_time) {
                    times.pop_front();
                }
                if times.is_empty() {
                    recent_stop_reports.remove(&key);
                }
            }
        }

        let InputRecord::Position(report) = record else {
            continue;
        };
        if report.speed_mph != 0 || !(0..=99).contains(&report.segment) {
            continue;
        }

        let stop_position = LegacyStopPosition {
            lane: report.lane,
            direction: report.direction,
            segment: report.segment,
            position_feet: report.position_feet,
        };
        let vehicle_key = (stop_position, report.vehicle_id);
        let episode_start = report.time.checked_sub(LEGACY_VALIDATOR_STOP_DURATION);
        let has_matching_report = episode_start.is_some_and(|start| {
            recent_stop_reports
                .get(&vehicle_key)
                .is_some_and(|times| times.contains(&start))
        });

        let times = recent_stop_reports.entry(vehicle_key).or_default();
        if times.back() != Some(&report.time) {
            times.push_back(report.time);
            report_expirations.push_back((report.time, vehicle_key));
        }

        if !has_matching_report {
            continue;
        }
        let start = episode_start.expect("a matched report has an episode start");
        let episodes = completed_stop_pairs.entry(stop_position).or_default();
        while episodes.front().is_some_and(|(other_start, _)| {
            start.saturating_sub(*other_start) > LEGACY_VALIDATOR_STOP_PAIR_INTERVAL
        }) {
            episodes.pop_front();
        }
        for (other_start, other_vehicle) in episodes.iter().copied() {
            if other_vehicle == report.vehicle_id
                || (other_start - start).abs() > LEGACY_VALIDATOR_STOP_PAIR_INTERVAL
            {
                continue;
            }
            let pair_time = start.max(other_start);
            let aggregate = position_groups
                .entry((report.direction, report.segment, report.position_feet))
                .or_insert(LegacyStopPositionAggregate {
                    first_pair_time: pair_time,
                    last_pair_time: pair_time,
                });
            aggregate.first_pair_time = aggregate.first_pair_time.min(pair_time);
            aggregate.last_pair_time = aggregate.last_pair_time.max(pair_time);
        }
        if !episodes.contains(&(start, report.vehicle_id)) {
            episodes.push_back((start, report.vehicle_id));
        }
    }

    let mut windows = LegacyAccidentWindows::default();
    for ((direction, segment, _position_feet), aggregate) in position_groups {
        windows.add_position_group(
            direction,
            segment,
            aggregate.first_pair_time,
            aggregate.last_pair_time,
        );
    }
    Ok(windows)
}

struct TemporaryInputFile {
    path: PathBuf,
}

impl TemporaryInputFile {
    fn create(directory: &std::path::Path) -> io::Result<(Self, File)> {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let path = directory.join(format!(
            ".linearroad-input-{}-{nonce}.tmp",
            std::process::id()
        ));
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        Ok((Self { path }, file))
    }
}

impl Drop for TemporaryInputFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

struct OutputWriters {
    toll_alerts: BufWriter<File>,
    accident_alerts: BufWriter<File>,
    account_balances: BufWriter<File>,
    daily_expenditures: BufWriter<File>,
    travel_time_estimates: BufWriter<File>,
}

impl OutputWriters {
    fn create(directory: &std::path::Path) -> io::Result<Self> {
        Ok(Self {
            toll_alerts: create_output(directory, OutputKind::TollAlerts)?,
            accident_alerts: create_output(directory, OutputKind::AccidentAlerts)?,
            account_balances: create_output(directory, OutputKind::AccountBalances)?,
            daily_expenditures: create_output(directory, OutputKind::DailyExpenditures)?,
            travel_time_estimates: create_output(directory, OutputKind::TravelTimeEstimates)?,
        })
    }

    fn write(&mut self, record: &OutputRecord) -> io::Result<()> {
        let writer = match record.kind() {
            OutputKind::TollAlerts => &mut self.toll_alerts,
            OutputKind::AccidentAlerts => &mut self.accident_alerts,
            OutputKind::AccountBalances => &mut self.account_balances,
            OutputKind::DailyExpenditures => &mut self.daily_expenditures,
            OutputKind::TravelTimeEstimates => &mut self.travel_time_estimates,
        };
        writeln!(writer, "{}", record.to_csv_row())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.toll_alerts.flush()?;
        self.accident_alerts.flush()?;
        self.account_balances.flush()?;
        self.daily_expenditures.flush()?;
        self.travel_time_estimates.flush()
    }
}

#[derive(Default)]
struct OutputCounts {
    toll_alerts: u64,
    accident_alerts: u64,
    account_balances: u64,
    daily_expenditures: u64,
    travel_time_estimates: u64,
}

impl OutputCounts {
    fn record(&mut self, kind: OutputKind) {
        match kind {
            OutputKind::TollAlerts => self.toll_alerts += 1,
            OutputKind::AccidentAlerts => self.accident_alerts += 1,
            OutputKind::AccountBalances => self.account_balances += 1,
            OutputKind::DailyExpenditures => self.daily_expenditures += 1,
            OutputKind::TravelTimeEstimates => self.travel_time_estimates += 1,
        }
    }
}

struct CsvPollingSource {
    path: PathBuf,
    max_records: Option<u64>,
    pace_input: bool,
    started: Arc<Instant>,
    input: Option<InputReader<BufReader<File>>>,
    records: u64,
}

impl PollingSource<InputRecord> for CsvPollingSource {
    fn open(&mut self) -> Result<(), String> {
        let file = File::open(&self.path).map_err(|error| error.to_string())?;
        self.input = Some(InputReader::new(BufReader::new(file)));
        Ok(())
    }

    fn poll_next(
        &mut self,
        _max_wait: Option<Duration>,
    ) -> Result<PollingSourcePoll<InputRecord>, String> {
        if self.max_records.is_some_and(|limit| self.records >= limit) {
            return Ok(PollingSourcePoll::Finished);
        }
        match self
            .input
            .as_mut()
            .ok_or_else(|| "Linear Road source was not opened".to_owned())?
            .next()
        {
            Some(Ok(record)) => {
                if self.pace_input {
                    let simulation_offset = Duration::from_secs(input_time(&record) as u64);
                    let deadline = *self.started.as_ref() + simulation_offset;
                    std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
                }
                self.records += 1;
                Ok(PollingSourcePoll::Event(StreamElement::Record(
                    StreamRecord::new(record),
                )))
            }
            Some(Err(error)) => Err(error.to_string()),
            None => Ok(PollingSourcePoll::Finished),
        }
    }

    fn close(&mut self) -> Result<(), String> {
        self.input = None;
        Ok(())
    }
}

struct LinearRoadTransform {
    processor: LinearRoadProcessor,
    zero_based_travel_time: bool,
    records_seen: Arc<AtomicU64>,
}

impl RichFlatMapFunction<InputRecord, OutputRecord> for LinearRoadTransform {
    fn open(&mut self) -> Result<(), String> {
        self.processor
            .set_zero_based_travel_time(self.zero_based_travel_time);
        Ok(())
    }

    fn flat_map(&mut self, record: &InputRecord) -> Result<Vec<OutputRecord>, String> {
        self.records_seen.fetch_add(1, Ordering::SeqCst);
        self.processor
            .process(record.clone())
            .map_err(|error| error.to_string())
    }
}

fn create_output(directory: &std::path::Path, kind: OutputKind) -> io::Result<BufWriter<File>> {
    Ok(BufWriter::new(File::create(
        directory.join(kind.file_name()),
    )?))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Cursor;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::{LinearRoadRunConfig, load_legacy_accident_windows, run_file, run_reader};

    #[test]
    fn replays_incrementally_and_writes_all_validator_output_files() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let output_dir = std::env::temp_dir().join(format!("linearroad-{unique}"));
        fs::create_dir_all(&output_dir).unwrap();
        let segment_history_path = output_dir.join("segment-history.csv");
        fs::write(
            &segment_history_path,
            "7,1,0,0,0,60,80,9\n14,1,0,0,0,80,100,11\n",
        )
        .unwrap();
        let toll_history_path = output_dir.join("toll-history.csv");
        fs::write(&toll_history_path, "7,1,0,42\n").unwrap();
        let input = concat!(
            "0,0,7,55,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
            "2,1,7,-1,-1,-1,-1,-1,-1,90,-1,-1,-1,-1,-1\n",
            "3,2,7,-1,0,-1,-1,-1,-1,91,-1,-1,-1,-1,1\n",
            "4,3,7,-1,0,-1,0,-1,-1,92,0,1,0,0,-1\n",
        );
        let config = LinearRoadRunConfig {
            output_dir: output_dir.clone(),
            segment_history_path: Some(segment_history_path),
            toll_history_path: Some(toll_history_path),
            ..LinearRoadRunConfig::default()
        };
        let report = run_reader(Cursor::new(input), &config).unwrap();

        assert_eq!(report.input_records, 4);
        assert_eq!(report.toll_alerts, 1);
        assert_eq!(report.account_balances, 1);
        assert_eq!(report.daily_expenditures, 1);
        assert_eq!(report.travel_time_estimates, 1);
        assert_eq!(
            fs::read_to_string(output_dir.join("toll-alerts.csv")).unwrap(),
            "0,7,0,0,-1,0\n"
        );
        let account_balance = fs::read_to_string(output_dir.join("account-balances.csv")).unwrap();
        let columns: Vec<_> = account_balance.trim_end().split(',').collect();
        assert_eq!(&columns[0..2], &["2", "1"]);
        assert!(columns[2].parse::<u64>().is_ok());
        assert_eq!(&columns[3..], &["90", "0", "0"]);
        let daily_expenditure =
            fs::read_to_string(output_dir.join("daily-expenditures.csv")).unwrap();
        let columns: Vec<_> = daily_expenditure.trim_end().split(',').collect();
        assert_eq!(&columns[0..2], &["3", "2"]);
        assert!(columns[2].parse::<u64>().is_ok());
        assert_eq!(&columns[3..], &["91", "42"]);
        let travel_time = fs::read_to_string(output_dir.join("travel-time-estimates.csv")).unwrap();
        let columns: Vec<_> = travel_time.trim_end().split(',').collect();
        assert_eq!(&columns[0..2], &["4", "92"]);
        assert!((columns[2].parse::<f64>().unwrap() - 3_600.0 / 70.0).abs() < 0.0001);
        assert_eq!(columns[3], "10");
        fs::remove_dir_all(output_dir).unwrap();
    }

    #[test]
    fn legacy_validator_mode_uses_the_precomputed_stop_window_for_reader_input() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let output_dir = std::env::temp_dir().join(format!("linearroad-legacy-{unique}"));
        let config = LinearRoadRunConfig {
            output_dir: output_dir.clone(),
            legacy_validator_compat: true,
            ..LinearRoadRunConfig::default()
        };
        let input = concat!(
            "0,0,1,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,0,2,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,120,1,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,120,2,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,120,3,45,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
        );

        let report = run_reader(Cursor::new(input), &config).unwrap();

        assert_eq!(report.input_records, 5);
        assert_eq!(report.accident_alerts, 1);
        assert_eq!(
            fs::read_to_string(output_dir.join("accident-alerts.csv")).unwrap(),
            "1,120,0,3,5\n"
        );
        assert!(fs::read_dir(&output_dir).unwrap().all(|entry| {
            !entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".linearroad-input-")
        }));
        fs::remove_dir_all(output_dir).unwrap();
    }

    #[test]
    fn legacy_accident_prepass_merges_position_groups_and_requires_valid_stop_pairs() {
        let input = concat!(
            "0,0,1,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,0,2,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,120,1,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,120,2,0,0,1,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,900,3,0,0,2,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,900,4,0,0,2,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,1020,3,0,0,2,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,1020,4,0,0,2,0,5,26400,-1,-1,-1,-1,-1,-1\n",
            "0,1500,5,0,0,1,0,6,31680,-1,-1,-1,-1,-1,-1\n",
            "0,1531,6,0,0,1,0,6,31680,-1,-1,-1,-1,-1,-1\n",
            "0,1620,5,0,0,1,0,6,31680,-1,-1,-1,-1,-1,-1\n",
            "0,1651,6,0,0,1,0,6,31680,-1,-1,-1,-1,-1,-1\n",
            "0,1800,7,0,0,1,0,7,36960,-1,-1,-1,-1,-1,-1\n",
            "0,1920,7,0,0,1,0,7,36960,-1,-1,-1,-1,-1,-1\n",
        );
        let windows = load_legacy_accident_windows(Cursor::new(input), None).unwrap();

        assert!(windows.is_active(0, 5, 2));
        assert!(windows.is_active(0, 5, 10));
        assert!(windows.is_active(0, 5, 18));
        assert!(!windows.is_active(0, 5, 19));
        assert!(!windows.is_active(0, 6, 40));
        assert!(!windows.is_active(0, 7, 40));
    }

    #[test]
    fn legacy_validator_prepass_keeps_pacing_relative_to_the_stream_start() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let output_dir = std::env::temp_dir().join(format!("linearroad-legacy-paced-{unique}"));
        fs::create_dir_all(&output_dir).unwrap();
        let input_path = output_dir.join("input.csv");
        fs::write(
            &input_path,
            concat!(
                "0,0,1,55,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
                "0,1,1,55,0,1,0,2,11000,-1,-1,-1,-1,-1,-1\n",
            ),
        )
        .unwrap();
        let config = LinearRoadRunConfig {
            input_path,
            output_dir: output_dir.clone(),
            use_local_runtime: true,
            pace_input: true,
            legacy_validator_compat: true,
            ..LinearRoadRunConfig::default()
        };

        let report = run_file(&config).unwrap();

        assert_eq!(report.input_records, 2);
        assert!(report.elapsed >= std::time::Duration::from_millis(950));
        fs::remove_dir_all(output_dir).unwrap();
    }

    #[test]
    fn bounded_replay_stops_after_the_requested_number_of_input_rows() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let output_dir = std::env::temp_dir().join(format!("linearroad-limit-{unique}"));
        let config = LinearRoadRunConfig {
            output_dir: output_dir.clone(),
            max_records: Some(1),
            ..LinearRoadRunConfig::default()
        };
        let report = run_reader(
            Cursor::new(concat!(
                "0,0,7,55,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
                "2,1,7,-1,-1,-1,-1,-1,-1,90,-1,-1,-1,-1,-1\n",
            )),
            &config,
        )
        .unwrap();

        assert_eq!(report.input_records, 1);
        assert_eq!(report.account_balances, 0);
        fs::remove_dir_all(output_dir).unwrap();
    }

    #[test]
    fn local_data_stream_executor_runs_a_bounded_linear_road_job() {
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let output_dir = std::env::temp_dir().join(format!("linearroad-runtime-{unique}"));
        fs::create_dir_all(&output_dir).unwrap();
        let input_path = output_dir.join("input.csv");
        fs::write(
            &input_path,
            concat!(
                "0,0,7,55,0,1,0,2,10560,-1,-1,-1,-1,-1,-1\n",
                "2,0,7,-1,-1,-1,-1,-1,-1,90,-1,-1,-1,-1,-1\n",
            ),
        )
        .unwrap();
        let config = LinearRoadRunConfig {
            input_path,
            output_dir: output_dir.clone(),
            use_local_runtime: true,
            pace_input: true,
            ..LinearRoadRunConfig::default()
        };
        let report = run_file(&config).unwrap();

        assert_eq!(report.input_records, 2);
        assert_eq!(report.toll_alerts, 1);
        assert_eq!(report.account_balances, 1);
        let account_balance = fs::read_to_string(output_dir.join("account-balances.csv")).unwrap();
        let columns: Vec<_> = account_balance.trim_end().split(',').collect();
        assert_eq!(&columns[0..2], &["2", "0"]);
        assert!(columns[2].parse::<u64>().is_ok());
        assert_eq!(&columns[3..], &["90", "0", "0"]);
        fs::remove_dir_all(output_dir).unwrap();
    }
}

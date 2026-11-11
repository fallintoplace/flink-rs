// SPDX-License-Identifier: MIT OR Apache-2.0
//! Streaming implementation of DEBS 2014 load prediction and outlier queries.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::error::Error;
use std::fs::File;
use std::io::{self, BufRead, BufReader};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use flink_rs_streaming::{ExecutionEnvironment, RichFlatMapFunction, StreamRecord};

const DATASET_START_SECONDS: i64 = 1_377_986_401;
const SECONDS_PER_DAY: i64 = 86_400;
const PREDICTION_SLICE_SECONDS: [i64; 5] = [60, 300, 900, 3_600, 7_200];
const OUTLIER_WINDOW_SECONDS: [i64; 2] = [3_600, 86_400];

/// One sensor measurement from the DEBS 2014 seven-column CSV format.
#[derive(Clone, Debug, PartialEq)]
pub struct Measurement {
    /// Input row identifier.
    pub id: u32,
    /// Event timestamp in Unix seconds.
    pub timestamp: i64,
    /// Sensor measurement.
    pub value: f64,
    /// `0` for accumulated work and `1` for load.
    pub property: u8,
    /// Smart plug identity within a household.
    pub plug: PlugKey,
}

/// Hierarchical identity of one smart plug.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct PlugKey {
    /// House identifier.
    pub house_id: u32,
    /// Household identifier within a house.
    pub household_id: u32,
    /// Plug identifier within a household.
    pub plug_id: u32,
}

/// A DEBS prediction or outlier result emitted by the workload.
#[derive(Clone, Debug, PartialEq)]
pub enum DebsResult {
    /// Prediction for a house or an individual plug.
    Prediction {
        /// Slice length used for the prediction.
        slice_seconds: i64,
        /// Start of the predicted target slice.
        target_slice_start: i64,
        /// House receiving the prediction.
        house_id: u32,
        /// `None` for a house prediction and `Some` for a plug prediction.
        plug: Option<PlugKey>,
        /// Predicted load.
        predicted_load: f64,
    },
    /// Percentage of active house plugs whose median exceeds the global median.
    OutlierPercentage {
        /// Sliding-window length.
        window_seconds: i64,
        /// Inclusive window start timestamp.
        timestamp_start: i64,
        /// Inclusive window end timestamp.
        timestamp_stop: i64,
        /// House identifier.
        house_id: u32,
        /// Percentage on the range `[0, 100]`.
        percentage: f64,
    },
}

/// Configuration for a local DEBS 2014 workload run.
#[derive(Clone, Debug)]
pub struct DebsConfig {
    /// Optional official-format CSV input. The local executor keeps a bounded input in memory.
    pub input_path: Option<PathBuf>,
    /// Maximum rows read from `input_path`.
    pub max_records: usize,
    /// Number of generated days when no input path is supplied.
    pub generated_days: u32,
    /// Number of houses in deterministic generated input.
    pub generated_houses: u32,
    /// Number of plugs per generated house.
    pub generated_plugs_per_house: u32,
    /// Spacing between generated measurements, in seconds.
    pub generated_interval_seconds: u32,
    /// Run the load-prediction query.
    pub run_prediction: bool,
    /// Run both sliding-window outlier queries.
    pub run_outliers: bool,
}

impl Default for DebsConfig {
    fn default() -> Self {
        Self {
            input_path: None,
            max_records: 100_000,
            generated_days: 2,
            generated_houses: 2,
            generated_plugs_per_house: 2,
            generated_interval_seconds: 30,
            run_prediction: true,
            run_outliers: true,
        }
    }
}

impl DebsConfig {
    /// Checks generated workload dimensions and selected queries.
    pub fn validate(&self) -> Result<(), String> {
        if self.max_records == 0 {
            return Err("maximum input row count must be positive".to_owned());
        }
        if self.generated_days == 0 || self.generated_houses == 0 {
            return Err("generated days and houses must be positive".to_owned());
        }
        if self.generated_plugs_per_house == 0 {
            return Err("generated plugs per house must be positive".to_owned());
        }
        if self.generated_interval_seconds == 0 || 60 % self.generated_interval_seconds != 0 {
            return Err("generated interval must be a positive divisor of 60 seconds".to_owned());
        }
        if !self.run_prediction && !self.run_outliers {
            return Err("at least one query must be enabled".to_owned());
        }
        Ok(())
    }
}

/// Counts and timing from one DEBS workload execution.
#[derive(Clone, Debug)]
pub struct DebsRunReport {
    /// Number of measurements consumed.
    pub input_records: usize,
    /// Number of load measurements processed.
    pub load_records: usize,
    /// Number of load-prediction output rows.
    pub prediction_rows: usize,
    /// Number of changed outlier percentages emitted.
    pub outlier_rows: usize,
    /// Wall-clock time including input generation or loading.
    pub elapsed: Duration,
    /// Stable checksum of all result records.
    pub checksum: u64,
}

/// Executes both DEBS 2014 queries over the configured bounded input.
pub fn run_debs2014(config: &DebsConfig) -> Result<DebsRunReport, Box<dyn Error>> {
    config.validate().map_err(invalid_input)?;
    let started = Instant::now();
    let measurements = if let Some(path) = config.input_path.as_ref() {
        read_measurements(path, config.max_records)?
    } else {
        generate_measurements(config)?
    };
    let input_records = measurements.len();
    let load_records = measurements
        .iter()
        .filter(|measurement| measurement.property == 1)
        .count();

    let environment = ExecutionEnvironment::new();
    let output = environment
        .from_records(measurements.into_iter().map(|measurement| {
            let timestamp_millis = measurement.timestamp.saturating_mul(1_000);
            StreamRecord::with_timestamp(measurement, timestamp_millis)
        }))
        .flat_map_rich::<DebsResult, _, _>({
            let run_prediction = config.run_prediction;
            let run_outliers = config.run_outliers;
            move || DebsOperator::new(run_prediction, run_outliers)
        })
        .collect_records();

    environment
        .execute()
        .map_err(|error| io::Error::other(error.to_string()))?;
    let results = output
        .values()
        .map_err(|error| io::Error::other(error.to_string()))?
        .into_iter()
        .map(StreamRecord::into_value)
        .collect::<Vec<_>>();
    let prediction_rows = results
        .iter()
        .filter(|result| matches!(result, DebsResult::Prediction { .. }))
        .count();
    let outlier_rows = results.len() - prediction_rows;

    Ok(DebsRunReport {
        input_records,
        load_records,
        prediction_rows,
        outlier_rows,
        elapsed: started.elapsed(),
        checksum: checksum_results(&results),
    })
}

fn read_measurements(
    path: &PathBuf,
    max_records: usize,
) -> Result<Vec<Measurement>, Box<dyn Error>> {
    let file = File::open(path)?;
    let mut measurements = Vec::new();
    for (line_index, line) in BufReader::new(file).lines().enumerate() {
        if measurements.len() >= max_records {
            break;
        }
        let line = line?;
        measurements.push(parse_measurement(&line, line_index + 1).map_err(invalid_input)?);
    }
    Ok(measurements)
}

fn parse_measurement(line: &str, line_number: usize) -> Result<Measurement, String> {
    let fields = line
        .trim_end_matches(['\r', '\n'])
        .split(',')
        .collect::<Vec<_>>();
    if fields.len() != 7 {
        return Err(format!(
            "line {line_number}: expected 7 columns, found {}",
            fields.len()
        ));
    }
    let parse = |index: usize, name: &str| {
        fields[index]
            .trim()
            .parse::<u32>()
            .map_err(|error| format!("line {line_number}: invalid {name}: {error}"))
    };
    let id = parse(0, "record id")?;
    let timestamp = fields[1]
        .trim()
        .parse::<i64>()
        .map_err(|error| format!("line {line_number}: invalid timestamp: {error}"))?;
    let value = fields[2]
        .trim()
        .parse::<f64>()
        .map_err(|error| format!("line {line_number}: invalid measurement: {error}"))?;
    if timestamp < DATASET_START_SECONDS || !value.is_finite() {
        return Err(format!(
            "line {line_number}: timestamp precedes the benchmark start or value is not finite"
        ));
    }
    let property = fields[3]
        .trim()
        .parse::<u8>()
        .map_err(|error| format!("line {line_number}: invalid property: {error}"))?;
    if property > 1 {
        return Err(format!("line {line_number}: property must be 0 or 1"));
    }
    Ok(Measurement {
        id,
        timestamp,
        value,
        property,
        plug: PlugKey {
            plug_id: parse(4, "plug id")?,
            household_id: parse(5, "household id")?,
            house_id: parse(6, "house id")?,
        },
    })
}

fn generate_measurements(config: &DebsConfig) -> Result<Vec<Measurement>, Box<dyn Error>> {
    let interval = i64::from(config.generated_interval_seconds);
    let seconds = i64::from(config.generated_days)
        .checked_mul(SECONDS_PER_DAY)
        .ok_or_else(|| invalid_input("generated date range is too large".to_owned()))?;
    let interval_count = usize::try_from(seconds / interval)
        .map_err(|_| invalid_input("generated event count is too large".to_owned()))?;
    let plugs_per_house = usize::try_from(config.generated_plugs_per_house)
        .map_err(|_| invalid_input("plug count is too large".to_owned()))?;
    let house_count = usize::try_from(config.generated_houses)
        .map_err(|_| invalid_input("house count is too large".to_owned()))?;
    let capacity = interval_count
        .checked_mul(plugs_per_house)
        .and_then(|count| count.checked_mul(house_count))
        .and_then(|count| count.checked_mul(2))
        .ok_or_else(|| invalid_input("generated event count is too large".to_owned()))?;
    let mut events = Vec::with_capacity(capacity);
    let mut id = 1u32;
    for interval_index in 0..interval_count {
        let timestamp = DATASET_START_SECONDS + interval_index as i64 * interval;
        for house_id in 0..config.generated_houses {
            for plug_id in 0..config.generated_plugs_per_house {
                let household_id = plug_id / 2;
                let load = 100.0
                    + f64::from(house_id) * 15.0
                    + f64::from(plug_id) * 7.0
                    + ((interval_index % 11 + (plug_id % 11) as usize * 3) % 11) as f64;
                let work = interval_index as f64 * (load / 3_600_000.0);
                let plug = PlugKey {
                    house_id,
                    household_id,
                    plug_id,
                };
                events.push(Measurement {
                    id,
                    timestamp,
                    value: work,
                    property: 0,
                    plug: plug.clone(),
                });
                id = id.checked_add(1).ok_or_else(|| {
                    invalid_input("generated record ids exceed the 32-bit schema".to_owned())
                })?;
                events.push(Measurement {
                    id,
                    timestamp,
                    value: load,
                    property: 1,
                    plug,
                });
                id = id.checked_add(1).ok_or_else(|| {
                    invalid_input("generated record ids exceed the 32-bit schema".to_owned())
                })?;
            }
        }
    }
    Ok(events)
}

struct DebsOperator {
    prediction_queries: Vec<PredictionQuery>,
    outlier_queries: Vec<OutlierQuery>,
    last_timestamp: Option<i64>,
}

impl DebsOperator {
    fn new(run_prediction: bool, run_outliers: bool) -> Self {
        Self {
            prediction_queries: if run_prediction {
                PREDICTION_SLICE_SECONDS
                    .iter()
                    .copied()
                    .map(PredictionQuery::new)
                    .collect()
            } else {
                Vec::new()
            },
            outlier_queries: if run_outliers {
                OUTLIER_WINDOW_SECONDS
                    .iter()
                    .copied()
                    .map(OutlierQuery::new)
                    .collect()
            } else {
                Vec::new()
            },
            last_timestamp: None,
        }
    }
}

impl RichFlatMapFunction<Measurement, DebsResult> for DebsOperator {
    fn flat_map(&mut self, measurement: &Measurement) -> Result<Vec<DebsResult>, String> {
        if self
            .last_timestamp
            .is_some_and(|last_timestamp| measurement.timestamp < last_timestamp)
        {
            return Err(format!(
                "input timestamp {} is earlier than the previous timestamp",
                measurement.timestamp
            ));
        }
        self.last_timestamp = Some(measurement.timestamp);
        if measurement.property != 1 {
            return Ok(Vec::new());
        }

        let mut output = Vec::new();
        for query in &mut self.prediction_queries {
            output.extend(query.process(measurement)?);
        }
        for query in &mut self.outlier_queries {
            query.process(measurement, &mut output);
        }
        Ok(output)
    }
}

#[derive(Clone, Copy, Debug)]
struct SliceAccumulator {
    index: i64,
    sum: f64,
    count: u64,
}

impl SliceAccumulator {
    fn average(self) -> f64 {
        self.sum / self.count as f64
    }
}

struct PredictionQuery {
    slice_seconds: i64,
    current: BTreeMap<PlugKey, SliceAccumulator>,
    plug_history: BTreeMap<(PlugKey, i64), f64>,
    house_history: BTreeMap<(u32, i64), f64>,
}

impl PredictionQuery {
    fn new(slice_seconds: i64) -> Self {
        Self {
            slice_seconds,
            current: BTreeMap::new(),
            plug_history: BTreeMap::new(),
            house_history: BTreeMap::new(),
        }
    }

    fn process(&mut self, measurement: &Measurement) -> Result<Vec<DebsResult>, String> {
        let offset = measurement.timestamp - DATASET_START_SECONDS;
        if offset < 0 {
            return Err("measurement precedes the DEBS dataset start".to_owned());
        }
        let slice_index = offset / self.slice_seconds;
        self.finalize_before(slice_index);

        let accumulator =
            self.current
                .entry(measurement.plug.clone())
                .or_insert(SliceAccumulator {
                    index: slice_index,
                    sum: 0.0,
                    count: 0,
                });
        if accumulator.index != slice_index {
            return Err("load records are not ordered by event time".to_owned());
        }
        accumulator.sum += measurement.value;
        accumulator.count += 1;
        let current_plug_average = accumulator.average();
        let target_slice = slice_index
            .checked_add(2)
            .ok_or_else(|| "prediction target slice overflows".to_owned())?;
        let slices_per_day = SECONDS_PER_DAY / self.slice_seconds;

        let plug_history = self.historical_values(target_slice, slices_per_day, |history_index| {
            self.plug_history
                .get(&(measurement.plug.clone(), history_index))
                .copied()
        });
        let mut output = Vec::with_capacity(2);
        if let Some(historical_median) = median(plug_history) {
            output.push(DebsResult::Prediction {
                slice_seconds: self.slice_seconds,
                target_slice_start: DATASET_START_SECONDS + target_slice * self.slice_seconds,
                house_id: measurement.plug.house_id,
                plug: Some(measurement.plug.clone()),
                predicted_load: (current_plug_average + historical_median) / 2.0,
            });
        }

        let current_house_average = self
            .current
            .iter()
            .filter(|(plug, accumulator)| {
                plug.house_id == measurement.plug.house_id && accumulator.index == slice_index
            })
            .map(|(_, accumulator)| accumulator.average())
            .sum::<f64>();
        let house_history = self.historical_values(target_slice, slices_per_day, |history_index| {
            self.house_history
                .get(&(measurement.plug.house_id, history_index))
                .copied()
        });
        if let Some(historical_median) = median(house_history) {
            output.push(DebsResult::Prediction {
                slice_seconds: self.slice_seconds,
                target_slice_start: DATASET_START_SECONDS + target_slice * self.slice_seconds,
                house_id: measurement.plug.house_id,
                plug: None,
                predicted_load: (current_house_average + historical_median) / 2.0,
            });
        }
        Ok(output)
    }

    fn historical_values(
        &self,
        target_slice: i64,
        slices_per_day: i64,
        mut get: impl FnMut(i64) -> Option<f64>,
    ) -> Vec<f64> {
        (1..=target_slice / slices_per_day)
            .filter_map(|day| get(target_slice - day * slices_per_day))
            .collect()
    }

    fn finalize_before(&mut self, current_slice: i64) {
        let finished = self
            .current
            .iter()
            .filter(|(_, accumulator)| accumulator.index < current_slice)
            .map(|(plug, accumulator)| (plug.clone(), *accumulator))
            .collect::<Vec<_>>();
        let mut house_totals = BTreeMap::<(u32, i64), f64>::new();
        for (plug, accumulator) in finished {
            self.current.remove(&plug);
            let average = accumulator.average();
            self.plug_history
                .insert((plug.clone(), accumulator.index), average);
            *house_totals
                .entry((plug.house_id, accumulator.index))
                .or_default() += average;
        }
        self.house_history.extend(house_totals);
    }
}

#[derive(Clone, Copy, Debug)]
struct OrderedLoad(f64);

impl PartialEq for OrderedLoad {
    fn eq(&self, other: &Self) -> bool {
        self.0.total_cmp(&other.0) == Ordering::Equal
    }
}

impl Eq for OrderedLoad {}

impl PartialOrd for OrderedLoad {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for OrderedLoad {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

#[derive(Default)]
struct OrderStatisticMultiset {
    root: Option<Box<OrderStatisticNode>>,
}

struct OrderStatisticNode {
    value: OrderedLoad,
    count: u64,
    subtree_count: u64,
    priority: u64,
    left: Option<Box<Self>>,
    right: Option<Box<Self>>,
}

impl OrderStatisticMultiset {
    fn len(&self) -> u64 {
        subtree_count(&self.root)
    }

    fn is_empty(&self) -> bool {
        self.root.is_none()
    }

    fn insert(&mut self, value: OrderedLoad) {
        self.root = Some(insert_order_statistic(self.root.take(), value));
    }

    fn remove(&mut self, value: OrderedLoad) -> bool {
        let (root, removed) = remove_order_statistic(self.root.take(), value);
        self.root = root;
        removed
    }

    fn select(&self, rank: u64) -> Option<OrderedLoad> {
        select_order_statistic(&self.root, rank)
    }

    fn median(&self) -> Option<f64> {
        let count = self.len();
        if count == 0 {
            return None;
        }
        let upper = self.select(count / 2)?.0;
        Some(if count % 2 == 0 {
            (self.select(count / 2 - 1)?.0 + upper) / 2.0
        } else {
            upper
        })
    }

    fn count_greater_than(&self, value: OrderedLoad) -> u64 {
        count_greater_than(&self.root, value)
    }
}

impl OrderStatisticNode {
    fn new(value: OrderedLoad) -> Self {
        Self {
            value,
            count: 1,
            subtree_count: 1,
            priority: order_statistic_priority(value),
            left: None,
            right: None,
        }
    }

    fn refresh(&mut self) {
        self.subtree_count = self
            .count
            .saturating_add(subtree_count(&self.left))
            .saturating_add(subtree_count(&self.right));
    }
}

fn subtree_count(node: &Option<Box<OrderStatisticNode>>) -> u64 {
    node.as_ref().map_or(0, |node| node.subtree_count)
}

fn insert_order_statistic(
    node: Option<Box<OrderStatisticNode>>,
    value: OrderedLoad,
) -> Box<OrderStatisticNode> {
    let Some(mut node) = node else {
        return Box::new(OrderStatisticNode::new(value));
    };

    match value.cmp(&node.value) {
        Ordering::Equal => node.count = node.count.saturating_add(1),
        Ordering::Less => {
            node.left = Some(insert_order_statistic(node.left.take(), value));
            if has_higher_priority(node.left.as_ref().unwrap(), &node) {
                node = rotate_order_statistic_right(node);
            }
        }
        Ordering::Greater => {
            node.right = Some(insert_order_statistic(node.right.take(), value));
            if has_higher_priority(node.right.as_ref().unwrap(), &node) {
                node = rotate_order_statistic_left(node);
            }
        }
    }
    node.refresh();
    node
}

fn remove_order_statistic(
    node: Option<Box<OrderStatisticNode>>,
    value: OrderedLoad,
) -> (Option<Box<OrderStatisticNode>>, bool) {
    let Some(mut node) = node else {
        return (None, false);
    };

    match value.cmp(&node.value) {
        Ordering::Less => {
            let (left, removed) = remove_order_statistic(node.left.take(), value);
            node.left = left;
            if removed {
                node.refresh();
            }
            (Some(node), removed)
        }
        Ordering::Greater => {
            let (right, removed) = remove_order_statistic(node.right.take(), value);
            node.right = right;
            if removed {
                node.refresh();
            }
            (Some(node), removed)
        }
        Ordering::Equal if node.count > 1 => {
            node.count -= 1;
            node.refresh();
            (Some(node), true)
        }
        Ordering::Equal => (
            merge_order_statistic(node.left.take(), node.right.take()),
            true,
        ),
    }
}

fn merge_order_statistic(
    left: Option<Box<OrderStatisticNode>>,
    right: Option<Box<OrderStatisticNode>>,
) -> Option<Box<OrderStatisticNode>> {
    match (left, right) {
        (None, right) => right,
        (left, None) => left,
        (Some(mut left), Some(mut right)) => {
            if has_higher_priority(&left, &right) {
                left.right = merge_order_statistic(left.right.take(), Some(right));
                left.refresh();
                Some(left)
            } else {
                right.left = merge_order_statistic(Some(left), right.left.take());
                right.refresh();
                Some(right)
            }
        }
    }
}

fn select_order_statistic(
    node: &Option<Box<OrderStatisticNode>>,
    rank: u64,
) -> Option<OrderedLoad> {
    let node = node.as_ref()?;
    let left_count = subtree_count(&node.left);
    if rank < left_count {
        select_order_statistic(&node.left, rank)
    } else if rank < left_count.saturating_add(node.count) {
        Some(node.value)
    } else {
        select_order_statistic(
            &node.right,
            rank.saturating_sub(left_count).saturating_sub(node.count),
        )
    }
}

fn count_greater_than(node: &Option<Box<OrderStatisticNode>>, value: OrderedLoad) -> u64 {
    let Some(node) = node else {
        return 0;
    };
    if node.value.0 > value.0 {
        subtree_count(&node.right)
            .saturating_add(node.count)
            .saturating_add(count_greater_than(&node.left, value))
    } else {
        count_greater_than(&node.right, value)
    }
}

fn has_higher_priority(left: &OrderStatisticNode, right: &OrderStatisticNode) -> bool {
    left.priority > right.priority || (left.priority == right.priority && left.value < right.value)
}

fn rotate_order_statistic_right(mut root: Box<OrderStatisticNode>) -> Box<OrderStatisticNode> {
    let mut child = root.left.take().expect("rotation requires a left child");
    root.left = child.right.take();
    root.refresh();
    child.right = Some(root);
    child.refresh();
    child
}

fn rotate_order_statistic_left(mut root: Box<OrderStatisticNode>) -> Box<OrderStatisticNode> {
    let mut child = root.right.take().expect("rotation requires a right child");
    root.right = child.left.take();
    root.refresh();
    child.left = Some(root);
    child.refresh();
    child
}

fn order_statistic_priority(value: OrderedLoad) -> u64 {
    let mut bits = value.0.to_bits().wrapping_add(0x9e37_79b9_7f4a_7c15);
    bits = (bits ^ (bits >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    bits = (bits ^ (bits >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    bits ^ (bits >> 31)
}

#[derive(Default)]
struct SlidingMedian {
    values: VecDeque<(i64, OrderedLoad)>,
    lower: BTreeMap<OrderedLoad, u64>,
    upper: BTreeMap<OrderedLoad, u64>,
    lower_len: usize,
    upper_len: usize,
}

impl SlidingMedian {
    fn push(&mut self, timestamp: i64, value: f64, window_seconds: i64) {
        self.expire(timestamp, window_seconds);
        let value = OrderedLoad(value);
        self.values.push_back((timestamp, value));
        self.insert(value);
    }

    fn expire(&mut self, timestamp: i64, window_seconds: i64) {
        let cutoff = timestamp - window_seconds;
        while self
            .values
            .front()
            .is_some_and(|(event_timestamp, _)| *event_timestamp <= cutoff)
        {
            if let Some((_, expired)) = self.values.pop_front() {
                self.remove(expired);
            }
        }
    }

    fn median(&self) -> Option<f64> {
        let count = self.lower_len + self.upper_len;
        if count == 0 {
            return None;
        }
        let lower_median = self.lower.last_key_value()?.0.0;
        if count % 2 == 1 {
            Some(lower_median)
        } else {
            let upper_median = self.upper.first_key_value()?.0.0;
            Some((lower_median + upper_median) / 2.0)
        }
    }

    fn insert(&mut self, value: OrderedLoad) {
        if self
            .lower
            .last_key_value()
            .is_none_or(|(largest_lower, _)| value <= *largest_lower)
        {
            *self.lower.entry(value).or_default() += 1;
            self.lower_len += 1;
        } else {
            *self.upper.entry(value).or_default() += 1;
            self.upper_len += 1;
        }
        self.rebalance();
    }

    fn remove(&mut self, value: OrderedLoad) {
        if remove_count(&mut self.lower, value) {
            self.lower_len -= 1;
        } else if remove_count(&mut self.upper, value) {
            self.upper_len -= 1;
        }
        self.rebalance();
    }

    fn rebalance(&mut self) {
        let target_lower = (self.lower_len + self.upper_len).div_ceil(2);
        while self.lower_len > target_lower {
            if let Some((value, count)) = self.lower.pop_last() {
                self.lower_len -= 1;
                self.upper_len += 1;
                add_count(&mut self.upper, value, 1);
                if count > 1 {
                    add_count(&mut self.lower, value, count - 1);
                }
            }
        }
        while self.lower_len < target_lower {
            if let Some((value, count)) = self.upper.pop_first() {
                self.upper_len -= 1;
                self.lower_len += 1;
                add_count(&mut self.lower, value, 1);
                if count > 1 {
                    add_count(&mut self.upper, value, count - 1);
                }
            }
        }
    }
}

fn add_count(counts: &mut BTreeMap<OrderedLoad, u64>, value: OrderedLoad, count: u64) {
    *counts.entry(value).or_default() += count;
}

fn remove_count(counts: &mut BTreeMap<OrderedLoad, u64>, value: OrderedLoad) -> bool {
    let Some(count) = counts.get_mut(&value) else {
        return false;
    };
    *count -= 1;
    if *count == 0 {
        counts.remove(&value);
    }
    true
}

struct OutlierQuery {
    window_seconds: i64,
    plugs: BTreeMap<PlugKey, SlidingMedian>,
    next_expirations: BTreeSet<(i64, PlugKey)>,
    global_medians: OrderStatisticMultiset,
    house_medians: BTreeMap<u32, OrderStatisticMultiset>,
    previous_house_ratios: BTreeMap<u32, (u64, u64)>,
}

impl OutlierQuery {
    fn new(window_seconds: i64) -> Self {
        Self {
            window_seconds,
            plugs: BTreeMap::new(),
            next_expirations: BTreeSet::new(),
            global_medians: OrderStatisticMultiset::default(),
            house_medians: BTreeMap::new(),
            previous_house_ratios: BTreeMap::new(),
        }
    }

    fn process(&mut self, measurement: &Measurement, output: &mut Vec<DebsResult>) {
        self.expire(measurement.timestamp);

        let plug = measurement.plug.clone();
        let previous_oldest = self
            .plugs
            .get(&plug)
            .and_then(|values| values.values.front().map(|(timestamp, _)| *timestamp));
        if let Some(oldest) = previous_oldest {
            self.next_expirations.remove(&(oldest, plug.clone()));
        }
        let previous_median = self.plugs.get(&plug).and_then(SlidingMedian::median);
        let (next_median, next_oldest) = {
            let values = self.plugs.entry(plug.clone()).or_default();
            values.push(
                measurement.timestamp,
                measurement.value,
                self.window_seconds,
            );
            (
                values.median(),
                values.values.front().map(|(timestamp, _)| *timestamp),
            )
        };
        self.update_plug_median(&plug, previous_median, next_median);
        if let Some(oldest) = next_oldest {
            self.next_expirations.insert((oldest, plug));
        }

        let Some(global_median) = self.global_medians.median() else {
            return;
        };

        for (house_id, medians) in &self.house_medians {
            let above = medians.count_greater_than(OrderedLoad(global_median));
            let total = medians.len();
            let ratio = normalize_ratio(above, total);
            if self.previous_house_ratios.get(house_id) == Some(&ratio) {
                continue;
            }
            self.previous_house_ratios.insert(*house_id, ratio);
            output.push(DebsResult::OutlierPercentage {
                window_seconds: self.window_seconds,
                timestamp_start: measurement.timestamp - self.window_seconds + 1,
                timestamp_stop: measurement.timestamp,
                house_id: *house_id,
                percentage: 100.0 * above as f64 / total as f64,
            });
        }
    }

    fn expire(&mut self, timestamp: i64) {
        let cutoff = timestamp - self.window_seconds;
        let expired = self
            .next_expirations
            .iter()
            .take_while(|(oldest, _)| *oldest <= cutoff)
            .cloned()
            .collect::<Vec<_>>();

        for (oldest, plug) in expired {
            self.next_expirations.remove(&(oldest, plug.clone()));
            let Some((previous_median, next_median, next_oldest)) =
                self.plugs.get_mut(&plug).map(|values| {
                    let previous_median = values.median();
                    values.expire(timestamp, self.window_seconds);
                    (
                        previous_median,
                        values.median(),
                        values.values.front().map(|(timestamp, _)| *timestamp),
                    )
                })
            else {
                continue;
            };
            self.update_plug_median(&plug, previous_median, next_median);
            if let Some(oldest) = next_oldest {
                self.next_expirations.insert((oldest, plug));
            } else {
                self.plugs.remove(&plug);
            }
        }
    }

    fn update_plug_median(&mut self, plug: &PlugKey, previous: Option<f64>, next: Option<f64>) {
        let previous = previous.map(OrderedLoad);
        let next = next.map(OrderedLoad);
        if previous == next {
            return;
        }

        if let Some(previous) = previous {
            let was_present = self.global_medians.remove(previous);
            debug_assert!(was_present, "plug median was missing from the global set");
            let remove_house =
                if let Some(house_medians) = self.house_medians.get_mut(&plug.house_id) {
                    let was_present = house_medians.remove(previous);
                    debug_assert!(was_present, "plug median was missing from its house set");
                    next.is_none() && house_medians.is_empty()
                } else {
                    false
                };
            if remove_house {
                self.house_medians.remove(&plug.house_id);
                self.previous_house_ratios.remove(&plug.house_id);
            }
        }

        if let Some(next) = next {
            self.global_medians.insert(next);
            self.house_medians
                .entry(plug.house_id)
                .or_default()
                .insert(next);
        }
    }
}

fn median(mut values: Vec<f64>) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    let middle = values.len() / 2;
    let is_even = values.len() % 2 == 0;
    let (lower_values, upper_median, _) = values.select_nth_unstable_by(middle, f64::total_cmp);
    Some(if is_even {
        let lower_median = lower_values.iter().copied().max_by(f64::total_cmp)?;
        (lower_median + *upper_median) / 2.0
    } else {
        *upper_median
    })
}

fn normalize_ratio(above: u64, total: u64) -> (u64, u64) {
    if above == 0 || above == total {
        return (above / total.max(1), 1);
    }
    let divisor = gcd(above, total);
    (above / divisor, total / divisor)
}

fn gcd(mut left: u64, mut right: u64) -> u64 {
    while right != 0 {
        (left, right) = (right, left % right);
    }
    left
}

fn checksum_results(results: &[DebsResult]) -> u64 {
    let mut checksum = 0xcbf29ce484222325u64;
    for result in results {
        let mut bytes = Vec::with_capacity(64);
        match result {
            DebsResult::Prediction {
                slice_seconds,
                target_slice_start,
                house_id,
                plug,
                predicted_load,
            } => {
                bytes.push(0);
                bytes.extend(slice_seconds.to_le_bytes());
                bytes.extend(target_slice_start.to_le_bytes());
                bytes.extend(house_id.to_le_bytes());
                bytes.extend(predicted_load.to_bits().to_le_bytes());
                if let Some(plug) = plug {
                    bytes.push(1);
                    bytes.extend(plug.house_id.to_le_bytes());
                    bytes.extend(plug.household_id.to_le_bytes());
                    bytes.extend(plug.plug_id.to_le_bytes());
                } else {
                    bytes.push(0);
                }
            }
            DebsResult::OutlierPercentage {
                window_seconds,
                timestamp_start,
                timestamp_stop,
                house_id,
                percentage,
            } => {
                bytes.push(1);
                bytes.extend(window_seconds.to_le_bytes());
                bytes.extend(timestamp_start.to_le_bytes());
                bytes.extend(timestamp_stop.to_le_bytes());
                bytes.extend(house_id.to_le_bytes());
                bytes.extend(percentage.to_bits().to_le_bytes());
            }
        }
        for byte in bytes {
            checksum ^= u64::from(byte);
            checksum = checksum.wrapping_mul(0x100000001b3);
        }
    }
    checksum
}

fn invalid_input(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
mod tests {
    use super::{
        DATASET_START_SECONDS, DebsConfig, DebsOperator, DebsResult, Measurement,
        OrderStatisticMultiset, OrderedLoad, OutlierQuery, PlugKey, PredictionQuery,
        SECONDS_PER_DAY, SlidingMedian, median, normalize_ratio, parse_measurement,
    };
    use flink_rs_streaming::RichFlatMapFunction;

    fn measurement(timestamp: i64, plug_id: u32, house_id: u32, value: f64) -> Measurement {
        Measurement {
            id: timestamp as u32,
            timestamp,
            value,
            property: 1,
            plug: PlugKey {
                house_id,
                household_id: 0,
                plug_id,
            },
        }
    }

    fn outlier_results(query: &mut OutlierQuery, measurement: &Measurement) -> Vec<DebsResult> {
        let mut output = Vec::new();
        query.process(measurement, &mut output);
        output
    }

    #[test]
    fn parses_official_schema_and_rejects_bad_fields() {
        let row = parse_measurement("1,1377986401,82.042,1,2,3,4", 1).unwrap();
        assert_eq!(row.plug.house_id, 4);
        assert_eq!(row.plug.household_id, 3);
        assert_eq!(row.plug.plug_id, 2);
        assert!(parse_measurement("1,2,3", 2).is_err());
        assert!(parse_measurement("1,1377986401,NaN,1,2,3,4", 3).is_err());
        assert!(parse_measurement("1,1377986401,2,3,2,3,4", 4).is_err());
    }

    #[test]
    fn median_and_expiring_window_cover_odd_even_and_boundary_values() {
        assert_eq!(median(vec![3.0, 1.0, 2.0]), Some(2.0));
        assert_eq!(median(vec![4.0, 2.0, 1.0, 3.0]), Some(2.5));
        let mut window = SlidingMedian::default();
        window.push(10, 1.0, 3);
        window.push(11, 5.0, 3);
        assert_eq!(window.median(), Some(3.0));
        window.push(13, 9.0, 3);
        assert_eq!(window.median(), Some(7.0));
    }

    #[test]
    fn sliding_median_matches_sorted_reference_with_duplicates_and_expiry() {
        let choices = [-2.0, 0.0, 0.0, 0.0, 1.0, 3.0];
        for window_seconds in [0, 1, 3, 7, 100] {
            let mut window = SlidingMedian::default();
            let mut reference = Vec::<(i64, f64)>::new();
            let mut state = 0x5eed_u64;

            for timestamp in 0..512_i64 {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                let value = choices[(state as usize) % choices.len()];
                window.push(timestamp, value, window_seconds);
                reference
                    .retain(|(event_timestamp, _)| *event_timestamp > timestamp - window_seconds);
                reference.push((timestamp, value));

                let mut expected = reference
                    .iter()
                    .map(|(_, value)| *value)
                    .collect::<Vec<_>>();
                expected.sort_by(f64::total_cmp);
                let middle = expected.len() / 2;
                let expected_median = if expected.len() % 2 == 0 {
                    (expected[middle - 1] + expected[middle]) / 2.0
                } else {
                    expected[middle]
                };

                assert_eq!(window.lower_len + window.upper_len, reference.len());
                assert_eq!(window.median(), Some(expected_median));
            }
        }
    }

    #[test]
    fn order_statistic_multiset_matches_sorted_reference_with_duplicates_and_signed_zero() {
        let choices = [-3.0, -0.0, 0.0, 1.0, 1.0, 2.0, 9.0];
        let mut values = OrderStatisticMultiset::default();
        let mut reference = Vec::<f64>::new();
        let mut state = 0x0bad_5eed_u64;

        for step in 0..1_024_u64 {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1);
            let value = choices[(state as usize) % choices.len()];
            values.insert(OrderedLoad(value));
            reference.push(value);

            if step % 3 == 0 {
                let remove_index = (state.rotate_left(13) as usize) % reference.len();
                let removed = reference.remove(remove_index);
                assert!(values.remove(OrderedLoad(removed)));
            }

            let mut sorted = reference.clone();
            sorted.sort_by(f64::total_cmp);
            let expected_median = if sorted.is_empty() {
                None
            } else {
                let middle = sorted.len() / 2;
                Some(if sorted.len() % 2 == 0 {
                    (sorted[middle - 1] + sorted[middle]) / 2.0
                } else {
                    sorted[middle]
                })
            };
            assert_eq!(values.len() as usize, sorted.len());
            assert_eq!(values.median(), expected_median);

            for threshold in [-3.0, -0.0, 0.0, 1.0, 2.0, 9.0] {
                let expected = reference.iter().filter(|value| **value > threshold).count() as u64;
                assert_eq!(values.count_greater_than(OrderedLoad(threshold)), expected);
            }
        }
    }

    #[test]
    fn outlier_query_matches_brute_force_across_expirations_and_ties() {
        use std::collections::BTreeMap;

        let mut query = OutlierQuery::new(3);
        let mut reference = BTreeMap::<PlugKey, Vec<(i64, f64)>>::new();
        let mut previous_ratios = BTreeMap::<u32, (u64, u64)>::new();
        let inputs = [
            measurement(10, 0, 0, 1.0),
            measurement(10, 1, 0, 3.0),
            measurement(10, 0, 1, 2.0),
            measurement(11, 1, 1, 0.0),
            measurement(12, 0, 0, 5.0),
            measurement(13, 1, 0, 1.0),
            measurement(14, 0, 1, 9.0),
            measurement(14, 0, 0, 0.0),
            measurement(15, 1, 1, 7.0),
            measurement(17, 1, 0, 8.0),
            measurement(18, 0, 0, 0.0),
        ];

        for input in inputs {
            let cutoff = input.timestamp - 3;
            for values in reference.values_mut() {
                values.retain(|(timestamp, _)| *timestamp > cutoff);
            }
            reference.retain(|_, values| !values.is_empty());
            reference
                .entry(input.plug.clone())
                .or_default()
                .push((input.timestamp, input.value));

            let plug_medians = reference
                .iter()
                .map(|(plug, readings)| {
                    let readings = readings.iter().map(|(_, value)| *value).collect();
                    (plug.clone(), median(readings).unwrap())
                })
                .collect::<Vec<_>>();
            let global_median =
                median(plug_medians.iter().map(|(_, value)| *value).collect()).unwrap();
            let mut house_counts = BTreeMap::<u32, (u64, u64)>::new();
            for (plug, value) in plug_medians {
                let counts = house_counts.entry(plug.house_id).or_default();
                counts.1 += 1;
                if value > global_median {
                    counts.0 += 1;
                }
            }
            previous_ratios.retain(|house_id, _| house_counts.contains_key(house_id));
            let expected = house_counts
                .into_iter()
                .filter_map(|(house_id, (above, total))| {
                    let ratio = normalize_ratio(above, total);
                    if previous_ratios.get(&house_id) == Some(&ratio) {
                        return None;
                    }
                    previous_ratios.insert(house_id, ratio);
                    Some(DebsResult::OutlierPercentage {
                        window_seconds: 3,
                        timestamp_start: input.timestamp - 2,
                        timestamp_stop: input.timestamp,
                        house_id,
                        percentage: 100.0 * above as f64 / total as f64,
                    })
                })
                .collect::<Vec<_>>();

            assert_eq!(outlier_results(&mut query, &input), expected);
        }
    }

    #[test]
    fn query_emits_only_when_house_percentage_changes() {
        let mut query = OutlierQuery::new(3_600);
        let first = outlier_results(&mut query, &measurement(DATASET_START_SECONDS, 0, 0, 1.0));
        assert_eq!(first.len(), 1);
        let second = outlier_results(
            &mut query,
            &measurement(DATASET_START_SECONDS + 1, 0, 0, 1.0),
        );
        assert!(second.is_empty());
        let changed = outlier_results(
            &mut query,
            &measurement(DATASET_START_SECONDS + 2, 1, 0, 3.0),
        );
        assert_eq!(changed.len(), 1);
        assert!(matches!(
            changed[0],
            DebsResult::OutlierPercentage {
                percentage: 50.0,
                ..
            }
        ));
        assert!(
            outlier_results(
                &mut query,
                &measurement(DATASET_START_SECONDS + 3, 1, 0, 3.0),
            )
            .is_empty()
        );
        outlier_results(
            &mut query,
            &measurement(DATASET_START_SECONDS + 4, 1, 0, 1.0),
        );
        outlier_results(
            &mut query,
            &measurement(DATASET_START_SECONDS + 5, 1, 0, 1.0),
        );
        let changed_again = outlier_results(
            &mut query,
            &measurement(DATASET_START_SECONDS + 6, 1, 0, 1.0),
        );
        assert!(matches!(
            changed_again[0],
            DebsResult::OutlierPercentage {
                percentage: 0.0,
                ..
            }
        ));
    }

    #[test]
    fn query_rejects_out_of_order_event_timestamps() {
        let mut operator = DebsOperator::new(true, false);
        operator
            .flat_map(&measurement(DATASET_START_SECONDS + 1, 0, 0, 1.0))
            .unwrap();
        assert!(
            operator
                .flat_map(&measurement(DATASET_START_SECONDS, 0, 0, 1.0))
                .is_err()
        );
    }

    #[test]
    fn prediction_uses_previous_day_slice_averages_for_plug_and_house() {
        let mut query = PredictionQuery::new(60);
        let plug = PlugKey {
            house_id: 4,
            household_id: 2,
            plug_id: 1,
        };
        let mut first = measurement(DATASET_START_SECONDS + 120, 1, 4, 10.0);
        first.plug = plug.clone();
        query.process(&first).unwrap();
        let mut second = measurement(DATASET_START_SECONDS + 150, 1, 4, 30.0);
        second.plug = plug.clone();
        query.process(&second).unwrap();
        let mut next_slice = measurement(DATASET_START_SECONDS + 180, 1, 4, 99.0);
        next_slice.plug = plug.clone();
        query.process(&next_slice).unwrap();

        let mut next_day = measurement(DATASET_START_SECONDS + SECONDS_PER_DAY, 1, 4, 100.0);
        next_day.plug = plug;
        let output = query.process(&next_day).unwrap();
        assert_eq!(output.len(), 2);
        assert!(output.iter().all(|record| matches!(
            record,
            DebsResult::Prediction {
                slice_seconds: 60,
                predicted_load,
                ..
            } if (*predicted_load - 60.0).abs() < 1e-12
        )));
    }

    #[test]
    fn config_and_ratio_normalization_cover_empty_and_invalid_cases() {
        assert!(
            DebsConfig {
                generated_interval_seconds: 7,
                ..DebsConfig::default()
            }
            .validate()
            .is_err()
        );
        assert_eq!(normalize_ratio(0, 0), (0, 1));
        assert_eq!(normalize_ratio(2, 4), (1, 2));
    }
}

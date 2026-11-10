// SPDX-License-Identifier: MIT OR Apache-2.0
//! Records and mergeable statistics used by Theodolite workload adapters.

use std::time::Instant;

use flink_rs_streaming::AggregateFunction;
use serde::Serialize;

#[derive(Clone, Copy)]
pub(crate) struct Measurement {
    pub(crate) sensor_id: u64,
    pub(crate) timestamp_ms: i64,
    pub(crate) value_w: f64,
    pub(crate) created_at: Instant,
}

#[derive(Clone)]
pub(crate) struct DimensionValue {
    pub(crate) key: String,
    pub(crate) timestamp_ms: i64,
    pub(crate) value_w: f64,
    pub(crate) created_at: Instant,
}

#[derive(Serialize)]
pub(crate) struct OutputJson<'a> {
    pub(crate) key: &'a str,
    pub(crate) timestamp_ms: i64,
    pub(crate) count: u64,
    pub(crate) sum_w: f64,
    pub(crate) min_w: f64,
    pub(crate) max_w: f64,
    pub(crate) mean_w: f64,
    pub(crate) variance_w: f64,
}

pub(crate) struct FormattedOutput {
    pub(crate) json: String,
    pub(crate) latency_ms: u64,
}

#[derive(Default)]
pub(crate) struct Statistics {
    count: u64,
    sum: f64,
    mean: f64,
    sum_squared_delta: f64,
    min: f64,
    max: f64,
    key: Option<String>,
    timestamp_ms: i64,
    created_at: Option<Instant>,
}

impl Statistics {
    fn add(&mut self, value: &DimensionValue) {
        let next_count = self.count + 1;
        let delta = value.value_w - self.mean;
        self.mean += delta / next_count as f64;
        self.sum_squared_delta += delta * (value.value_w - self.mean);
        self.sum += value.value_w;
        if self.count == 0 {
            self.min = value.value_w;
            self.max = value.value_w;
            self.key = Some(value.key.clone());
        } else {
            self.min = self.min.min(value.value_w);
            self.max = self.max.max(value.value_w);
        }
        self.count = next_count;
        if self
            .created_at
            .is_none_or(|created| value.created_at > created)
        {
            self.created_at = Some(value.created_at);
            self.timestamp_ms = value.timestamp_ms;
        }
    }

    fn merge(mut self, other: Self) -> Self {
        if self.count == 0 {
            return other;
        }
        if other.count == 0 {
            return self;
        }

        let combined_count = self.count + other.count;
        let delta = other.mean - self.mean;
        let left_count = self.count as f64;
        let right_count = other.count as f64;
        let combined_count_f = combined_count as f64;
        self.mean += delta * right_count / combined_count_f;
        self.sum_squared_delta +=
            other.sum_squared_delta + delta * delta * left_count * right_count / combined_count_f;
        self.sum += other.sum;
        self.min = self.min.min(other.min);
        self.max = self.max.max(other.max);
        self.count = combined_count;
        if other.created_at > self.created_at {
            self.created_at = other.created_at;
            self.timestamp_ms = other.timestamp_ms;
        }
        self.key = self.key.or(other.key);
        self
    }
}

pub(crate) struct StatisticsFunction;

impl AggregateFunction<DimensionValue, Statistics, StatisticsOutput> for StatisticsFunction {
    fn create_accumulator(&self) -> Statistics {
        Statistics::default()
    }

    fn add(&self, value: &DimensionValue, mut accumulator: Statistics) -> Statistics {
        accumulator.add(value);
        accumulator
    }

    fn get_result(&self, accumulator: &Statistics) -> StatisticsOutput {
        StatisticsOutput {
            key: accumulator
                .key
                .as_deref()
                .expect("a fired window contains at least one record")
                .to_owned(),
            timestamp_ms: accumulator.timestamp_ms,
            count: accumulator.count,
            sum_w: accumulator.sum,
            min_w: accumulator.min,
            max_w: accumulator.max,
            mean_w: accumulator.mean,
            variance_w: accumulator.sum_squared_delta / accumulator.count as f64,
            created_at: accumulator
                .created_at
                .expect("a fired window contains a creation time"),
        }
    }

    fn merge(&self, left: Statistics, right: Statistics) -> Statistics {
        left.merge(right)
    }
}

pub(crate) struct StatisticsOutput {
    key: String,
    timestamp_ms: i64,
    count: u64,
    sum_w: f64,
    min_w: f64,
    max_w: f64,
    mean_w: f64,
    variance_w: f64,
    created_at: Instant,
}

impl StatisticsOutput {
    pub(crate) fn json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&OutputJson {
            key: &self.key,
            timestamp_ms: self.timestamp_ms,
            count: self.count,
            sum_w: self.sum_w,
            min_w: self.min_w,
            max_w: self.max_w,
            mean_w: self.mean_w,
            variance_w: self.variance_w,
        })
    }

    pub(crate) fn formatted(&self) -> Result<FormattedOutput, serde_json::Error> {
        let json = self.json()?;
        Ok(FormattedOutput {
            json,
            latency_ms: elapsed_millis(self.created_at),
        })
    }
}

pub(crate) fn elapsed_millis(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

pub(crate) fn format_measurement(
    measurement: &Measurement,
) -> Result<FormattedOutput, serde_json::Error> {
    let key = format!("sensor-{}", measurement.sensor_id);
    let json = serde_json::to_string(&OutputJson {
        key: &key,
        timestamp_ms: measurement.timestamp_ms,
        count: 1,
        sum_w: measurement.value_w,
        min_w: measurement.value_w,
        max_w: measurement.value_w,
        mean_w: measurement.value_w,
        variance_w: 0.0,
    })?;
    Ok(FormattedOutput {
        json,
        latency_ms: elapsed_millis(measurement.created_at),
    })
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use flink_rs_streaming::AggregateFunction;

    use super::{DimensionValue, Statistics, StatisticsFunction};

    fn values(numbers: &[f64]) -> Statistics {
        let function = StatisticsFunction;
        numbers.iter().enumerate().fold(
            function.create_accumulator(),
            |accumulator, (index, value)| {
                function.add(
                    &DimensionValue {
                        key: "sensor-1".to_owned(),
                        timestamp_ms: index as i64,
                        value_w: *value,
                        created_at: Instant::now() + Duration::from_millis(index as u64),
                    },
                    accumulator,
                )
            },
        )
    }

    #[test]
    fn statistics_match_population_summary() {
        let result =
            StatisticsFunction.get_result(&values(&[2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]));

        assert_eq!(result.key, "sensor-1");
        assert_eq!(result.count, 8);
        assert_eq!(result.sum_w, 40.0);
        assert_eq!(result.min_w, 2.0);
        assert_eq!(result.max_w, 9.0);
        assert_eq!(result.mean_w, 5.0);
        assert_eq!(result.variance_w, 4.0);
    }

    #[test]
    fn merging_statistics_matches_a_single_pass() {
        let function = StatisticsFunction;
        let merged = function.merge(values(&[2.0, 4.0, 4.0, 4.0]), values(&[5.0, 5.0, 7.0, 9.0]));
        let result = function.get_result(&merged);

        assert_eq!(result.count, 8);
        assert_eq!(result.sum_w, 40.0);
        assert_eq!(result.mean_w, 5.0);
        assert_eq!(result.variance_w, 4.0);
    }

    #[test]
    fn single_and_negative_values_have_defined_extrema_and_variance() {
        let single = StatisticsFunction.get_result(&values(&[4.5]));
        assert_eq!(single.count, 1);
        assert_eq!(single.min_w, 4.5);
        assert_eq!(single.max_w, 4.5);
        assert_eq!(single.variance_w, 0.0);

        let negative = StatisticsFunction.get_result(&values(&[-2.0, 2.0]));
        assert_eq!(negative.min_w, -2.0);
        assert_eq!(negative.max_w, 2.0);
        assert_eq!(negative.mean_w, 0.0);
        assert_eq!(negative.variance_w, 4.0);
    }

    #[test]
    fn result_json_contains_all_statistics() {
        let output = StatisticsFunction.get_result(&values(&[2.0, 4.0]));
        let json: serde_json::Value = serde_json::from_str(&output.json().unwrap()).unwrap();

        assert_eq!(json["key"], "sensor-1");
        assert_eq!(json["count"], 2);
        assert_eq!(json["sum_w"], 6.0);
        assert_eq!(json["min_w"], 2.0);
        assert_eq!(json["max_w"], 4.0);
        assert_eq!(json["mean_w"], 3.0);
        assert_eq!(json["variance_w"], 1.0);
    }

    #[test]
    fn empty_accumulators_merge_without_changing_populated_statistics() {
        let function = StatisticsFunction;
        let result = function
            .get_result(&function.merge(function.create_accumulator(), values(&[1.0, 3.0])));

        assert_eq!(result.count, 2);
        assert_eq!(result.mean_w, 2.0);
        assert_eq!(result.variance_w, 1.0);
    }

    #[test]
    fn empty_result_is_never_requested_from_a_window_accumulator() {
        let function = StatisticsFunction;
        let empty = Statistics::default();
        assert_eq!(empty.count, 0);
        assert!(std::panic::catch_unwind(|| function.get_result(&empty)).is_err());
    }
}

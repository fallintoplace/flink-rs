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
mod tests;

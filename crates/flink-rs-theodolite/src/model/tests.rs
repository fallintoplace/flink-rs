// SPDX-License-Identifier: MIT OR Apache-2.0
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

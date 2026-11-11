// SPDX-License-Identifier: MIT OR Apache-2.0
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

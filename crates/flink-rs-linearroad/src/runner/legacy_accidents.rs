// SPDX-License-Identifier: MIT OR Apache-2.0
//! Legacy Linear Road accident detection window reconstruction.

use super::*;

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

pub(super) fn load_legacy_accident_windows<R: BufRead>(
    reader: R,
    max_records: Option<u64>,
) -> Result<LegacyAccidentWindows, LinearRoadRunError> {
    let mut recent_stop_reports: HashMap<(LegacyStopPosition, i64), VecDeque<i64>> = HashMap::new();
    let mut report_expirations = VecDeque::new();
    let mut completed_stop_pairs: HashMap<LegacyStopPosition, VecDeque<(i64, i64)>> =
        HashMap::new();
    let mut position_groups: HashMap<(i64, i64, i64), LegacyStopPositionAggregate> = HashMap::new();
    let mut previous_time = None;
    for (records_read, input) in InputReader::new(reader).enumerate() {
        if max_records.is_some_and(|limit| records_read as u64 >= limit) {
            break;
        }
        let record = input.map_err(format_input_error)?;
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

// SPDX-License-Identifier: MIT OR Apache-2.0
use std::io::Cursor;

use crate::{
    AccountBalanceRequest, InputRecord, PositionReport, SegmentHistoryStore, TollHistoryStore,
};

use super::{LegacyAccidentWindows, LinearRoadProcessor, ProcessError};

fn position(time: i64, vehicle_id: i64, segment: i64, speed: i64) -> InputRecord {
    InputRecord::Position(PositionReport {
        time,
        vehicle_id,
        speed_mph: speed,
        expressway: 0,
        lane: 1,
        direction: 0,
        segment,
        position_feet: segment * 5_280,
    })
}

#[test]
fn issues_zero_toll_quote_when_free_flow_statistics_are_missing() {
    let mut processor = LinearRoadProcessor::new();
    let output = processor.process_at(position(0, 7, 2, 55), 12).unwrap();
    assert_eq!(
        output,
        vec![crate::OutputRecord::TollAlert {
            vehicle_id: 7,
            time: 0,
            emit: 12,
            lav: -1,
            toll: 0,
        }]
    );
}

#[test]
fn calculates_toll_from_previous_minute_occupancy_and_five_lav_minutes() {
    let mut processor = LinearRoadProcessor::new();
    for vehicle_id in 0..51 {
        processor.process(position(0, vehicle_id, 2, 20)).unwrap();
    }
    for vehicle_id in 100..151 {
        processor.process(position(60, vehicle_id, 2, 35)).unwrap();
    }
    let outputs = processor.process(position(120, 300, 2, 45)).unwrap();
    assert!(
        matches!(
            outputs.as_slice(),
            [crate::OutputRecord::TollAlert {
                lav: 27,
                toll: 2,
                ..
            }]
        ),
        "unexpected output: {outputs:?}"
    );
}

#[test]
fn charges_the_pending_quote_when_a_vehicle_leaves_a_segment() {
    let mut processor = LinearRoadProcessor::new();
    for vehicle_id in 0..51 {
        processor.process(position(0, vehicle_id, 2, 35)).unwrap();
    }
    for vehicle_id in 100..151 {
        processor.process(position(60, vehicle_id, 2, 35)).unwrap();
    }
    processor.process(position(120, 300, 2, 45)).unwrap();
    let exit = processor.process(position(150, 300, 3, 45)).unwrap();
    assert!(matches!(
        exit.as_slice(),
        [crate::OutputRecord::TollAlert { toll: 0, .. }]
    ));
    let balance = processor
        .process(InputRecord::AccountBalance(AccountBalanceRequest {
            time: 180,
            vehicle_id: 300,
            query_id: 91,
        }))
        .unwrap();
    assert!(matches!(
        balance.as_slice(),
        [crate::OutputRecord::AccountBalance {
            result_time: 150,
            balance: 2,
            ..
        }]
    ));
}

#[test]
fn does_not_charge_the_pending_quote_when_vehicle_exits_on_ramp() {
    let mut processor = LinearRoadProcessor::new();
    for vehicle_id in 0..51 {
        processor.process(position(0, vehicle_id, 2, 35)).unwrap();
    }
    for vehicle_id in 100..151 {
        processor.process(position(60, vehicle_id, 2, 35)).unwrap();
    }
    processor.process(position(120, 300, 2, 45)).unwrap();
    processor
        .process(InputRecord::Position(PositionReport {
            time: 150,
            vehicle_id: 300,
            speed_mph: 20,
            expressway: 0,
            lane: 4,
            direction: 0,
            segment: 2,
            position_feet: 15_000,
        }))
        .unwrap();
    let balance = processor
        .process(InputRecord::AccountBalance(AccountBalanceRequest {
            time: 150,
            vehicle_id: 300,
            query_id: 92,
        }))
        .unwrap();
    assert!(matches!(
        balance.as_slice(),
        [crate::OutputRecord::AccountBalance {
            result_time: 120,
            balance: 0,
            ..
        }]
    ));
}

#[test]
fn alerts_an_upstream_vehicle_after_four_shared_stop_reports() {
    let mut processor = LinearRoadProcessor::new();
    let stopped_position = |time, vehicle_id| {
        InputRecord::Position(PositionReport {
            time,
            vehicle_id,
            speed_mph: 0,
            expressway: 0,
            lane: 1,
            direction: 0,
            segment: 5,
            position_feet: 26_500,
        })
    };
    for time in [0, 30, 60, 90] {
        processor.process(stopped_position(time, 1)).unwrap();
        processor.process(stopped_position(time, 2)).unwrap();
    }

    let too_early = processor.process(position(119, 3, 2, 45)).unwrap();
    assert!(
        !too_early
            .iter()
            .any(|record| matches!(record, crate::OutputRecord::AccidentAlert { .. }))
    );
    let alerts = processor.process(position(120, 4, 2, 45)).unwrap();
    assert!(alerts.iter().any(|record| matches!(
        record,
        crate::OutputRecord::AccidentAlert {
            vehicle_id: 4,
            segment: 5,
            ..
        }
    )));
}

#[test]
fn accident_remains_until_a_participant_moves_two_miles() {
    let mut processor = LinearRoadProcessor::new();
    let stopped_position = |time, vehicle_id| {
        InputRecord::Position(PositionReport {
            time,
            vehicle_id,
            speed_mph: 0,
            expressway: 0,
            lane: 1,
            direction: 0,
            segment: 5,
            position_feet: 26_500,
        })
    };
    for time in [0, 30, 60, 90] {
        processor.process(stopped_position(time, 1)).unwrap();
        processor.process(stopped_position(time, 2)).unwrap();
    }
    processor.process(position(120, 3, 2, 45)).unwrap();
    processor.process(position(150, 1, 5, 45)).unwrap();
    let still_active = processor.process(position(180, 4, 2, 45)).unwrap();
    assert!(still_active.iter().any(|record| matches!(
        record,
        crate::OutputRecord::AccidentAlert { segment: 5, .. }
    )));

    processor.process(position(210, 1, 8, 45)).unwrap();
    assert!(!processor.active_accidents_by_vehicle.contains_key(&1));
    assert!(!processor.active_accidents_by_vehicle.contains_key(&2));
    let cleared = processor.process(position(240, 5, 2, 45)).unwrap();
    assert!(
        !cleared
            .iter()
            .any(|record| matches!(record, crate::OutputRecord::AccidentAlert { .. }))
    );
}

#[test]
fn legacy_validator_mode_expires_accidents_after_its_fixed_duration() {
    let mut processor = LinearRoadProcessor::new();
    let mut windows = LegacyAccidentWindows::default();
    windows.add_position_group(0, 5, 0, 0);
    processor.set_legacy_validator_accident_windows(windows);

    let still_active = processor.process(position(239, 3, 2, 45)).unwrap();
    assert!(still_active.iter().any(|record| matches!(
        record,
        crate::OutputRecord::AccidentAlert { segment: 5, .. }
    )));
    let expired = processor.process(position(240, 4, 2, 45)).unwrap();
    assert!(
        !expired
            .iter()
            .any(|record| matches!(record, crate::OutputRecord::AccidentAlert { .. }))
    );
}

#[test]
fn bundled_validator_requires_zero_speed_for_accident_candidates() {
    let mut processor = LinearRoadProcessor::new();
    let stopped_position = |time, vehicle_id| {
        InputRecord::Position(PositionReport {
            time,
            vehicle_id,
            speed_mph: 20,
            expressway: 0,
            lane: 1,
            direction: 0,
            segment: 5,
            position_feet: 26_500,
        })
    };
    for time in [0, 30, 60, 90, 120] {
        processor.process(stopped_position(time, 1)).unwrap();
        processor.process(stopped_position(time, 2)).unwrap();
    }
    let alerts = processor.process(position(150, 3, 2, 45)).unwrap();
    assert!(
        !alerts
            .iter()
            .any(|record| matches!(record, crate::OutputRecord::AccidentAlert { .. }))
    );
}

#[test]
fn accident_suppresses_upstream_tolls_starting_in_the_following_minute() {
    let mut processor = LinearRoadProcessor::new();
    for vehicle_id in 0..51 {
        processor.process(position(0, vehicle_id, 2, 20)).unwrap();
    }
    let stopped_position = |time, vehicle_id| {
        InputRecord::Position(PositionReport {
            time,
            vehicle_id,
            speed_mph: 0,
            expressway: 0,
            lane: 1,
            direction: 0,
            segment: 5,
            position_feet: 26_500,
        })
    };
    processor.process(stopped_position(0, 1)).unwrap();
    processor.process(stopped_position(0, 2)).unwrap();
    processor.process(stopped_position(30, 1)).unwrap();
    processor.process(stopped_position(30, 2)).unwrap();
    for vehicle_id in 100..151 {
        processor.process(position(60, vehicle_id, 2, 35)).unwrap();
    }
    processor.process(stopped_position(60, 1)).unwrap();
    processor.process(stopped_position(60, 2)).unwrap();
    processor.process(stopped_position(90, 1)).unwrap();
    processor.process(stopped_position(90, 2)).unwrap();

    let before_next_minute = processor.process(position(100, 300, 2, 45)).unwrap();
    assert!(matches!(
        before_next_minute.as_slice(),
        [crate::OutputRecord::TollAlert { toll: 2, .. }]
    ));
    let after_minute_boundary = processor.process(position(120, 301, 2, 45)).unwrap();
    assert!(
        after_minute_boundary
            .iter()
            .any(|record| matches!(record, crate::OutputRecord::TollAlert { toll: 0, .. })),
        "unexpected output: {after_minute_boundary:?}"
    );
}

#[test]
fn rejects_timestamps_that_move_backwards() {
    let mut processor = LinearRoadProcessor::new();
    processor.process(position(10, 7, 2, 55)).unwrap();
    let error = processor.process(position(9, 8, 2, 55)).unwrap_err();
    assert_eq!(
        error,
        ProcessError::TimeWentBackwards {
            previous: 10,
            current: 9,
        }
    );
}

#[test]
fn historical_queries_use_ten_week_weekday_history_and_advance_arrival_time() {
    let segments = SegmentHistoryStore::from_reader(Cursor::new(concat!(
        "7,1,0,0,2,60,80,9\n",
        "14,1,0,0,2,40,100,11\n",
        "8,1,0,0,2,1,1,999\n",
        "7,2,0,0,3,30,80,18\n",
        "14,2,0,0,3,20,100,24\n",
        "7,3,0,0,4,100,0,0\n",
        "14,3,0,0,4,100,0,0\n",
    )))
    .unwrap();
    let mut processor =
        LinearRoadProcessor::with_history(segments, TollHistoryStore::default(), 0).unwrap();
    let travel = processor
        .process_at(
            InputRecord::TravelTime(crate::TravelTimeRequest {
                time: 0,
                vehicle_id: 7,
                expressway: 0,
                query_id: 5,
                start_segment: 2,
                end_segment: 4,
                day_of_week: 0,
                time_of_day: 0,
            }),
            0,
        )
        .unwrap();
    assert!(matches!(
        travel.as_slice(),
        [crate::OutputRecord::TravelTimeEstimate {
            travel_time_seconds,
            toll: 31,
            ..
        }] if (*travel_time_seconds - 216.0).abs() < 0.0001
    ));
}

#[test]
fn travel_time_advances_weekday_when_the_route_crosses_midnight() {
    let segments = SegmentHistoryStore::from_reader(Cursor::new(concat!(
        "1,1440,0,0,2,60,80,5\n",
        "7,1,0,0,3,30,80,6\n",
    )))
    .unwrap();
    let mut processor =
        LinearRoadProcessor::with_history(segments, TollHistoryStore::default(), 0).unwrap();
    let travel = processor
        .process_at(
            InputRecord::TravelTime(crate::TravelTimeRequest {
                time: 0,
                vehicle_id: 7,
                expressway: 0,
                query_id: 6,
                start_segment: 2,
                end_segment: 4,
                day_of_week: 6,
                time_of_day: 1_439,
            }),
            0,
        )
        .unwrap();
    assert!(matches!(
        travel.as_slice(),
        [crate::OutputRecord::TravelTimeEstimate {
            travel_time_seconds,
            toll: 11,
            ..
        }] if (*travel_time_seconds - 180.0).abs() < 0.0001
    ));
}

#[test]
fn travel_time_keeps_fractional_segment_seconds_for_later_history_lookups() {
    let mut rows = String::new();
    for day in [7, 14] {
        for (segment, minute) in [(0, 1), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6)] {
            rows.push_str(&format!("{day},{minute},0,0,{segment},70,80,1\n"));
        }
        rows.push_str(&format!("{day},6,0,0,7,20,80,60\n"));
        rows.push_str(&format!("{day},7,0,0,7,70,80,7\n"));
    }
    let segments = SegmentHistoryStore::from_reader(Cursor::new(rows)).unwrap();
    let mut processor =
        LinearRoadProcessor::with_history(segments, TollHistoryStore::default(), 0).unwrap();
    let travel = processor
        .process_at(
            InputRecord::TravelTime(crate::TravelTimeRequest {
                time: 0,
                vehicle_id: 7,
                expressway: 0,
                query_id: 7,
                start_segment: 0,
                end_segment: 8,
                day_of_week: 0,
                time_of_day: 0,
            }),
            0,
        )
        .unwrap();
    assert!(matches!(
        travel.as_slice(),
        [crate::OutputRecord::TravelTimeEstimate {
            travel_time_seconds,
            toll: 14,
            ..
        }] if (*travel_time_seconds - (8.0 * 3_600.0 / 70.0)).abs() < 0.0001
    ));
}

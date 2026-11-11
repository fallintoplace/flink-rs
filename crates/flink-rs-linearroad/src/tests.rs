// SPDX-License-Identifier: MIT OR Apache-2.0
use std::io::Cursor;

use super::{
    AccountBalanceRequest, DailyExpenditureRequest, InputParseErrorKind, InputReadError,
    InputReader, InputRecord, PositionReport, TravelTimeRequest, parse_line,
};

#[test]
fn parses_official_position_report_fields() {
    let record = parse_line(1, "0,7,42,65,3,2,1,88,465123,-1,-1,-1,-1,-1,-1\n").unwrap();
    assert_eq!(
        record,
        InputRecord::Position(PositionReport {
            time: 7,
            vehicle_id: 42,
            speed_mph: 65,
            expressway: 3,
            lane: 2,
            direction: 1,
            segment: 88,
            position_feet: 465_123,
        })
    );
}

#[test]
fn parses_historical_query_variants_from_their_official_columns() {
    assert_eq!(
        parse_line(2, "2,8,42,-1,-1,-1,-1,-1,-1,90,-1,-1,-1,-1,-1\r\n").unwrap(),
        InputRecord::AccountBalance(AccountBalanceRequest {
            time: 8,
            vehicle_id: 42,
            query_id: 90,
        })
    );
    assert_eq!(
        parse_line(3, "3,10,231,-1,0,-1,-1,-1,-1,0,-1,-1,-1,-1,60").unwrap(),
        InputRecord::DailyExpenditure(DailyExpenditureRequest {
            time: 10,
            vehicle_id: 231,
            expressway: 0,
            query_id: 0,
            day: 60,
        })
    );
    assert_eq!(
        parse_line(4, "4,11,77,-1,2,-1,-1,-1,-1,8,3,9,5,601,-1").unwrap(),
        InputRecord::TravelTime(TravelTimeRequest {
            time: 11,
            vehicle_id: 77,
            expressway: 2,
            query_id: 8,
            start_segment: 3,
            end_segment: 9,
            day_of_week: 5,
            time_of_day: 601,
        })
    );

    assert_eq!(
        parse_line(5, "4,23,396,-1,0,-1,-1,-1,-1,1,0,0,0,0,-1").unwrap(),
        InputRecord::TravelTime(TravelTimeRequest {
            time: 23,
            vehicle_id: 396,
            expressway: 0,
            query_id: 1,
            start_segment: 0,
            end_segment: 0,
            day_of_week: 0,
            time_of_day: 0,
        })
    );
}

#[test]
fn ignores_unused_fields_without_requiring_numeric_sentinels() {
    let record = parse_line(5, "0,0,7,0,0,0,0,0,0,not-used,ignored,,,,").unwrap();
    assert!(matches!(record, InputRecord::Position(_)));
}

#[test]
fn reports_wrong_field_count_with_line_number() {
    let error = parse_line(17, "0,1,2").unwrap_err();
    assert_eq!(error.line_number(), Some(17));
    assert_eq!(
        error.kind(),
        &InputParseErrorKind::WrongFieldCount { actual: 3 }
    );
    assert_eq!(
        error.to_string(),
        "line 17: expected 15 comma-separated fields, found 3"
    );
}

#[test]
fn rejects_unknown_types_and_invalid_required_fields() {
    let unknown_type = parse_line(6, "9,1,2,3,4,5,6,7,8,9,10,11,12,13,14").unwrap_err();
    assert_eq!(
        unknown_type.kind(),
        &InputParseErrorKind::UnknownType {
            value: "9".to_owned()
        }
    );

    let invalid_vehicle = parse_line(7, "0,1,NaN,3,4,5,6,7,8,9,10,11,12,13,14").unwrap_err();
    assert_eq!(
        invalid_vehicle.kind(),
        &InputParseErrorKind::InvalidInteger {
            field: "VID",
            value: "NaN".to_owned(),
        }
    );
}

#[test]
fn rejects_values_outside_the_published_field_domains() {
    let invalid_speed = parse_line(8, "0,1,2,101,0,0,0,0,0,-1,-1,-1,-1,-1,-1").unwrap_err();
    assert_eq!(
        invalid_speed.kind(),
        &InputParseErrorKind::OutOfRange {
            field: "Spd",
            value: 101,
            minimum: 0,
            maximum: 100,
        }
    );

    let invalid_day = parse_line(9, "3,1,2,-1,0,-1,-1,-1,-1,0,-1,-1,-1,-1,0").unwrap_err();
    assert_eq!(
        invalid_day.kind(),
        &InputParseErrorKind::OutOfRange {
            field: "Day",
            value: 0,
            minimum: 1,
            maximum: 69,
        }
    );

    let invalid_travel_time =
        parse_line(10, "4,1,2,-1,0,-1,-1,-1,-1,0,3,9,8,1441,-1").unwrap_err();
    assert_eq!(
        invalid_travel_time.kind(),
        &InputParseErrorKind::OutOfRange {
            field: "DOW",
            value: 8,
            minimum: 0,
            maximum: 7,
        }
    );

    let official_exit =
        parse_line(11, "0,10058,118404,38,0,4,1,-1,-6,-1,-1,-1,-1,-1,-1").unwrap();
    assert!(matches!(official_exit, InputRecord::Position(_)));

    let invalid_travel_lane =
        parse_line(12, "0,1,2,38,0,3,1,-1,-6,-1,-1,-1,-1,-1,-1").unwrap_err();
    assert_eq!(
        invalid_travel_lane.kind(),
        &InputParseErrorKind::OutOfRange {
            field: "Seg",
            value: -1,
            minimum: 0,
            maximum: 99,
        }
    );

    for (day_of_week, time_of_day) in [(7, 0), (0, 1_440)] {
        let row = format!("4,1,2,-1,0,-1,-1,-1,-1,0,3,9,{day_of_week},{time_of_day},-1");
        assert_eq!(
            parse_line(13, &row).unwrap_err().kind(),
            &InputParseErrorKind::InvalidTravelTimeEncoding {
                day_of_week,
                time_of_day,
            }
        );
    }
}

#[test]
fn rejects_a_zero_line_number() {
    let error = parse_line(0, "0,0,1,2,3,1,0,4,5,-1,-1,-1,-1,-1,-1").unwrap_err();
    assert_eq!(error.kind(), &InputParseErrorKind::InvalidLineNumber);
    assert_eq!(error.line_number(), None);
}

#[test]
fn keeps_reading_after_a_bad_row_and_tracks_line_numbers() {
    let input = Cursor::new(
        "0,0,1,32,0,0,0,10,53320,-1,-1,-1,-1,-1,-1\ninvalid\n2,1,1,-1,-1,-1,-1,-1,-1,0,-1,-1,-1,-1,-1\n",
    );
    let mut reader = InputReader::new(input);

    assert!(matches!(reader.next(), Some(Ok(InputRecord::Position(_)))));
    assert!(matches!(
        reader.next(),
        Some(Err(InputReadError::Parse(error))) if error.line_number() == Some(2)
    ));
    assert!(matches!(
        reader.next(),
        Some(Ok(InputRecord::AccountBalance(_)))
    ));
    assert_eq!(reader.lines_read(), 3);
    assert!(reader.next().is_none());
}

#[test]
fn rejects_blank_rows_and_trailing_extra_fields() {
    assert_eq!(
        parse_line(1, "\n").unwrap_err().kind(),
        &InputParseErrorKind::WrongFieldCount { actual: 1 }
    );
    assert_eq!(
        parse_line(2, "0,0,1,2,3,4,5,6,7,8,9,10,11,12,13,14")
            .unwrap_err()
            .kind(),
        &InputParseErrorKind::WrongFieldCount { actual: 16 }
    );
}

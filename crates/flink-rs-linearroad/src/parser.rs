// SPDX-License-Identifier: MIT OR Apache-2.0
//! Parser for official Linear Road CSV input.

use super::{
    AccountBalanceRequest, DailyExpenditureRequest, INPUT_FIELD_COUNT, InputParseError,
    InputParseErrorKind, InputRecord, PositionReport, TravelTimeRequest,
};

/// Parses one row from the official 15-column comma-separated input format.
///
/// The parser reads only the fields relevant to the row's type. Unused fields
/// remain untouched because the official format uses `-1` sentinels there.
pub fn parse_line(line_number: usize, line: &str) -> Result<InputRecord, InputParseError> {
    if line_number == 0 {
        return Err(InputParseError::invalid_line_number());
    }

    let line = line.trim_end_matches(['\n', '\r']);
    let mut fields = [""; INPUT_FIELD_COUNT];
    let mut actual_field_count = 0;
    for field in line.split(',') {
        if actual_field_count < INPUT_FIELD_COUNT {
            fields[actual_field_count] = field.trim();
        }
        actual_field_count += 1;
    }
    if actual_field_count != INPUT_FIELD_COUNT {
        return Err(InputParseError::new(
            line_number,
            InputParseErrorKind::WrongFieldCount {
                actual: actual_field_count,
            },
        ));
    }

    let record_type = parse_integer(line_number, fields[0], "Type")?;
    let time = parse_integer(line_number, fields[1], "Time")?;
    let vehicle_id = parse_integer(line_number, fields[2], "VID")?;
    let record = match record_type {
        0 => InputRecord::Position(PositionReport {
            time,
            vehicle_id,
            speed_mph: parse_integer(line_number, fields[3], "Spd")?,
            expressway: parse_integer(line_number, fields[4], "XWay")?,
            lane: parse_integer(line_number, fields[5], "Lane")?,
            direction: parse_integer(line_number, fields[6], "Dir")?,
            segment: parse_integer(line_number, fields[7], "Seg")?,
            position_feet: parse_integer(line_number, fields[8], "Pos")?,
        }),
        2 => InputRecord::AccountBalance(AccountBalanceRequest {
            time,
            vehicle_id,
            query_id: parse_integer(line_number, fields[9], "QID")?,
        }),
        3 => InputRecord::DailyExpenditure(DailyExpenditureRequest {
            time,
            vehicle_id,
            expressway: parse_integer(line_number, fields[4], "XWay")?,
            query_id: parse_integer(line_number, fields[9], "QID")?,
            day: parse_integer(line_number, fields[14], "Day")?,
        }),
        4 => InputRecord::TravelTime(TravelTimeRequest {
            time,
            vehicle_id,
            expressway: parse_integer(line_number, fields[4], "XWay")?,
            query_id: parse_integer(line_number, fields[9], "QID")?,
            start_segment: parse_integer(line_number, fields[10], "Sinit")?,
            end_segment: parse_integer(line_number, fields[11], "Send")?,
            day_of_week: parse_integer(line_number, fields[12], "DOW")?,
            time_of_day: parse_integer(line_number, fields[13], "TOD")?,
        }),
        value => {
            return Err(InputParseError::new(
                line_number,
                InputParseErrorKind::UnknownType {
                    value: value.to_string(),
                },
            ));
        }
    };
    validate_record(line_number, &record)?;
    Ok(record)
}

fn validate_record(line_number: usize, record: &InputRecord) -> Result<(), InputParseError> {
    match record {
        InputRecord::Position(report) => {
            validate_range(line_number, "Time", report.time, 0, 10_799)?;
            validate_range(line_number, "VID", report.vehicle_id, 0, i64::MAX)?;
            validate_range(line_number, "Spd", report.speed_mph, 0, 100)?;
            validate_range(line_number, "XWay", report.expressway, 0, 9)?;
            validate_range(line_number, "Lane", report.lane, 0, 4)?;
            validate_range(line_number, "Dir", report.direction, 0, 1)?;
            let is_official_exit_sentinel =
                report.lane == 4 && report.segment == -1 && report.position_feet == -6;
            if !is_official_exit_sentinel {
                validate_range(line_number, "Seg", report.segment, 0, 99)?;
                validate_range(line_number, "Pos", report.position_feet, 0, 527_999)?;
            }
        }
        InputRecord::AccountBalance(request) => {
            validate_range(line_number, "Time", request.time, 0, 10_799)?;
            validate_range(line_number, "VID", request.vehicle_id, 0, i64::MAX)?;
            validate_range(line_number, "QID", request.query_id, 0, i64::MAX)?;
        }
        InputRecord::DailyExpenditure(request) => {
            validate_range(line_number, "Time", request.time, 0, 10_799)?;
            validate_range(line_number, "VID", request.vehicle_id, 0, i64::MAX)?;
            validate_range(line_number, "XWay", request.expressway, 0, 9)?;
            validate_range(line_number, "QID", request.query_id, 0, i64::MAX)?;
            validate_range(line_number, "Day", request.day, 1, 69)?;
        }
        InputRecord::TravelTime(request) => {
            validate_range(line_number, "Time", request.time, 0, 10_799)?;
            validate_range(line_number, "VID", request.vehicle_id, 0, i64::MAX)?;
            validate_range(line_number, "XWay", request.expressway, 0, 9)?;
            validate_range(line_number, "QID", request.query_id, 0, i64::MAX)?;
            validate_range(line_number, "Sinit", request.start_segment, 0, 99)?;
            validate_range(line_number, "Send", request.end_segment, 0, 99)?;
            // The paper lists one-based ranges, while the official sample data
            // uses zero-based values. Accept the union to support both inputs.
            validate_range(line_number, "DOW", request.day_of_week, 0, 7)?;
            validate_range(line_number, "TOD", request.time_of_day, 0, 1_440)?;
            let zero_based = (0..=6).contains(&request.day_of_week)
                && (0..=1_439).contains(&request.time_of_day);
            let one_based = (1..=7).contains(&request.day_of_week)
                && (1..=1_440).contains(&request.time_of_day);
            if !zero_based && !one_based {
                return Err(InputParseError::new(
                    line_number,
                    InputParseErrorKind::InvalidTravelTimeEncoding {
                        day_of_week: request.day_of_week,
                        time_of_day: request.time_of_day,
                    },
                ));
            }
        }
    }
    Ok(())
}

fn validate_range(
    line_number: usize,
    field: &'static str,
    value: i64,
    minimum: i64,
    maximum: i64,
) -> Result<(), InputParseError> {
    if (minimum..=maximum).contains(&value) {
        Ok(())
    } else {
        Err(InputParseError::new(
            line_number,
            InputParseErrorKind::OutOfRange {
                field,
                value,
                minimum,
                maximum,
            },
        ))
    }
}

fn parse_integer(
    line_number: usize,
    value: &str,
    field: &'static str,
) -> Result<i64, InputParseError> {
    value.parse::<i64>().map_err(|_| {
        InputParseError::new(
            line_number,
            InputParseErrorKind::InvalidInteger {
                field,
                value: value.to_owned(),
            },
        )
    })
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Input records and parsing for the Linear Road benchmark.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

use std::error::Error;
use std::fmt;
use std::io::{self, BufRead};

mod history;
mod output;
mod parser;
mod processor;
mod runner;

pub use history::{
    HistoricalSegmentStats, HistoryLoadError, SegmentHistoryStore, TollHistoryStore,
};
pub use output::{OutputKind, OutputRecord};
pub use parser::parse_line;
pub use processor::{LinearRoadProcessor, ProcessError};
pub use runner::{
    LinearRoadRunConfig, LinearRoadRunError, LinearRoadRunReport, run_file,
    run_file_through_local_runtime, run_reader,
};

const INPUT_FIELD_COUNT: usize = 15;

/// One typed record from the official 15-column Linear Road input format.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InputRecord {
    /// A vehicle position report.
    Position(PositionReport),
    /// A request for a vehicle's current account balance.
    AccountBalance(AccountBalanceRequest),
    /// A request for a vehicle's toll total on a past day and expressway.
    DailyExpenditure(DailyExpenditureRequest),
    /// A request for a future travel time and toll estimate.
    TravelTime(TravelTimeRequest),
}

/// Position information emitted by a vehicle.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PositionReport {
    /// Input timestamp in seconds from the start of the run.
    pub time: i64,
    /// Vehicle identifier.
    pub vehicle_id: i64,
    /// Vehicle speed in miles per hour.
    pub speed_mph: i64,
    /// Expressway identifier.
    pub expressway: i64,
    /// Lane: 0 for entry, 1 through 3 for travel, and 4 for exit.
    pub lane: i64,
    /// Direction: 0 eastbound or 1 westbound.
    pub direction: i64,
    /// Mile-long segment identifier. The official three-hour sample has one
    /// exit-lane sentinel row with `segment = -1` and `position_feet = -6`.
    pub segment: i64,
    /// Position in feet from the west end of the expressway. See
    /// [`PositionReport::segment`] for the official exit-lane sentinel.
    pub position_feet: i64,
}

/// Historical account balance query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AccountBalanceRequest {
    /// Request timestamp in seconds from the start of the run.
    pub time: i64,
    /// Vehicle identifier.
    pub vehicle_id: i64,
    /// Query identifier.
    pub query_id: i64,
}

/// Historical daily expenditure query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DailyExpenditureRequest {
    /// Request timestamp in seconds from the start of the run.
    pub time: i64,
    /// Vehicle identifier.
    pub vehicle_id: i64,
    /// Expressway identifier.
    pub expressway: i64,
    /// Query identifier.
    pub query_id: i64,
    /// Day offset, where 1 is yesterday and 69 is ten weeks ago.
    pub day: i64,
}

/// Historical travel time estimation query.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TravelTimeRequest {
    /// Request timestamp in seconds from the start of the run.
    pub time: i64,
    /// Vehicle identifier.
    pub vehicle_id: i64,
    /// Expressway identifier.
    pub expressway: i64,
    /// Query identifier.
    pub query_id: i64,
    /// First segment of the requested journey.
    pub start_segment: i64,
    /// Last segment of the requested journey.
    pub end_segment: i64,
    /// Day of week for the requested journey. The paper uses 1 through 7;
    /// official sample files also contain 0-based values.
    pub day_of_week: i64,
    /// Minute of day for the requested journey. The paper uses 1 through
    /// 1440; official sample files also contain 0-based values.
    pub time_of_day: i64,
}

/// An error found while parsing one Linear Road input row.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InputParseError {
    line_number: Option<usize>,
    kind: InputParseErrorKind,
}

impl InputParseError {
    fn new(line_number: usize, kind: InputParseErrorKind) -> Self {
        Self {
            line_number: Some(line_number),
            kind,
        }
    }

    fn invalid_line_number() -> Self {
        Self {
            line_number: None,
            kind: InputParseErrorKind::InvalidLineNumber,
        }
    }

    /// Returns the one-based line number of the invalid row, if available.
    pub fn line_number(&self) -> Option<usize> {
        self.line_number
    }

    /// Returns the parse failure details.
    pub fn kind(&self) -> &InputParseErrorKind {
        &self.kind
    }
}

impl fmt::Display for InputParseError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(line_number) = self.line_number {
            write!(formatter, "line {line_number}: {}", self.kind)
        } else {
            self.kind.fmt(formatter)
        }
    }
}

impl Error for InputParseError {}

/// The specific reason an input row could not be parsed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum InputParseErrorKind {
    /// The caller supplied zero instead of a one-based line number.
    InvalidLineNumber,
    /// The row did not contain the official 15 fields.
    WrongFieldCount {
        /// Number of comma-separated fields found in the row.
        actual: usize,
    },
    /// The row used an unknown input type.
    UnknownType {
        /// The unrecognized type value.
        value: String,
    },
    /// A required field did not contain a signed integer.
    InvalidInteger {
        /// Name of the required field.
        field: &'static str,
        /// The unparseable field value.
        value: String,
    },
    /// A required integer is outside the field's Linear Road domain.
    OutOfRange {
        /// Name of the field with an invalid value.
        field: &'static str,
        /// The value found in the row.
        value: i64,
        /// Smallest accepted value, inclusive.
        minimum: i64,
        /// Largest accepted value, inclusive.
        maximum: i64,
    },
    /// DOW and TOD used values from different numbering conventions.
    InvalidTravelTimeEncoding {
        /// Day-of-week value found in the row.
        day_of_week: i64,
        /// Time-of-day value found in the row.
        time_of_day: i64,
    },
}

impl fmt::Display for InputParseErrorKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidLineNumber => write!(formatter, "line number must be one-based"),
            Self::WrongFieldCount { actual } => write!(
                formatter,
                "expected {INPUT_FIELD_COUNT} comma-separated fields, found {actual}"
            ),
            Self::UnknownType { value } => write!(formatter, "unknown record type {value:?}"),
            Self::InvalidInteger { field, value } => {
                write!(formatter, "field {field} is not an integer: {value:?}")
            }
            Self::OutOfRange {
                field,
                value,
                minimum,
                maximum,
            } => write!(
                formatter,
                "field {field} value {value} is outside {minimum}..={maximum}"
            ),
            Self::InvalidTravelTimeEncoding {
                day_of_week,
                time_of_day,
            } => write!(
                formatter,
                "DOW={day_of_week} and TOD={time_of_day} do not use the same numbering convention"
            ),
        }
    }
}

/// Reads Linear Road rows incrementally without loading the input file at once.
pub struct InputReader<R> {
    reader: R,
    line_buffer: String,
    line_number: usize,
    finished: bool,
}

impl<R> InputReader<R> {
    /// Wraps a buffered input source.
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            line_buffer: String::new(),
            line_number: 0,
            finished: false,
        }
    }

    /// Returns the number of lines read so far.
    pub fn lines_read(&self) -> usize {
        self.line_number
    }
}

impl<R: BufRead> Iterator for InputReader<R> {
    type Item = Result<InputRecord, InputReadError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }

        self.line_buffer.clear();
        match self.reader.read_line(&mut self.line_buffer) {
            Ok(0) => {
                self.finished = true;
                None
            }
            Ok(_) => {
                self.line_number += 1;
                Some(parse_line(self.line_number, &self.line_buffer).map_err(InputReadError::Parse))
            }
            Err(error) => {
                self.finished = true;
                Some(Err(InputReadError::Io {
                    line_number: self.line_number + 1,
                    error,
                }))
            }
        }
    }
}

/// A parse or I/O error returned by [`InputReader`].
#[derive(Debug)]
pub enum InputReadError {
    /// A syntactically invalid input row.
    Parse(InputParseError),
    /// An I/O failure while reading an input row.
    Io {
        /// One-based line number being read when the failure occurred.
        line_number: usize,
        /// The underlying input error.
        error: io::Error,
    },
}

impl fmt::Display for InputReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse(error) => error.fmt(formatter),
            Self::Io { line_number, error } => {
                write!(
                    formatter,
                    "line {line_number}: failed to read input: {error}"
                )
            }
        }
    }
}

impl Error for InputReadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Parse(error) => Some(error),
            Self::Io { error, .. } => Some(error),
        }
    }
}

#[cfg(test)]
mod tests {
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
}

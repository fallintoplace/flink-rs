// SPDX-License-Identifier: MIT OR Apache-2.0
//! Readers for the two historical relations used by Linear Road.

use std::collections::{HashMap, HashSet};
use std::error::Error;
use std::fmt;
use std::io::{self, BufRead};

const DAYS: i64 = 69;
const MINUTES_PER_DAY: i64 = 1_440;
const SEGMENTS: i64 = 100;
const DIRECTIONS: i64 = 2;
const COMPLETE_HISTORY_ROWS: usize = (DAYS * MINUTES_PER_DAY * DIRECTIONS * SEGMENTS) as usize;

/// An error encountered while loading a Linear Road history relation.
#[derive(Debug)]
pub enum HistoryLoadError {
    /// An I/O error occurred while reading a history file.
    Io {
        /// One-based line number being read when the error occurred.
        line_number: usize,
        /// The underlying error.
        error: io::Error,
    },
    /// A row in the history file was malformed or outside its supported domain.
    InvalidRow {
        /// One-based row number, if the problem belongs to one row.
        line_number: Option<usize>,
        /// Description of the malformed value or row.
        reason: String,
    },
}

impl fmt::Display for HistoryLoadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io { line_number, error } => {
                write!(
                    formatter,
                    "line {line_number}: failed to read history: {error}"
                )
            }
            Self::InvalidRow {
                line_number: Some(line_number),
                reason,
            } => write!(
                formatter,
                "line {line_number}: invalid history row: {reason}"
            ),
            Self::InvalidRow {
                line_number: None,
                reason,
            } => write!(formatter, "invalid history data: {reason}"),
        }
    }
}

impl Error for HistoryLoadError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io { error, .. } => Some(error),
            Self::InvalidRow { .. } => None,
        }
    }
}

/// One historical speed, vehicle-count, and toll summary for a road segment.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HistoricalSegmentStats {
    /// Latest average velocity in miles per hour.
    pub lav: i64,
    /// Number of vehicles in the segment.
    pub vehicle_count: i64,
    /// Toll for the segment.
    pub toll: i64,
}

#[derive(Clone, Copy, Debug)]
struct SegmentHistoryRow {
    index: u32,
    lav: u8,
    vehicle_count: u16,
    toll: u32,
}

/// Historical toll totals loaded from the official `TollHistory` CSV relation.
#[derive(Clone, Debug, Default)]
pub struct TollHistoryStore {
    rows: Vec<TollHistoryRow>,
}

#[derive(Clone, Copy, Debug)]
struct TollHistoryRow {
    vehicle_id: u32,
    day: u8,
    expressway: u8,
    toll: u32,
}

impl TollHistoryStore {
    /// Reads `VID,Day,XWay,Tolls` rows from the official history file.
    pub fn from_reader<R: BufRead>(mut reader: R) -> Result<Self, HistoryLoadError> {
        let mut rows = Vec::new();
        let mut line_number = 0;
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => line_number += 1,
                Err(error) => {
                    return Err(HistoryLoadError::Io {
                        line_number: line_number + 1,
                        error,
                    });
                }
            }

            let fields = split_fields::<4>(line.trim_end_matches(['\n', '\r']), line_number)?;
            let vehicle_id = parse_integer(fields[0], "VID", line_number)?;
            let day = parse_integer(fields[1], "Day", line_number)?;
            let expressway = parse_integer(fields[2], "XWay", line_number)?;
            let toll = parse_integer(fields[3], "Tolls", line_number)?;
            check_range(vehicle_id, "VID", 0, i32::MAX as i64, line_number)?;
            check_range(day, "Day", 1, DAYS, line_number)?;
            check_range(expressway, "XWay", 0, 9, line_number)?;
            check_range(toll, "Tolls", 0, i32::MAX as i64, line_number)?;
            rows.push(TollHistoryRow {
                vehicle_id: vehicle_id as u32,
                day: day as u8,
                expressway: expressway as u8,
                toll: toll as u32,
            });
        }

        rows.sort_unstable_by_key(|row| (row.vehicle_id, row.day, row.expressway));
        if rows
            .windows(2)
            .any(|pair| toll_key(pair[0]) == toll_key(pair[1]))
        {
            return Err(HistoryLoadError::InvalidRow {
                line_number: None,
                reason: "TollHistory contains a duplicate (VID, Day, XWay) key".to_owned(),
            });
        }
        Ok(Self { rows })
    }

    /// Looks up the toll history for a vehicle, day, and expressway.
    pub fn toll_for(&self, vehicle_id: i64, day: i64, expressway: i64) -> Option<i64> {
        let vehicle_id = u32::try_from(vehicle_id).ok()?;
        let day = u8::try_from(day).ok()?;
        let expressway = u8::try_from(expressway).ok()?;
        let key = (vehicle_id, day, expressway);
        let index = self
            .rows
            .binary_search_by_key(&key, |row| toll_key(*row))
            .ok()?;
        Some(i64::from(self.rows[index].toll))
    }

    /// Returns the number of loaded toll-history rows.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// Returns whether this store contains no rows.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

/// Historical segment statistics loaded from the official `SegmentHistory` CSV relation.
#[derive(Clone, Debug, Default)]
pub struct SegmentHistoryStore {
    rows_by_expressway: HashMap<u8, Vec<SegmentHistoryRow>>,
    complete_expressways: HashSet<u8>,
    row_count: usize,
}

impl SegmentHistoryStore {
    /// Reads `Day,Min,XWay,Dir,Seg,Lav,Cnt,Toll` rows from an official history file.
    pub fn from_reader<R: BufRead>(mut reader: R) -> Result<Self, HistoryLoadError> {
        let mut rows_by_expressway: HashMap<u8, Vec<SegmentHistoryRow>> = HashMap::new();
        let mut line_number = 0;
        let mut line = String::new();
        loop {
            line.clear();
            match reader.read_line(&mut line) {
                Ok(0) => break,
                Ok(_) => line_number += 1,
                Err(error) => {
                    return Err(HistoryLoadError::Io {
                        line_number: line_number + 1,
                        error,
                    });
                }
            }

            let fields = split_fields::<8>(line.trim_end_matches(['\n', '\r']), line_number)?;
            let day = parse_integer(fields[0], "Day", line_number)?;
            let minute = parse_integer(fields[1], "Min", line_number)?;
            let expressway = parse_integer(fields[2], "XWay", line_number)?;
            let direction = parse_integer(fields[3], "Dir", line_number)?;
            let segment = parse_integer(fields[4], "Seg", line_number)?;
            let lav = parse_integer(fields[5], "Lav", line_number)?;
            let vehicle_count = parse_integer(fields[6], "Cnt", line_number)?;
            let toll = parse_integer(fields[7], "Toll", line_number)?;
            check_range(day, "Day", 1, DAYS, line_number)?;
            check_range(minute, "Min", 1, MINUTES_PER_DAY, line_number)?;
            check_range(expressway, "XWay", 0, 9, line_number)?;
            check_range(direction, "Dir", 0, 1, line_number)?;
            check_range(segment, "Seg", 0, SEGMENTS - 1, line_number)?;
            check_range(lav, "Lav", 0, 100, line_number)?;
            check_range(vehicle_count, "Cnt", 0, u16::MAX as i64, line_number)?;
            check_range(toll, "Toll", 0, u32::MAX as i64, line_number)?;
            let index = segment_history_index(day, minute, direction, segment)
                .expect("validated segment history key");
            rows_by_expressway
                .entry(expressway as u8)
                .or_default()
                .push(SegmentHistoryRow {
                    index,
                    lav: lav as u8,
                    vehicle_count: vehicle_count as u16,
                    toll: toll as u32,
                });
        }

        let mut row_count = 0;
        let mut complete_expressways = HashSet::new();
        for (expressway, rows) in &mut rows_by_expressway {
            rows.sort_unstable_by_key(|row| row.index);
            if rows.windows(2).any(|pair| pair[0].index == pair[1].index) {
                return Err(HistoryLoadError::InvalidRow {
                    line_number: None,
                    reason: format!(
                        "SegmentHistory contains a duplicate (Day, Min, XWay, Dir, Seg) key for expressway {expressway}"
                    ),
                });
            }
            if rows.len() == COMPLETE_HISTORY_ROWS {
                // Every valid history index is unique and in range, so a full
                // table sorted by index can use the index as its vector slot.
                complete_expressways.insert(*expressway);
            }
            row_count += rows.len();
        }
        Ok(Self {
            rows_by_expressway,
            complete_expressways,
            row_count,
        })
    }

    /// Looks up a historical summary by day, minute, expressway, direction, and segment.
    pub fn stats_for(
        &self,
        day: i64,
        minute: i64,
        expressway: i64,
        direction: i64,
        segment: i64,
    ) -> Option<HistoricalSegmentStats> {
        let expressway = u8::try_from(expressway).ok()?;
        let index = segment_history_index(day, minute, direction, segment)?;
        let rows = self.rows_by_expressway.get(&expressway)?;
        let row_index =
            history_row_index(rows, index, self.complete_expressways.contains(&expressway))?;
        let row = rows[row_index];
        Some(HistoricalSegmentStats {
            lav: i64::from(row.lav),
            vehicle_count: i64::from(row.vehicle_count),
            toll: i64::from(row.toll),
        })
    }

    /// Averages segment statistics across the available 10-week history for
    /// one weekday and minute of day.
    ///
    /// `current_day_of_week` and `target_day_of_week` use zero-based weekday
    /// numbering. Historical day 1 is yesterday, so the matching weekday is
    /// selected relative to the current simulation day.
    pub fn average_stats_for_weekday(
        &self,
        current_day_of_week: i64,
        target_day_of_week: i64,
        minute: i64,
        expressway: i64,
        direction: i64,
        segment: i64,
    ) -> Option<HistoricalSegmentStats> {
        if !(0..=6).contains(&current_day_of_week)
            || !(0..=6).contains(&target_day_of_week)
            || !(1..=MINUTES_PER_DAY).contains(&minute)
        {
            return None;
        }

        let mut count = 0_i128;
        let (mut lav_sum, mut vehicle_count_sum, mut toll_sum) = (0_i128, 0_i128, 0_i128);
        for day in 1..=DAYS {
            if (current_day_of_week - day).rem_euclid(7) != target_day_of_week {
                continue;
            }
            let Some(stats) = self.stats_for(day, minute, expressway, direction, segment) else {
                continue;
            };
            count += 1;
            lav_sum += i128::from(stats.lav);
            vehicle_count_sum += i128::from(stats.vehicle_count);
            toll_sum += i128::from(stats.toll);
        }
        if count == 0 {
            return None;
        }
        Some(HistoricalSegmentStats {
            lav: (lav_sum / count) as i64,
            vehicle_count: (vehicle_count_sum / count) as i64,
            toll: (toll_sum / count) as i64,
        })
    }

    /// Returns the number of loaded segment-history rows.
    pub fn len(&self) -> usize {
        self.row_count
    }

    /// Returns whether this store contains no rows.
    pub fn is_empty(&self) -> bool {
        self.row_count == 0
    }
}

fn history_row_index(rows: &[SegmentHistoryRow], index: u32, complete: bool) -> Option<usize> {
    if complete {
        let row_index = usize::try_from(index).ok()?;
        return rows
            .get(row_index)
            .is_some_and(|row| row.index == index)
            .then_some(row_index);
    }
    rows.binary_search_by_key(&index, |row| row.index).ok()
}

fn toll_key(row: TollHistoryRow) -> (u32, u8, u8) {
    (row.vehicle_id, row.day, row.expressway)
}

fn segment_history_index(day: i64, minute: i64, direction: i64, segment: i64) -> Option<u32> {
    if !(1..=DAYS).contains(&day)
        || !(1..=MINUTES_PER_DAY).contains(&minute)
        || !(0..DIRECTIONS).contains(&direction)
        || !(0..SEGMENTS).contains(&segment)
    {
        return None;
    }
    let index =
        (((day - 1) * MINUTES_PER_DAY + minute - 1) * DIRECTIONS + direction) * SEGMENTS + segment;
    u32::try_from(index).ok()
}

fn split_fields<const N: usize>(
    line: &str,
    line_number: usize,
) -> Result<[&str; N], HistoryLoadError> {
    let mut fields = [""; N];
    let mut actual = 0;
    for field in line.split(',') {
        if actual < N {
            fields[actual] = field.trim();
        }
        actual += 1;
    }
    if actual != N {
        return Err(invalid_row(
            line_number,
            format!("expected {N} comma-separated fields, found {actual}"),
        ));
    }
    Ok(fields)
}

fn parse_integer(
    value: &str,
    field: &'static str,
    line_number: usize,
) -> Result<i64, HistoryLoadError> {
    value.parse::<i64>().map_err(|_| {
        invalid_row(
            line_number,
            format!("field {field} is not an integer: {value:?}"),
        )
    })
}

fn check_range(
    value: i64,
    field: &'static str,
    minimum: i64,
    maximum: i64,
    line_number: usize,
) -> Result<(), HistoryLoadError> {
    if (minimum..=maximum).contains(&value) {
        Ok(())
    } else {
        Err(invalid_row(
            line_number,
            format!("field {field} value {value} is outside {minimum}..={maximum}"),
        ))
    }
}

fn invalid_row(line_number: usize, reason: String) -> HistoryLoadError {
    HistoryLoadError::InvalidRow {
        line_number: Some(line_number),
        reason,
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use super::{HistoryLoadError, SegmentHistoryStore, TollHistoryStore};

    #[test]
    fn loads_unsorted_toll_history_and_finds_exact_keys() {
        let rows = "2,69,1,42\n1,1,0,8\n2,69,0,17\n";
        let history = TollHistoryStore::from_reader(Cursor::new(rows)).unwrap();

        assert_eq!(history.len(), 3);
        assert_eq!(history.toll_for(1, 1, 0), Some(8));
        assert_eq!(history.toll_for(2, 69, 0), Some(17));
        assert_eq!(history.toll_for(2, 69, 1), Some(42));
        assert_eq!(history.toll_for(2, 68, 1), None);
        assert_eq!(history.toll_for(-1, 69, 1), None);
    }

    #[test]
    fn rejects_duplicate_toll_history_keys() {
        let error = TollHistoryStore::from_reader(Cursor::new("4,3,1,5\n4,3,1,6\n")).unwrap_err();
        assert!(matches!(
            error,
            HistoryLoadError::InvalidRow {
                line_number: None,
                ..
            }
        ));
    }

    #[test]
    fn rejects_malformed_and_out_of_range_toll_history_rows() {
        let malformed = TollHistoryStore::from_reader(Cursor::new("1,2,3\n")).unwrap_err();
        assert!(matches!(
            malformed,
            HistoryLoadError::InvalidRow {
                line_number: Some(1),
                ..
            }
        ));
        let invalid_day = TollHistoryStore::from_reader(Cursor::new("1,70,3,4\n")).unwrap_err();
        assert!(invalid_day.to_string().contains("field Day value 70"));
    }

    #[test]
    fn loads_and_looks_up_segment_history_by_all_key_columns() {
        let rows = concat!(
            "69,1440,1,1,99,40,51,2\n",
            "1,1,0,0,0,99,149,19602\n",
            "1,1,0,1,0,38,60,200\n",
        );
        let history = SegmentHistoryStore::from_reader(Cursor::new(rows)).unwrap();

        assert_eq!(history.len(), 3);
        assert_eq!(
            history.stats_for(1, 1, 0, 0, 0),
            Some(super::HistoricalSegmentStats {
                lav: 99,
                vehicle_count: 149,
                toll: 19_602,
            })
        );
        assert_eq!(
            history.stats_for(69, 1440, 1, 1, 99),
            Some(super::HistoricalSegmentStats {
                lav: 40,
                vehicle_count: 51,
                toll: 2,
            })
        );
        assert_eq!(history.stats_for(70, 1, 0, 0, 0), None);
        assert_eq!(history.stats_for(1, 1, 0, 0, 1), None);
    }

    #[test]
    fn rejects_duplicate_segment_history_keys_and_bad_domains() {
        let duplicate =
            SegmentHistoryStore::from_reader(Cursor::new("1,1,0,0,0,1,2,3\n1,1,0,0,0,4,5,6\n"))
                .unwrap_err();
        assert!(duplicate.to_string().contains("duplicate"));

        let invalid_lav =
            SegmentHistoryStore::from_reader(Cursor::new("1,1,0,0,0,101,2,3\n")).unwrap_err();
        assert!(invalid_lav.to_string().contains("field Lav value 101"));
    }

    #[test]
    fn uses_direct_indices_for_complete_history_and_binary_search_for_sparse_history() {
        let rows =
            SegmentHistoryStore::from_reader(Cursor::new("1,1,0,0,0,1,2,3\n1,1,0,0,1,4,5,6\n"))
                .unwrap();
        let stored = rows.rows_by_expressway.get(&0).unwrap();

        assert_eq!(super::history_row_index(stored, 0, true), Some(0));
        assert_eq!(super::history_row_index(stored, 1, true), Some(1));
        assert_eq!(super::history_row_index(stored, 1, false), Some(1));
        assert_eq!(super::history_row_index(stored, 2, true), None);
    }

    #[test]
    fn averages_all_matching_weekdays_for_the_requested_minute() {
        let rows = concat!(
            "7,12,0,0,4,60,80,20\n",
            "14,12,0,0,4,40,100,40\n",
            "8,12,0,0,4,99,999,99\n",
        );
        let history = SegmentHistoryStore::from_reader(Cursor::new(rows)).unwrap();

        assert_eq!(
            history.average_stats_for_weekday(0, 0, 12, 0, 0, 4),
            Some(super::HistoricalSegmentStats {
                lav: 50,
                vehicle_count: 90,
                toll: 30,
            })
        );
        assert_eq!(history.average_stats_for_weekday(0, 1, 12, 0, 0, 4), None);
    }
}

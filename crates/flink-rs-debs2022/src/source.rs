// SPDX-License-Identifier: MIT OR Apache-2.0
//! Streaming reader for the official DEBS 2022 CSV export.

use std::fs::File;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use csv::{Reader, ReaderBuilder, StringRecord};
use flink_rs_streaming::{
    PollingSource, PollingSourcePoll, StreamElement, StreamRecord, Watermark,
};

use crate::DebsConfig;
use crate::model::MarketEvent;

const CEST_OFFSET_MS: i64 = 2 * 60 * 60 * 1_000;

#[derive(Default)]
pub(crate) struct SourceCounters {
    pub(crate) input_rows: AtomicU64,
    pub(crate) priced_events: AtomicU64,
}

#[derive(Clone, Copy)]
struct ColumnIndexes {
    symbol: usize,
    date: usize,
    time: usize,
    last: usize,
}

impl ColumnIndexes {
    fn from_headers(headers: &StringRecord) -> Result<Self, String> {
        let find = |required: &str| {
            headers
                .iter()
                .position(|name| name.trim() == required)
                .ok_or_else(|| format!("DEBS CSV is missing the {required:?} column"))
        };
        Ok(Self {
            symbol: find("ID")?,
            date: find("Date")?,
            time: find("Time")?,
            last: find("Last")?,
        })
    }
}

pub(crate) struct DebsCsvSource {
    input_files: Vec<PathBuf>,
    max_input_rows: Option<u64>,
    counters: Arc<SourceCounters>,
    next_file: usize,
    current_path: Option<PathBuf>,
    reader: Option<Reader<File>>,
    columns: Option<ColumnIndexes>,
    record: StringRecord,
    rows_read: u64,
    sequence: u64,
    sent_final_watermark: bool,
}

impl DebsCsvSource {
    pub(crate) fn new(config: &DebsConfig, counters: Arc<SourceCounters>) -> Self {
        Self {
            input_files: config.input_files.clone(),
            max_input_rows: config.max_input_rows,
            counters,
            next_file: 0,
            current_path: None,
            reader: None,
            columns: None,
            record: StringRecord::new(),
            rows_read: 0,
            sequence: 0,
            sent_final_watermark: false,
        }
    }

    fn open_next_file(&mut self) -> Result<bool, String> {
        let Some(path) = self.input_files.get(self.next_file).cloned() else {
            return Ok(false);
        };
        self.next_file += 1;

        let mut reader = ReaderBuilder::new()
            .comment(Some(b'#'))
            .flexible(true)
            .from_path(&path)
            .map_err(|error| format!("cannot open DEBS CSV {}: {error}", path.display()))?;
        let headers = reader
            .headers()
            .map_err(|error| format!("cannot read DEBS CSV header {}: {error}", path.display()))?
            .clone();
        self.columns = Some(ColumnIndexes::from_headers(&headers)?);
        self.current_path = Some(path);
        self.reader = Some(reader);
        Ok(true)
    }

    fn final_watermark_or_finish(&mut self) -> PollingSourcePoll<MarketEvent> {
        if self.sent_final_watermark {
            PollingSourcePoll::Finished
        } else {
            self.sent_final_watermark = true;
            PollingSourcePoll::Event(StreamElement::Watermark(Watermark::MAX))
        }
    }
}

impl PollingSource<MarketEvent> for DebsCsvSource {
    fn open(&mut self) -> Result<(), String> {
        self.open_next_file()?;
        Ok(())
    }

    fn poll_next(
        &mut self,
        _max_wait: Option<std::time::Duration>,
    ) -> Result<PollingSourcePoll<MarketEvent>, String> {
        loop {
            if self
                .max_input_rows
                .is_some_and(|max_rows| self.rows_read >= max_rows)
            {
                return Ok(self.final_watermark_or_finish());
            }

            if self.reader.is_none() && !self.open_next_file()? {
                return Ok(self.final_watermark_or_finish());
            }

            let path = self
                .current_path
                .as_ref()
                .expect("an open DEBS reader has a path")
                .clone();
            let has_record = self
                .reader
                .as_mut()
                .expect("an open DEBS reader exists")
                .read_record(&mut self.record)
                .map_err(|error| format!("failed reading DEBS CSV {}: {error}", path.display()))?;
            if !has_record {
                self.reader = None;
                self.columns = None;
                self.current_path = None;
                continue;
            }

            let sequence = self.sequence;
            self.sequence = self
                .sequence
                .checked_add(1)
                .ok_or_else(|| "DEBS input row sequence exceeds u64".to_owned())?;
            self.rows_read = self
                .rows_read
                .checked_add(1)
                .ok_or_else(|| "DEBS input row count exceeds u64".to_owned())?;
            self.counters.input_rows.fetch_add(1, Ordering::Relaxed);

            let columns = self
                .columns
                .expect("an open DEBS reader has column indexes");
            let Some(event) = parse_event(&self.record, columns, sequence)? else {
                continue;
            };
            self.counters.priced_events.fetch_add(1, Ordering::Relaxed);
            let timestamp_ms = event.timestamp_ms;
            return Ok(PollingSourcePoll::Event(StreamElement::Record(
                StreamRecord::with_timestamp(event, timestamp_ms),
            )));
        }
    }
}

fn parse_event(
    record: &StringRecord,
    columns: ColumnIndexes,
    sequence: u64,
) -> Result<Option<MarketEvent>, String> {
    let price_text = record.get(columns.last).unwrap_or_default().trim();
    if price_text.is_empty() {
        return Ok(None);
    }

    let symbol = field(record, columns.symbol, "ID")?.trim();
    if symbol.is_empty() {
        return Err("DEBS trade-price row has an empty symbol".to_owned());
    }
    let date = field(record, columns.date, "Date")?.trim();
    let time = field(record, columns.time, "Time")?.trim();
    let price = price_text
        .parse::<f64>()
        .map_err(|error| format!("invalid DEBS trade price {price_text:?}: {error}"))?;
    if !price.is_finite() {
        return Err(format!(
            "invalid non-finite DEBS trade price {price_text:?}"
        ));
    }

    let (timestamp_ms, submillisecond_tick) = timestamp_components(date, time)?;
    Ok(Some(MarketEvent {
        symbol: symbol.to_owned(),
        timestamp_ms,
        submillisecond_tick,
        price,
        sequence,
    }))
}

fn field<'a>(record: &'a StringRecord, index: usize, name: &str) -> Result<&'a str, String> {
    record
        .get(index)
        .ok_or_else(|| format!("DEBS record has no {name:?} field"))
}

fn timestamp_components(date: &str, time: &str) -> Result<(i64, u8), String> {
    let mut date_parts = date.split('-');
    let day = parse_component(date_parts.next(), "day", date)?;
    let month = parse_component(date_parts.next(), "month", date)?;
    let year = parse_component(date_parts.next(), "year", date)?;
    if date_parts.next().is_some() {
        return Err(format!("invalid DEBS date {date:?}"));
    }
    if !(1..=12).contains(&month) || !(1..=9_999).contains(&year) {
        return Err(format!("invalid DEBS date {date:?}"));
    }
    let days_in_month = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => unreachable!("month range was checked"),
    };
    if !(1..=days_in_month).contains(&day) {
        return Err(format!("invalid DEBS date {date:?}"));
    }

    let mut time_parts = time.split(':');
    let hour = parse_component(time_parts.next(), "hour", time)?;
    let minute = parse_component(time_parts.next(), "minute", time)?;
    let second_text = time_parts
        .next()
        .ok_or_else(|| format!("invalid DEBS time {time:?}"))?;
    if time_parts.next().is_some() || !(0..=23).contains(&hour) || !(0..=59).contains(&minute) {
        return Err(format!("invalid DEBS time {time:?}"));
    }
    let (second_text, fraction) = second_text
        .split_once('.')
        .map_or((second_text, None), |(seconds, fraction)| {
            (seconds, Some(fraction))
        });
    let second = second_text
        .parse::<i64>()
        .map_err(|error| format!("invalid DEBS time {time:?}: {error}"))?;
    if !(0..=59).contains(&second) {
        return Err(format!("invalid DEBS time {time:?}"));
    }
    let (milliseconds, submillisecond_tick) = parse_fractional_time(fraction, time)?;

    let days = days_from_civil(year, month, day);
    let local_timestamp_ms = days
        .checked_mul(86_400_000)
        .and_then(|day_ms| {
            day_ms.checked_add(((hour * 3_600 + minute * 60 + second) * 1_000) + milliseconds)
        })
        .ok_or_else(|| format!("DEBS timestamp is out of range: {date} {time}"))?;
    let timestamp_ms = local_timestamp_ms
        .checked_sub(CEST_OFFSET_MS)
        .ok_or_else(|| format!("DEBS CEST timestamp is out of range: {date} {time}"))?;
    Ok((timestamp_ms, submillisecond_tick))
}

fn parse_component(value: Option<&str>, label: &str, input: &str) -> Result<i64, String> {
    value
        .ok_or_else(|| format!("invalid DEBS {label} in {input:?}"))?
        .parse::<i64>()
        .map_err(|error| format!("invalid DEBS {label} in {input:?}: {error}"))
}

fn parse_fractional_time(fraction: Option<&str>, time: &str) -> Result<(i64, u8), String> {
    let Some(fraction) = fraction else {
        return Ok((0, 0));
    };
    if fraction.is_empty()
        || fraction.len() > 4
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return Err(format!("invalid DEBS fractional seconds in {time:?}"));
    }
    let mut padded = [b'0'; 4];
    padded[..fraction.len()].copy_from_slice(fraction.as_bytes());
    let milliseconds = std::str::from_utf8(&padded[..3])
        .expect("fractional time contains only ASCII digits")
        .parse::<i64>()
        .map_err(|error| format!("invalid DEBS fractional seconds in {time:?}: {error}"))?;
    let submillisecond_tick = padded[3] - b'0';
    if submillisecond_tick > 9 {
        return Err(format!("invalid DEBS fractional seconds in {time:?}"));
    }
    Ok((milliseconds, submillisecond_tick))
}

fn is_leap_year(year: i64) -> bool {
    year % 4 == 0 && (year % 100 != 0 || year % 400 == 0)
}

// Converts a validated civil date to days relative to 1970-01-01.
fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let shifted_month = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * shifted_month + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

#[cfg(test)]
mod tests {
    use csv::{ReaderBuilder, StringRecord};

    use super::{ColumnIndexes, parse_event, timestamp_components};

    #[test]
    fn parses_official_columns_and_skips_rows_without_a_last_trade_price() {
        let input = "# DEBS 2022 sample\n# source comment\nID,SecType,Date,Time,Last\nABC.FR,E,08-11-2021,01:01:07.000,12.345678,unused\nXYZ.NL,E,08-11-2021,01:01:09.564,\nMNO.ETR,E,08-11-2021,01:02:00.000\n";
        let mut reader = ReaderBuilder::new()
            .comment(Some(b'#'))
            .flexible(true)
            .from_reader(input.as_bytes());
        let columns = ColumnIndexes::from_headers(reader.headers().unwrap()).unwrap();
        let mut record = StringRecord::new();

        assert!(reader.read_record(&mut record).unwrap());
        let event = parse_event(&record, columns, 0).unwrap().unwrap();
        assert_eq!(event.symbol, "ABC.FR");
        assert_eq!(event.price, 12.345678);
        assert_eq!(event.sequence, 0);
        assert_eq!(event.submillisecond_tick, 0);

        assert!(reader.read_record(&mut record).unwrap());
        assert!(parse_event(&record, columns, 1).unwrap().is_none());

        assert!(reader.read_record(&mut record).unwrap());
        assert!(parse_event(&record, columns, 2).unwrap().is_none());
    }

    #[test]
    fn parses_fractional_seconds_and_aligns_dates() {
        let (start, start_submillisecond) =
            timestamp_components("08-11-2021", "00:00:00.0000").unwrap();
        let (later, later_submillisecond) =
            timestamp_components("08-11-2021", "00:05:00.1234").unwrap();
        let (next_day, _) = timestamp_components("09-11-2021", "00:00:00").unwrap();

        assert_eq!(later - start, 300_123);
        assert_eq!(start, 1_636_322_400_000);
        assert_eq!(start_submillisecond, 0);
        assert_eq!(later_submillisecond, 4);
        assert_eq!(next_day - start, 86_400_000);
    }

    #[test]
    fn validates_leap_days_and_rejects_invalid_dates_and_times() {
        assert!(timestamp_components("29-02-2020", "23:59:59.9999").is_ok());
        assert!(timestamp_components("29-02-2021", "00:00:00").is_err());
        assert!(timestamp_components("01-13-2021", "00:00:00").is_err());
        assert!(timestamp_components("01-11-2021", "24:00:00").is_err());
        assert!(timestamp_components("01-11-2021", "00:00:60").is_err());
        assert!(timestamp_components("01-11-2021", "00:00:00.00001").is_err());
    }
}

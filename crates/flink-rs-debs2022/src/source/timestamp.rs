// SPDX-License-Identifier: MIT OR Apache-2.0
//! DEBS trade timestamp parsing, validation, and civil-date conversion.

use super::CEST_OFFSET_MS;

pub(super) fn timestamp_components(date: &str, time: &str) -> Result<(i64, u8), String> {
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

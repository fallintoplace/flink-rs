// SPDX-License-Identifier: MIT OR Apache-2.0
//! Field extraction and validation for Linear Road history rows.

use super::HistoryLoadError;

pub(super) fn split_fields<const N: usize>(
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

pub(super) fn parse_integer(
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

pub(super) fn check_range(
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

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Shared tumbling and sliding-window assignment helpers.

use super::{MAX_WINDOW_NUM, TimeWindow, WindowError, window_start_with_offset};

pub(super) fn assign_tumbling_window(
    timestamp: i64,
    size: i64,
    base_offset: i64,
    stagger_offset: i64,
) -> Result<TimeWindow, WindowError> {
    let offset = normalized_tumbling_offset(base_offset, stagger_offset, size);
    let start = window_start_with_offset(timestamp, offset, size)?;
    let end = i64::try_from(i128::from(start) + i128::from(size))
        .map_err(|_| WindowError::ArithmeticOverflow)?;
    TimeWindow::new(start, end)
}

fn normalized_tumbling_offset(base_offset: i64, stagger_offset: i64, size: i64) -> i64 {
    if stagger_offset == 0 {
        base_offset.rem_euclid(size)
    } else {
        (i128::from(base_offset) + i128::from(stagger_offset)).rem_euclid(i128::from(size)) as i64
    }
}

pub(super) fn assign_sliding_windows(
    timestamp: i64,
    size: i64,
    slide: i64,
    offset: i64,
) -> Result<Vec<TimeWindow>, WindowError> {
    let mut windows = Vec::new();
    assign_sliding_windows_into(timestamp, size, slide, offset, &mut windows)?;
    Ok(windows)
}

pub(super) fn assign_sliding_windows_into(
    timestamp: i64,
    size: i64,
    slide: i64,
    offset: i64,
    windows: &mut Vec<TimeWindow>,
) -> Result<(), WindowError> {
    windows.clear();
    let result = (|| {
        let last_start = window_start_with_offset(timestamp, offset, slide)?;
        let lower_bound = i128::from(timestamp) - i128::from(size);
        let expected_count = ((size - 1) / slide + 1) as usize;
        windows.reserve(expected_count);
        let mut start = i128::from(last_start);

        while start > lower_bound {
            let start_i64 = i64::try_from(start).map_err(|_| WindowError::ArithmeticOverflow)?;
            let end_i64 = i64::try_from(start + i128::from(size))
                .map_err(|_| WindowError::ArithmeticOverflow)?;
            windows.push(TimeWindow::new(start_i64, end_i64)?);
            start -= i128::from(slide);
        }

        Ok(())
    })();
    if result.is_err() {
        windows.clear();
    }
    result
}

pub(super) fn validate_sliding_window(
    size: i64,
    slide: i64,
    offset: i64,
) -> Result<(), WindowError> {
    if size <= 0 {
        return Err(WindowError::InvalidSize { size });
    }
    if slide <= 0 {
        return Err(WindowError::InvalidSlide { slide });
    }
    validate_offset(offset, slide)?;

    let ratio = size / slide;
    if ratio > MAX_WINDOW_NUM {
        return Err(WindowError::TooManyWindows {
            ratio,
            max: MAX_WINDOW_NUM,
        });
    }

    Ok(())
}

pub(super) fn validate_size_and_offset(size: i64, offset: i64) -> Result<(), WindowError> {
    if size <= 0 {
        return Err(WindowError::InvalidSize { size });
    }
    validate_offset(offset, size)
}

fn validate_offset(offset: i64, interval: i64) -> Result<(), WindowError> {
    if i128::from(offset).abs() >= i128::from(interval) {
        return Err(WindowError::InvalidOffset { offset, interval });
    }
    Ok(())
}

pub(super) fn require_event_timestamp(timestamp: Option<i64>) -> Result<i64, WindowError> {
    match timestamp {
        Some(timestamp) if timestamp != i64::MIN => Ok(timestamp),
        Some(_) | None => Err(WindowError::MissingTimestamp),
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Rate-based scheduling and event-time offset helpers.

use std::time::Duration;

pub(super) fn event_offset(index: usize, load_target_hz: u64) -> Result<Duration, String> {
    let index = u64::try_from(index).map_err(|_| "YSB event index exceeds u64".to_owned())?;
    let nanoseconds = u128::from(index)
        .checked_mul(1_000_000_000)
        .ok_or_else(|| "YSB event schedule exceeds u64".to_owned())?
        / u128::from(load_target_hz);
    let nanoseconds =
        u64::try_from(nanoseconds).map_err(|_| "YSB event schedule exceeds u64".to_owned())?;
    Ok(Duration::from_nanos(nanoseconds))
}

pub(super) fn event_time_offset_ms(index: u64, load_target_hz: u64) -> Result<i64, String> {
    let milliseconds = u128::from(index)
        .checked_mul(1_000)
        .ok_or_else(|| "YSB event timestamp exceeds i64".to_owned())?
        / u128::from(load_target_hz);
    i64::try_from(milliseconds).map_err(|_| "YSB event timestamp exceeds i64".to_owned())
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Window identities and time-based assignment rules.

use std::error::Error;
use std::fmt;
use std::hash::Hash;

/// Maximum `size / slide` ratio accepted by Apache Flink's sliding assigner.
pub const MAX_WINDOW_NUM: i64 = 10_000_000;

/// Identity and result timestamp of a window kept by an operator.
///
/// Ordering makes window merges deterministic. Windows with equal identity
/// share accumulator, trigger state, and timers for one key.
pub trait Window: Clone + fmt::Debug + Eq + Hash + Ord + Send + Sync + 'static {
    /// Returns the timestamp attached to results emitted for this window.
    fn max_timestamp(&self) -> i64;

    /// Returns the default merge result, or `None` if these windows stay separate.
    ///
    /// Assigners can override this policy. The runtime only applies it when
    /// the assigner opts into merging.
    fn merge(&self, _other: &Self) -> Option<Self> {
        None
    }
}

/// A single window containing every record for a key, without a time boundary.
#[derive(Clone, Copy, Debug, Default, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct GlobalWindow;

impl GlobalWindow {
    /// Returns the global window identity.
    pub const fn new() -> Self {
        Self
    }

    /// Returns Flink's end-of-stream result timestamp.
    pub const fn max_timestamp(self) -> i64 {
        i64::MAX
    }
}

impl Window for GlobalWindow {
    fn max_timestamp(&self) -> i64 {
        GlobalWindow::max_timestamp(*self)
    }
}

/// A half-open time interval: `start <= timestamp < end`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TimeWindow {
    start: i64,
    end: i64,
}

impl Window for TimeWindow {
    fn max_timestamp(&self) -> i64 {
        TimeWindow::max_timestamp(*self)
    }

    fn merge(&self, other: &Self) -> Option<Self> {
        self.intersects(*other).then(|| self.cover(*other))
    }
}

impl TimeWindow {
    /// Creates a window with an inclusive start and exclusive end.
    pub fn new(start: i64, end: i64) -> Result<Self, WindowError> {
        if start >= end {
            return Err(WindowError::InvalidWindowBounds { start, end });
        }
        Ok(Self { start, end })
    }

    /// Returns the inclusive start timestamp.
    pub const fn start(self) -> i64 {
        self.start
    }

    /// Returns the exclusive end timestamp.
    pub const fn end(self) -> i64 {
        self.end
    }

    /// Returns the greatest timestamp included by this window.
    pub const fn max_timestamp(self) -> i64 {
        self.end - 1
    }

    /// Returns whether the timestamp belongs to this window.
    pub const fn contains(self, timestamp: i64) -> bool {
        self.start <= timestamp && timestamp < self.end
    }

    /// Returns whether the windows overlap or touch at a boundary.
    ///
    /// Apache Flink treats adjacent windows as intersecting for window merging.
    pub const fn intersects(self, other: Self) -> bool {
        self.start <= other.end && self.end >= other.start
    }

    /// Returns the smallest window covering both windows.
    pub const fn cover(self, other: Self) -> Self {
        Self {
            start: if self.start < other.start {
                self.start
            } else {
                other.start
            },
            end: if self.end > other.end {
                self.end
            } else {
                other.end
            },
        }
    }
}

/// Configuration or timestamp errors raised by window operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowError {
    /// A tumbling or sliding window has a non-positive size.
    InvalidSize {
        /// The attempted size in milliseconds.
        size: i64,
    },
    /// A sliding window has a non-positive slide interval.
    InvalidSlide {
        /// The attempted slide in milliseconds.
        slide: i64,
    },
    /// The absolute offset is greater than or equal to the alignment interval.
    InvalidOffset {
        /// The attempted offset in milliseconds.
        offset: i64,
        /// The size or slide used for alignment.
        interval: i64,
    },
    /// The sliding window fan-out ratio is above the supported limit.
    TooManyWindows {
        /// The integer `size / slide` ratio.
        ratio: i64,
        /// The maximum accepted ratio.
        max: i64,
    },
    /// The record has no timestamp, or uses Flink's reserved `i64::MIN` sentinel.
    MissingTimestamp,
    /// A window has an empty or reversed interval.
    InvalidWindowBounds {
        /// The attempted inclusive start timestamp.
        start: i64,
        /// The attempted exclusive end timestamp.
        end: i64,
    },
    /// A computed window boundary is outside the range of `i64` timestamps.
    ArithmeticOverflow,
}

impl fmt::Display for WindowError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSize { size } => {
                write!(formatter, "window size must be positive, got {size}")
            }
            Self::InvalidSlide { slide } => {
                write!(formatter, "window slide must be positive, got {slide}")
            }
            Self::InvalidOffset { offset, interval } => write!(
                formatter,
                "window offset must satisfy abs(offset) < interval; got offset {offset} and interval {interval}"
            ),
            Self::TooManyWindows { ratio, max } => write!(
                formatter,
                "sliding window size / slide ratio {ratio} exceeds the limit {max}"
            ),
            Self::MissingTimestamp => write!(
                formatter,
                "event-time window assignment requires a timestamp other than i64::MIN"
            ),
            Self::InvalidWindowBounds { start, end } => write!(
                formatter,
                "time window must have start < end; got [{start}, {end})"
            ),
            Self::ArithmeticOverflow => write!(formatter, "time window exceeds i64 bounds"),
        }
    }
}

impl Error for WindowError {}

/// Computes the aligned start of a window using Flink's offset semantics.
///
/// The interval must be positive. Negative timestamps use mathematical floor
/// alignment, matching Flink's `TimeWindow.getWindowStartWithOffset` behavior.
pub fn window_start_with_offset(
    timestamp: i64,
    offset: i64,
    interval: i64,
) -> Result<i64, WindowError> {
    if interval <= 0 {
        return Err(WindowError::InvalidSize { size: interval });
    }

    if let Some(delta) = timestamp.checked_sub(offset) {
        let remainder = delta.rem_euclid(interval);
        if let Some(start) = timestamp.checked_sub(remainder) {
            return Ok(start);
        }
    }

    let interval = i128::from(interval);
    let timestamp_wide = i128::from(timestamp);
    let delta = timestamp_wide - i128::from(offset);
    let remainder = delta.rem_euclid(interval);
    i64::try_from(timestamp_wide - remainder).map_err(|_| WindowError::ArithmeticOverflow)
}

/// A policy for shifting tumbling windows by a runtime offset.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum WindowStagger {
    /// Aligns windows to the configured global offset.
    Aligned,
    /// Chooses one uniform offset in `[0, size)` for the first input record.
    Random,
    /// Uses the current processing-time position within a window as the offset.
    Natural,
}

impl WindowStagger {
    fn offset(self, size: i64, current_processing_time: i64, random_sample: u64) -> i64 {
        match self {
            Self::Aligned => 0,
            Self::Random => ((u128::from(random_sample) * size as u128) >> u64::BITS) as i64,
            Self::Natural => current_processing_time.rem_euclid(size),
        }
    }
}

/// Assigns each event-time timestamp to one fixed-size window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TumblingEventTimeWindows {
    size: i64,
    offset: i64,
}

impl TumblingEventTimeWindows {
    /// Creates an assigner with a window size and millisecond offset.
    pub fn new(size: i64, offset: i64) -> Result<Self, WindowError> {
        validate_size_and_offset(size, offset)?;
        Ok(Self { size, offset })
    }

    /// Returns the window size in milliseconds.
    pub const fn size(self) -> i64 {
        self.size
    }

    /// Returns the alignment offset in milliseconds.
    pub const fn offset(self) -> i64 {
        self.offset
    }

    /// Assigns a timestamp to its single tumbling window.
    pub fn assign_window(self, timestamp: Option<i64>) -> Result<TimeWindow, WindowError> {
        self.assign_window_with_stagger_offset(timestamp, 0)
    }

    /// Assigns a timestamp using a Flink-compatible staggering policy.
    ///
    /// Pass the processing time in milliseconds sampled when the operator
    /// receives its first record. `random_sample` supplies the random policy's
    /// 64-bit sample and is ignored by the aligned and natural policies.
    pub fn assign_window_with_stagger(
        self,
        timestamp: Option<i64>,
        stagger: WindowStagger,
        current_processing_time: i64,
        random_sample: u64,
    ) -> Result<TimeWindow, WindowError> {
        let stagger_offset = stagger.offset(self.size, current_processing_time, random_sample);
        self.assign_window_with_stagger_offset(timestamp, stagger_offset)
    }

    fn assign_window_with_stagger_offset(
        self,
        timestamp: Option<i64>,
        stagger_offset: i64,
    ) -> Result<TimeWindow, WindowError> {
        let timestamp = require_event_timestamp(timestamp)?;
        assign_tumbling_window(timestamp, self.size, self.offset, stagger_offset)
    }
}

/// Assigns processing-time timestamps to fixed-size tumbling windows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TumblingProcessingTimeWindows {
    size: i64,
    offset: i64,
}

impl TumblingProcessingTimeWindows {
    /// Creates an assigner with a window size and millisecond offset.
    pub fn new(size: i64, offset: i64) -> Result<Self, WindowError> {
        validate_size_and_offset(size, offset)?;
        Ok(Self { size, offset })
    }

    /// Returns the window size in milliseconds.
    pub const fn size(self) -> i64 {
        self.size
    }

    /// Returns the alignment offset in milliseconds.
    pub const fn offset(self) -> i64 {
        self.offset
    }

    /// Assigns the current processing time to its tumbling window.
    pub fn assign_window(self, current_processing_time: i64) -> Result<TimeWindow, WindowError> {
        assign_tumbling_window(current_processing_time, self.size, self.offset, 0)
    }

    /// Assigns processing time using a Flink-compatible tumbling-window stagger.
    pub fn assign_window_with_stagger(
        self,
        current_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
    ) -> Result<TimeWindow, WindowError> {
        self.assign_window_with_stagger_at(
            current_processing_time,
            current_processing_time,
            stagger,
            random_sample,
        )
    }

    /// Assigns processing time using a stagger chosen from an earlier clock sample.
    pub fn assign_window_with_stagger_at(
        self,
        current_processing_time: i64,
        stagger_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
    ) -> Result<TimeWindow, WindowError> {
        let stagger_offset = stagger.offset(self.size, stagger_processing_time, random_sample);
        assign_tumbling_window(
            current_processing_time,
            self.size,
            self.offset,
            stagger_offset,
        )
    }
}

/// Assigns each event-time timestamp to every overlapping fixed-size window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlidingEventTimeWindows {
    size: i64,
    slide: i64,
    offset: i64,
}

impl SlidingEventTimeWindows {
    /// Creates an assigner with a size, slide, and millisecond offset.
    pub fn new(size: i64, slide: i64, offset: i64) -> Result<Self, WindowError> {
        validate_sliding_window(size, slide, offset)?;
        Ok(Self {
            size,
            slide,
            offset,
        })
    }

    /// Returns the window size in milliseconds.
    pub const fn size(self) -> i64 {
        self.size
    }

    /// Returns the slide interval in milliseconds.
    pub const fn slide(self) -> i64 {
        self.slide
    }

    /// Returns the alignment offset in milliseconds.
    pub const fn offset(self) -> i64 {
        self.offset
    }

    /// Assigns a timestamp to every sliding window that contains it.
    pub fn assign_windows(self, timestamp: Option<i64>) -> Result<Vec<TimeWindow>, WindowError> {
        let timestamp = require_event_timestamp(timestamp)?;
        assign_sliding_windows(timestamp, self.size, self.slide, self.offset)
    }
}

/// Assigns processing-time timestamps to every overlapping sliding window.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlidingProcessingTimeWindows {
    size: i64,
    slide: i64,
    offset: i64,
}

impl SlidingProcessingTimeWindows {
    /// Creates an assigner with a size, slide, and millisecond offset.
    pub fn new(size: i64, slide: i64, offset: i64) -> Result<Self, WindowError> {
        validate_sliding_window(size, slide, offset)?;
        Ok(Self {
            size,
            slide,
            offset,
        })
    }

    /// Returns the window size in milliseconds.
    pub const fn size(self) -> i64 {
        self.size
    }

    /// Returns the slide interval in milliseconds.
    pub const fn slide(self) -> i64 {
        self.slide
    }

    /// Returns the alignment offset in milliseconds.
    pub const fn offset(self) -> i64 {
        self.offset
    }

    /// Assigns processing time to every sliding window that contains it.
    pub fn assign_windows(
        self,
        current_processing_time: i64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        assign_sliding_windows(current_processing_time, self.size, self.slide, self.offset)
    }
}

fn assign_tumbling_window(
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

fn assign_sliding_windows(
    timestamp: i64,
    size: i64,
    slide: i64,
    offset: i64,
) -> Result<Vec<TimeWindow>, WindowError> {
    let last_start = window_start_with_offset(timestamp, offset, slide)?;
    let lower_bound = i128::from(timestamp) - i128::from(size);
    let expected_count = ((size - 1) / slide + 1) as usize;
    let mut windows = Vec::with_capacity(expected_count);
    let mut start = i128::from(last_start);

    while start > lower_bound {
        let start_i64 = i64::try_from(start).map_err(|_| WindowError::ArithmeticOverflow)?;
        let end_i64 =
            i64::try_from(start + i128::from(size)).map_err(|_| WindowError::ArithmeticOverflow)?;
        windows.push(TimeWindow::new(start_i64, end_i64)?);
        start -= i128::from(slide);
    }

    Ok(windows)
}

fn validate_sliding_window(size: i64, slide: i64, offset: i64) -> Result<(), WindowError> {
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

fn validate_size_and_offset(size: i64, offset: i64) -> Result<(), WindowError> {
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

fn require_event_timestamp(timestamp: Option<i64>) -> Result<i64, WindowError> {
    match timestamp {
        Some(timestamp) if timestamp != i64::MIN => Ok(timestamp),
        Some(_) | None => Err(WindowError::MissingTimestamp),
    }
}

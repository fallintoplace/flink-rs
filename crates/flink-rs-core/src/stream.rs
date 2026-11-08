// SPDX-License-Identifier: MIT OR Apache-2.0
//! Records and control signals carried through a Flink-style stream.

/// A value in a data stream with an optional event-time timestamp.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamRecord<T> {
    value: T,
    timestamp: Option<i64>,
}

impl<T> StreamRecord<T> {
    /// Creates a record without an event-time timestamp.
    pub const fn new(value: T) -> Self {
        Self {
            value,
            timestamp: None,
        }
    }

    /// Creates a record with an event-time timestamp in milliseconds.
    pub const fn with_timestamp(value: T, timestamp: i64) -> Self {
        Self {
            value,
            timestamp: Some(timestamp),
        }
    }

    /// Returns the record value.
    pub const fn value(&self) -> &T {
        &self.value
    }

    /// Returns the event-time timestamp, if one has been assigned.
    pub const fn timestamp(&self) -> Option<i64> {
        self.timestamp
    }

    /// Consumes the record and returns its value.
    pub fn into_value(self) -> T {
        self.value
    }

    /// Maps the value while preserving its timestamp.
    pub fn map<U>(self, map: impl FnOnce(T) -> U) -> StreamRecord<U> {
        StreamRecord {
            value: map(self.value),
            timestamp: self.timestamp,
        }
    }
}

/// A marker used to measure latency from a source through a stream graph.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct LatencyMarker {
    marked_time: i64,
    operator_id: u128,
    subtask_index: u32,
}

impl LatencyMarker {
    /// Creates a marker with its source time, 128-bit operator ID, and subtask index.
    pub const fn new(marked_time: i64, operator_id: u128, subtask_index: u32) -> Self {
        Self {
            marked_time,
            operator_id,
            subtask_index,
        }
    }

    /// Returns the timestamp marked by this event, in milliseconds.
    pub const fn marked_time(self) -> i64 {
        self.marked_time
    }

    /// Returns the ID of the operator that created this event.
    pub const fn operator_id(self) -> u128 {
        self.operator_id
    }

    /// Returns the zero-based subtask that created this event.
    pub const fn subtask_index(self) -> u32 {
        self.subtask_index
    }
}

/// Describes whether records following this event are backlog data.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct RecordAttributes {
    is_backlog: bool,
}

impl RecordAttributes {
    /// Creates attributes that apply until the next attribute event.
    pub const fn new(is_backlog: bool) -> Self {
        Self { is_backlog }
    }

    /// Returns whether records following this event are backlog data.
    pub const fn is_backlog(self) -> bool {
        self.is_backlog
    }
}

/// A point in event time. Operators use watermarks to know when event-time work
/// can be considered complete.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Watermark {
    timestamp: i64,
}

impl Watermark {
    /// The initial event-time watermark.
    pub const MIN: Self = Self {
        timestamp: i64::MIN,
    };

    /// Marks the end of an input: no later event-time records are expected.
    pub const MAX: Self = Self {
        timestamp: i64::MAX,
    };

    /// Creates a watermark at the given event-time timestamp in milliseconds.
    pub const fn new(timestamp: i64) -> Self {
        Self { timestamp }
    }

    /// Returns the event-time timestamp represented by this watermark.
    pub const fn timestamp(self) -> i64 {
        self.timestamp
    }
}

/// Whether an input is expected to continue producing watermarks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WatermarkStatus {
    /// The input can produce watermarks.
    Active,
    /// The input is temporarily idle and should not hold back downstream progress.
    Idle,
}

impl WatermarkStatus {
    /// Returns whether this input is temporarily idle.
    pub const fn is_idle(self) -> bool {
        matches!(self, Self::Idle)
    }

    /// Returns whether this input can produce watermarks.
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Active)
    }
}

/// A record or control signal in a stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamElement<T> {
    /// A data record.
    Record(StreamRecord<T>),
    /// A latency measurement marker.
    LatencyMarker(LatencyMarker),
    /// Attributes that apply to records following this event.
    RecordAttributes(RecordAttributes),
    /// An event-time progress marker.
    Watermark(Watermark),
    /// An input activity signal.
    WatermarkStatus(WatermarkStatus),
}

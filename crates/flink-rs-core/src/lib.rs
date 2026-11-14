// SPDX-License-Identifier: MIT OR Apache-2.0
//! Core stream and event-time types for `flink-rs`.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod serialization;
pub mod stream;
pub mod watermark_generator;
pub mod watermark_valve;
pub mod window;

pub use serialization::{
    StreamElementSerializationError, StreamElementSerializer, ValueSerializer,
};
pub use stream::{
    LatencyMarker, RecordAttributes, StreamElement, StreamRecord, Watermark, WatermarkStatus,
};
pub use watermark_generator::{
    AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, WatermarkGenerator,
    WatermarkGeneratorError, WatermarkGeneratorOutput, WatermarksWithIdleness,
};
pub use watermark_valve::{StatusWatermarkValve, WatermarkValveError, WatermarkValveOutput};
pub use window::{
    GlobalWindow, MAX_WINDOW_NUM, SlidingEventTimeWindows, SlidingProcessingTimeWindows,
    TimeWindow, TumblingEventTimeWindows, TumblingProcessingTimeWindows, Window, WindowError,
    WindowStagger, window_start_with_offset,
};

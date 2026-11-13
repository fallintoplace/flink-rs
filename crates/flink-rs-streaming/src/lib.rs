// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed DataStream graph construction and local execution.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod graph;
pub mod partitioning;
mod runtime;
mod stream;

pub use flink_rs_core::{
    AscendingTimestampsWatermarks, BoundedOutOfOrdernessWatermarks, GlobalWindow, LatencyMarker,
    RecordAttributes, SlidingEventTimeWindows, SlidingProcessingTimeWindows, StreamElement,
    StreamRecord, TimeWindow, TumblingEventTimeWindows, TumblingProcessingTimeWindows, Watermark,
    WatermarkGenerator, WatermarkGeneratorError, WatermarkGeneratorOutput, WatermarkStatus,
    WatermarkValveError, WatermarksWithIdleness, Window, WindowError, WindowStagger,
};
pub use graph::{
    ExecutionPlan, GraphValidationError, StreamEdge, StreamGraph, StreamNode, StreamNodeId,
    StreamNodeKind,
};
pub use partitioning::{
    KeyGroupAssignment, KeyGroupPartitioning, KeyGroupPartitioningError, KeyGroupRange,
    MAX_KEY_GROUP_COUNT,
};
pub use runtime::{ExecutionError, ExecutionReport, NodeMetrics, OperatorStage};
pub use stream::{
    AggregateFunction, CollectionError, CollectionHandle, DataStream, DataStreamSink,
    DynamicEventTimeSessionWindows, DynamicProcessingTimeSessionWindows, EventTimeSessionWindows,
    EventTimeWindowAssigner, ExecutionEnvironment, GlobalWindows, KeyedStream, OutputTag,
    PollingSource, PollingSourcePoll, ProcessingTimeSessionWindows, ProcessingTimeWindowAssigner,
    RichAggregateFunction, RichFilterFunction, RichFlatMapFunction, RichMapFunction,
    RichReduceFunction, RichSourceFunction, SinkFunction, SourceContext, StreamBuildError,
    TriggerContext, TriggerResult, TriggerStateError, TryAggregateFunction, WatermarkStrategy,
    WindowAssigner, WindowConfigurationError, WindowTimeDomain, WindowTrigger, WindowedStream,
};

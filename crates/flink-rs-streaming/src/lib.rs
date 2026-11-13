// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed DataStream graph construction and local execution.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod graph;
pub mod partitioning;
mod runtime;
mod stream;

pub use flink_rs_core::{
    GlobalWindow, LatencyMarker, RecordAttributes, SlidingEventTimeWindows,
    SlidingProcessingTimeWindows, StreamElement, StreamRecord, TimeWindow,
    TumblingEventTimeWindows, TumblingProcessingTimeWindows, Watermark, WatermarkStatus,
    WatermarkValveError, Window, WindowError, WindowStagger,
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
    AggregateFunction, CollectionError, CollectionHandle, ContinuousEventTimeTrigger,
    ContinuousProcessingTimeTrigger, CountTrigger, DataStream, DataStreamSink, DeltaTrigger,
    DynamicEventTimeSessionWindows, DynamicProcessingTimeSessionWindows, EventTimeSessionWindows,
    EventTimeWindowAssigner, ExecutionEnvironment, GlobalWindows, KeyedStream, OutputTag,
    PollingSource, PollingSourcePoll, ProcessingTimeSessionWindows, ProcessingTimeWindowAssigner,
    PurgingTrigger, RichAggregateFunction, RichFilterFunction, RichFlatMapFunction,
    RichMapFunction, RichReduceFunction, RichSourceFunction, SinkFunction, SourceContext,
    StreamBuildError, TriggerConfigurationError, TriggerContext, TriggerResult, TriggerStateError,
    TryAggregateFunction, WindowAssigner, WindowConfigurationError, WindowTimeDomain,
    WindowTrigger, WindowedStream,
};

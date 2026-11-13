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
    AggregateFunction, CoProcessContext, CoProcessFunction, CoProcessTimerService, CollectionError,
    CollectionHandle, ConnectedStreams, DataStream, DataStreamSink, DynamicEventTimeSessionWindows,
    DynamicProcessingTimeSessionWindows, EventTimeSessionWindows, EventTimeWindowAssigner,
    ExecutionEnvironment, GlobalWindows, IntervalJoinContext, IntervalJoinError,
    IntervalJoinFunction, KeyedCoProcessFunction, KeyedConnectedStreams, KeyedIntervalJoin,
    KeyedIntervalJoinBuilder, KeyedProcessContext, KeyedProcessFunction, KeyedStateError,
    KeyedStream, KeyedTimeDomain, KeyedTimerService, ListState, ListStateDescriptor, MapState,
    MapStateDescriptor, OutputTag, PollingSource, PollingSourcePoll, ProcessingTimeSessionWindows,
    ProcessingTimeWindowAssigner, RichAggregateFunction, RichFilterFunction, RichFlatMapFunction,
    RichMapFunction, RichReduceFunction, RichSourceFunction, SinkFunction, SourceContext,
    StreamBuildError, TriggerContext, TriggerResult, TriggerStateError, TryAggregateFunction,
    ValueState, ValueStateDescriptor, WindowAssigner, WindowConfigurationError, WindowTimeDomain,
    WindowTrigger, WindowedStream,
};

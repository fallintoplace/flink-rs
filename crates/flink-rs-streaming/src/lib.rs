// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed DataStream graph construction and local execution.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod graph;
pub mod partitioning;
mod runtime;
mod stream;
pub mod task_edge;

pub use flink_rs_core::{
    GlobalWindow, LatencyMarker, RecordAttributes, SlidingEventTimeWindows,
    SlidingProcessingTimeWindows, StreamElement, StreamRecord, TimeWindow,
    TumblingEventTimeWindows, TumblingProcessingTimeWindows, ValueSerializer, Watermark,
    WatermarkStatus, WatermarkValveError, Window, WindowError, WindowStagger,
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
    TriggerContext, TriggerResult, TriggerStateError, TryAggregateFunction, WindowAssigner,
    WindowConfigurationError, WindowTimeDomain, WindowTrigger, WindowedStream,
};
pub use task_edge::{
    ReceivedTaskEvent, TaskEdge, TaskEdgeConfigurationError, TaskEdgeFrameError, TaskEdgeParts,
    TaskEdgeReceiveError, TaskEdgeReceiver, TaskEdgeRoute, TaskEdgeSendError, TaskEdgeSender,
    TcpTaskEdgeConsumer, TcpTaskEdgeError, TcpTaskEdgeProducer, TcpTaskEdgeReceiver,
    TcpTaskEdgeSender, TcpTaskEdgeStageError, TcpTaskEdgeStageOutput, TcpTaskEdgeStageReport,
    run_tcp_task_edge_stage,
};

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed DataStream graph construction and bounded local execution.
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod graph;
mod runtime;
mod stream;

pub use graph::{
    ExecutionPlan, GraphValidationError, StreamEdge, StreamGraph, StreamNode, StreamNodeId,
    StreamNodeKind,
};
pub use runtime::{ExecutionError, ExecutionReport, NodeMetrics, OperatorStage};
pub use stream::{
    CollectionError, CollectionHandle, DataStream, DataStreamSink, ExecutionEnvironment,
    KeyedStream, SinkFunction, StreamBuildError,
};

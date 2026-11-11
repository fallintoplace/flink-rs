// SPDX-License-Identifier: MIT OR Apache-2.0
//! Stream graph metadata, operator closures, and graph validation.

use std::any::{Any, TypeId, type_name};
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use flink_rs_core::{LatencyMarker, RecordAttributes, Watermark, WatermarkStatus};

pub(crate) type SharedValue = Arc<dyn Any + Send + Sync>;

#[derive(Clone)]
pub(crate) struct RuntimeRecord {
    pub(crate) value: SharedValue,
    pub(crate) timestamp: Option<i64>,
}

impl RuntimeRecord {
    pub(crate) fn new(value: SharedValue, timestamp: Option<i64>) -> Self {
        Self { value, timestamp }
    }
}

#[derive(Clone)]
pub(crate) enum RuntimeEvent {
    Record(RuntimeRecord),
    LatencyMarker(LatencyMarker),
    RecordAttributes(RecordAttributes),
    Watermark(Watermark),
    WatermarkStatus(WatermarkStatus),
}

#[derive(Clone, Default)]
pub(crate) struct OperatorOutput {
    pub(crate) main: Vec<RuntimeEvent>,
    pub(crate) side_outputs: HashMap<String, Vec<RuntimeEvent>>,
    pub(crate) late_records_dropped: usize,
}

impl OperatorOutput {
    pub(crate) fn main(events: Vec<RuntimeEvent>) -> Self {
        Self {
            main: events,
            side_outputs: HashMap::new(),
            late_records_dropped: 0,
        }
    }
}

pub(crate) type SourceFn = Arc<dyn Fn() -> Result<Vec<RuntimeEvent>, String> + Send + Sync>;
pub(crate) type IteratorSourceFn =
    Arc<dyn Fn() -> Box<dyn Iterator<Item = RuntimeEvent> + Send> + Send + Sync>;
pub(crate) type PollingSourceFn = Arc<dyn Fn() -> Box<dyn RuntimePollingSource> + Send + Sync>;
pub(crate) type RichSourceFn = Arc<dyn Fn() -> Box<dyn RuntimeRichBoundedSource> + Send + Sync>;

pub(crate) enum RuntimeSourcePoll {
    Event(RuntimeEvent),
    Pending,
    Finished,
}

pub(crate) trait RuntimePollingSource: Send {
    fn open(&mut self) -> Result<(), String>;
    fn poll_next(&mut self, max_wait: Option<Duration>) -> Result<RuntimeSourcePoll, String>;
    fn close(&mut self) -> Result<(), String>;
}

pub(crate) trait RuntimeRichBoundedSource: Send {
    fn open(&mut self) -> Result<(), String>;
    fn run(&mut self) -> Result<Vec<RuntimeEvent>, String>;
    fn close(&mut self) -> Result<(), String>;
}

pub(crate) type MapFn = Arc<dyn Fn(&RuntimeRecord) -> Result<SharedValue, String> + Send + Sync>;
pub(crate) type FlatMapFn =
    Arc<dyn Fn(&RuntimeRecord) -> Result<Vec<SharedValue>, String> + Send + Sync>;
pub(crate) type FilterFn = Arc<dyn Fn(&RuntimeRecord) -> Result<bool, String> + Send + Sync>;
pub(crate) type IncrementalFactoryFn = Arc<dyn Fn() -> Box<dyn IncrementalOperator> + Send + Sync>;

pub(crate) enum IncrementalCommand<'a> {
    Event(&'a RuntimeEvent),
    ProcessingTime,
    Finish,
}

pub(crate) struct IncrementalOutput {
    pub(crate) output: OperatorOutput,
    pub(crate) current_processing_time: i64,
    pub(crate) next_processing_time_timer: Option<i64>,
}

pub(crate) trait IncrementalOperator: Send {
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }
    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError>;
    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError>;
    fn finish(&mut self) -> Result<IncrementalOutput, BatchError>;
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
    fn current_processing_time(&self) -> i64;
    fn next_processing_time_timer(&self) -> Option<i64>;
}

type IncrementalProcessFn =
    dyn for<'a> FnMut(IncrementalCommand<'a>) -> Result<IncrementalOutput, BatchError> + Send;
type IncrementalLifecycleFn = dyn FnMut() -> Result<(), String> + Send;

pub(crate) struct ClosureIncrementalOperator {
    process: Box<IncrementalProcessFn>,
    open: Option<Box<IncrementalLifecycleFn>>,
    close: Option<Box<IncrementalLifecycleFn>>,
    current_processing_time: i64,
    next_processing_time_timer: Option<i64>,
}

impl ClosureIncrementalOperator {
    pub(crate) fn new(
        process: impl for<'a> FnMut(IncrementalCommand<'a>) -> Result<IncrementalOutput, BatchError>
        + Send
        + 'static,
    ) -> Self {
        Self {
            process: Box::new(process),
            open: None,
            close: None,
            current_processing_time: i64::MIN,
            next_processing_time_timer: None,
        }
    }

    pub(crate) fn with_lifecycle(
        process: impl for<'a> FnMut(IncrementalCommand<'a>) -> Result<IncrementalOutput, BatchError>
        + Send
        + 'static,
        open: impl FnMut() -> Result<(), String> + Send + 'static,
        close: impl FnMut() -> Result<(), String> + Send + 'static,
    ) -> Self {
        Self {
            process: Box::new(process),
            open: Some(Box::new(open)),
            close: Some(Box::new(close)),
            current_processing_time: i64::MIN,
            next_processing_time_timer: None,
        }
    }

    fn apply(&mut self, command: IncrementalCommand<'_>) -> Result<IncrementalOutput, BatchError> {
        let output = (self.process)(command)?;
        self.current_processing_time = output.current_processing_time;
        self.next_processing_time_timer = output.next_processing_time_timer;
        Ok(output)
    }
}

impl IncrementalOperator for ClosureIncrementalOperator {
    fn open(&mut self) -> Result<(), String> {
        self.open.as_mut().map_or(Ok(()), |open| open())
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        self.apply(IncrementalCommand::Event(event))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.apply(IncrementalCommand::ProcessingTime)
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.apply(IncrementalCommand::Finish)
    }

    fn close(&mut self) -> Result<(), String> {
        self.close.as_mut().map_or(Ok(()), |close| close())
    }

    fn current_processing_time(&self) -> i64 {
        self.current_processing_time
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        self.next_processing_time_timer
    }
}
pub(crate) struct BatchError {
    pub(crate) record_index: Option<usize>,
    pub(crate) message: String,
}
pub(crate) type SinkOpenFn = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;
pub(crate) type SinkFn = Arc<dyn Fn(&RuntimeRecord) -> Result<(), String> + Send + Sync>;
pub(crate) type SinkCloseFn = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;

#[derive(Clone)]
pub(crate) enum Operator {
    Source(SourceFn),
    IteratorSource(IteratorSourceFn),
    PollingSource(PollingSourceFn),
    RichBoundedSource(RichSourceFn),
    Map(MapFn),
    FlatMap(FlatMapFn),
    Filter(FilterFn),
    RichMap(IncrementalFactoryFn),
    RichFlatMap(IncrementalFactoryFn),
    RichFilter(IncrementalFactoryFn),
    Reduce(IncrementalFactoryFn),
    WindowReduce(IncrementalFactoryFn),
    SideOutput(String),
    Union,
    Sink {
        open: SinkOpenFn,
        invoke: SinkFn,
        close: SinkCloseFn,
    },
}

#[derive(Clone)]
pub(crate) struct OperatorNode {
    pub(crate) descriptor: StreamNode,
    pub(crate) parents: Vec<StreamNodeId>,
    pub(crate) input_type_ids: Vec<TypeId>,
    pub(crate) output_type_id: Option<TypeId>,
    pub(crate) operator: Operator,
}

struct NodeSpec {
    name: String,
    kind: StreamNodeKind,
    parents: Vec<StreamNodeId>,
    input_type_ids: Vec<TypeId>,
    output_type_id: Option<TypeId>,
    input_types: Vec<&'static str>,
    output_type: Option<&'static str>,
    operator: Operator,
}

/// Stable identifier assigned to a node in one stream graph.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct StreamNodeId(usize);

impl StreamNodeId {
    /// Returns the zero-based node index.
    pub const fn index(self) -> usize {
        self.0
    }
}

impl fmt::Display for StreamNodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

/// Kind of transformation represented by a stream graph node.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum StreamNodeKind {
    /// A bounded or polling source.
    Source,
    /// A one-to-one value transformation.
    Map,
    /// A one-to-zero-or-more value transformation.
    FlatMap,
    /// A predicate that keeps or drops each input record.
    Filter,
    /// A key selector used to create a keyed stream.
    KeyBy,
    /// A key-group partition assignment for a keyed stream.
    KeyGroupPartition,
    /// A stateful per-key reduction.
    Reduce,
    /// A keyed event-time window reduction.
    WindowReduce,
    /// A keyed window aggregation with a separate accumulator and result type.
    WindowAggregate,
    /// A stream projected from an operator side output.
    SideOutput,
    /// A multi-input stream merge.
    Union,
    /// A terminal consumer of records.
    Sink,
}

impl StreamNodeKind {
    /// Returns the display name for this operator kind.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Source => "Source",
            Self::Map => "Map",
            Self::FlatMap => "FlatMap",
            Self::Filter => "Filter",
            Self::KeyBy => "KeyBy",
            Self::KeyGroupPartition => "KeyGroupPartition",
            Self::Reduce => "KeyedReduce",
            Self::WindowReduce => "WindowReduce",
            Self::WindowAggregate => "WindowAggregate",
            Self::SideOutput => "SideOutput",
            Self::Union => "Union",
            Self::Sink => "Sink",
        }
    }

    fn input_arity(self) -> InputArity {
        match self {
            Self::Source => InputArity::Exact(0),
            Self::Map
            | Self::FlatMap
            | Self::Filter
            | Self::KeyBy
            | Self::KeyGroupPartition
            | Self::Reduce
            | Self::WindowReduce
            | Self::WindowAggregate
            | Self::SideOutput
            | Self::Sink => InputArity::Exact(1),
            Self::Union => InputArity::AtLeast(2),
        }
    }
}

#[derive(Clone, Copy)]
enum InputArity {
    Exact(usize),
    AtLeast(usize),
}

impl InputArity {
    fn accepts(self, actual: usize) -> bool {
        match self {
            Self::Exact(expected) => actual == expected,
            Self::AtLeast(minimum) => actual >= minimum,
        }
    }

    const fn description(self) -> &'static str {
        match self {
            Self::Exact(0) => "no inputs",
            Self::Exact(1) => "exactly one input",
            Self::Exact(2) => "exactly two inputs",
            Self::Exact(_) => "a fixed number of inputs",
            Self::AtLeast(2) => "at least two inputs",
            Self::AtLeast(_) => "a minimum number of inputs",
        }
    }
}

/// Public metadata for one node in a validated stream graph.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamNode {
    pub(crate) id: StreamNodeId,
    pub(crate) name: String,
    pub(crate) kind: StreamNodeKind,
    pub(crate) input_types: Vec<&'static str>,
    pub(crate) output_type: Option<&'static str>,
}

impl StreamNode {
    /// Returns this node's identifier.
    pub const fn id(&self) -> StreamNodeId {
        self.id
    }

    /// Returns the node's operator name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns the kind of operator represented by this node.
    pub const fn kind(&self) -> StreamNodeKind {
        self.kind
    }

    /// Returns the Rust type names accepted by this node's inputs.
    pub fn input_types(&self) -> &[&'static str] {
        &self.input_types
    }

    /// Returns the Rust type name emitted by this node, or `None` for sinks.
    pub const fn output_type(&self) -> Option<&'static str> {
        self.output_type
    }
}

/// Directed edge from one stream node to an input of another node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StreamEdge {
    source: StreamNodeId,
    target: StreamNodeId,
    input_index: usize,
}

impl StreamEdge {
    /// Returns the node that produces records for this edge.
    pub const fn source(&self) -> StreamNodeId {
        self.source
    }

    /// Returns the node that consumes records for this edge.
    pub const fn target(&self) -> StreamNodeId {
        self.target
    }

    /// Returns the zero-based input port on the target node.
    pub const fn input_index(&self) -> usize {
        self.input_index
    }
}

/// Immutable node and edge metadata for an executable stream graph.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StreamGraph {
    nodes: Vec<StreamNode>,
    edges: Vec<StreamEdge>,
}

impl StreamGraph {
    /// Returns nodes that contribute records to at least one sink.
    pub fn nodes(&self) -> &[StreamNode] {
        &self.nodes
    }

    /// Returns edges that connect the sink-reachable nodes.
    pub fn edges(&self) -> &[StreamEdge] {
        &self.edges
    }
}

/// A validated graph and its deterministic topological execution order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionPlan {
    graph: StreamGraph,
    topological_order: Vec<StreamNodeId>,
}

impl ExecutionPlan {
    /// Returns the validated graph represented by this plan.
    pub fn graph(&self) -> &StreamGraph {
        &self.graph
    }

    /// Returns node identifiers in deterministic source-to-sink order.
    pub fn topological_order(&self) -> &[StreamNodeId] {
        &self.topological_order
    }
}

impl fmt::Display for ExecutionPlan {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(formatter, "Execution plan:")?;
        for node in &self.graph.nodes {
            let inputs = if node.input_types.is_empty() {
                String::new()
            } else {
                format!(" <- {}", node.input_types.join(", "))
            };
            let output = node
                .output_type
                .map(|type_name| format!(" -> {type_name}"))
                .unwrap_or_default();
            writeln!(
                formatter,
                "  {}: {}{}{}",
                node.id, node.name, inputs, output
            )?;
        }
        for edge in &self.graph.edges {
            writeln!(
                formatter,
                "  {} -> {} [input {}]",
                edge.source, edge.target, edge.input_index
            )?;
        }
        Ok(())
    }
}

/// A stream graph cannot be translated into an executable plan.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum GraphValidationError {
    /// No sink was added to the environment.
    NoSinks,
    /// No source contributes records to any sink.
    NoSources,
    /// An edge refers to a node outside the graph.
    InvalidNodeId {
        /// The invalid node identifier.
        node_id: StreamNodeId,
    },
    /// The stored node identifier does not match its position in the graph.
    NodeIdMismatch {
        /// The vector position used as the expected identifier.
        expected: StreamNodeId,
        /// The identifier stored in the node descriptor.
        actual: StreamNodeId,
    },
    /// A node has a different number of inputs than its operator supports.
    InvalidInputArity {
        /// The node with an invalid number of inputs.
        node_id: StreamNodeId,
        /// The operator kind that imposed the arity rule.
        kind: StreamNodeKind,
        /// The required number of inputs, described in plain text.
        expected: &'static str,
        /// The actual number of input edges.
        actual: usize,
    },
    /// A node's runtime type metadata does not match its declared input/output types.
    InvalidTypeMetadata {
        /// The node with inconsistent type metadata.
        node_id: StreamNodeId,
    },
    /// An edge connects different Rust value types.
    InputTypeMismatch {
        /// The node receiving the incompatible input.
        node_id: StreamNodeId,
        /// The zero-based input port receiving the incompatible input.
        input_index: usize,
        /// The type produced by the input node.
        source_type: &'static str,
        /// The type required by the target node.
        target_type: &'static str,
    },
    /// A side-output tag is selected with an incompatible value type.
    SideOutputTypeMismatch {
        /// The side-output selection with the incompatible type.
        node_id: StreamNodeId,
        /// The tag shared by the incompatible declarations.
        tag_id: String,
        /// The emitted type, or the first selected type for an undeclared tag.
        source_type: &'static str,
        /// The value type requested by this selection.
        target_type: &'static str,
    },
    /// A node's operator kind does not match its runtime implementation.
    OperatorKindMismatch {
        /// The node with inconsistent operator metadata.
        node_id: StreamNodeId,
    },
    /// The active part of the graph contains a directed cycle.
    Cycle,
}

impl fmt::Display for GraphValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoSinks => write!(formatter, "the stream graph has no sinks"),
            Self::NoSources => write!(formatter, "no source contributes records to a sink"),
            Self::InvalidNodeId { node_id } => {
                write!(formatter, "stream graph references missing node {node_id}")
            }
            Self::NodeIdMismatch { expected, actual } => write!(
                formatter,
                "stream graph node id mismatch: expected {expected}, found {actual}"
            ),
            Self::InvalidInputArity {
                node_id,
                kind,
                expected,
                actual,
            } => write!(
                formatter,
                "{} node {node_id} requires {expected}, found {actual}",
                kind.name(),
            ),
            Self::InvalidTypeMetadata { node_id } => {
                write!(
                    formatter,
                    "stream graph node {node_id} has inconsistent type metadata"
                )
            }
            Self::InputTypeMismatch {
                node_id,
                input_index,
                source_type,
                target_type,
            } => write!(
                formatter,
                "input {input_index} of node {node_id} expects {target_type}, but its source emits {source_type}"
            ),
            Self::OperatorKindMismatch { node_id } => {
                write!(
                    formatter,
                    "runtime operator does not match node {node_id}'s kind"
                )
            }
            Self::SideOutputTypeMismatch {
                node_id,
                tag_id,
                source_type,
                target_type,
            } => write!(
                formatter,
                "side output `{tag_id}` at node {node_id} expects {target_type}, but the tag is declared as {source_type}"
            ),
            Self::Cycle => write!(formatter, "the active stream graph contains a cycle"),
        }
    }
}

impl std::error::Error for GraphValidationError {}

pub(crate) struct ExecutableGraph {
    pub(crate) plan: ExecutionPlan,
    pub(crate) nodes: HashMap<StreamNodeId, OperatorNode>,
}

pub(crate) struct GraphBuilder {
    nodes: Vec<OperatorNode>,
    side_output_types: HashMap<(StreamNodeId, String), (TypeId, &'static str)>,
}

impl GraphBuilder {
    pub(crate) fn new() -> Self {
        Self {
            nodes: Vec::new(),
            side_output_types: HashMap::new(),
        }
    }

    pub(crate) fn add_source<T: 'static>(
        &mut self,
        name: impl Into<String>,
        source: SourceFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.into(),
            kind: StreamNodeKind::Source,
            parents: Vec::new(),
            input_type_ids: Vec::new(),
            output_type_id: Some(TypeId::of::<T>()),
            input_types: Vec::new(),
            output_type: Some(type_name::<T>()),
            operator: Operator::Source(source),
        })
    }

    pub(crate) fn add_iterator_source<T: 'static>(
        &mut self,
        name: impl Into<String>,
        source: IteratorSourceFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.into(),
            kind: StreamNodeKind::Source,
            parents: Vec::new(),
            input_type_ids: Vec::new(),
            output_type_id: Some(TypeId::of::<T>()),
            input_types: Vec::new(),
            output_type: Some(type_name::<T>()),
            operator: Operator::IteratorSource(source),
        })
    }

    pub(crate) fn add_polling_source<T: 'static>(
        &mut self,
        name: impl Into<String>,
        source: PollingSourceFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.into(),
            kind: StreamNodeKind::Source,
            parents: Vec::new(),
            input_type_ids: Vec::new(),
            output_type_id: Some(TypeId::of::<T>()),
            input_types: Vec::new(),
            output_type: Some(type_name::<T>()),
            operator: Operator::PollingSource(source),
        })
    }

    pub(crate) fn add_rich_bounded_source<T: 'static>(
        &mut self,
        name: impl Into<String>,
        source: RichSourceFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.into(),
            kind: StreamNodeKind::Source,
            parents: Vec::new(),
            input_type_ids: Vec::new(),
            output_type_id: Some(TypeId::of::<T>()),
            input_types: Vec::new(),
            output_type: Some(type_name::<T>()),
            operator: Operator::RichBoundedSource(source),
        })
    }

    pub(crate) fn add_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        map: MapFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "Map".to_owned(),
            kind: StreamNodeKind::Map,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::Map(map),
        })
    }

    pub(crate) fn add_flat_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        flat_map: FlatMapFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "FlatMap".to_owned(),
            kind: StreamNodeKind::FlatMap,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::FlatMap(flat_map),
        })
    }

    pub(crate) fn add_filter<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        filter: FilterFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "Filter".to_owned(),
            kind: StreamNodeKind::Filter,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<T>()],
            output_type_id: Some(TypeId::of::<T>()),
            input_types: vec![type_name::<T>()],
            output_type: Some(type_name::<T>()),
            operator: Operator::Filter(filter),
        })
    }

    pub(crate) fn add_rich_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        map: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "RichMap".to_owned(),
            kind: StreamNodeKind::Map,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::RichMap(map),
        })
    }

    pub(crate) fn add_rich_flat_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        flat_map: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "RichFlatMap".to_owned(),
            kind: StreamNodeKind::FlatMap,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::RichFlatMap(flat_map),
        })
    }

    pub(crate) fn add_rich_filter<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        filter: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "RichFilter".to_owned(),
            kind: StreamNodeKind::Filter,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<T>()],
            output_type_id: Some(TypeId::of::<T>()),
            input_types: vec![type_name::<T>()],
            output_type: Some(type_name::<T>()),
            operator: Operator::RichFilter(filter),
        })
    }

    pub(crate) fn add_key_by<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        output_type_name: &'static str,
        key_selector: MapFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "KeyBy".to_owned(),
            kind: StreamNodeKind::KeyBy,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(output_type_name),
            operator: Operator::Map(key_selector),
        })
    }

    pub(crate) fn add_key_group_partition<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        output_type_name: &'static str,
        parallelism: usize,
        max_parallelism: usize,
        assign_subtask: MapFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: format!("KeyGroupPartition(p={parallelism}, max={max_parallelism})"),
            kind: StreamNodeKind::KeyGroupPartition,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(output_type_name),
            operator: Operator::Map(assign_subtask),
        })
    }

    pub(crate) fn add_reduce<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        reducer: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "KeyedReduce".to_owned(),
            kind: StreamNodeKind::Reduce,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![input_type_name],
            output_type: Some(type_name::<O>()),
            operator: Operator::Reduce(reducer),
        })
    }

    pub(crate) fn add_window_reduce<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        reducer: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "WindowReduce".to_owned(),
            kind: StreamNodeKind::WindowReduce,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![input_type_name],
            output_type: Some(type_name::<O>()),
            operator: Operator::WindowReduce(reducer),
        })
    }

    pub(crate) fn add_window_aggregate<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        aggregate: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "WindowAggregate".to_owned(),
            kind: StreamNodeKind::WindowAggregate,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![input_type_name],
            output_type: Some(type_name::<O>()),
            operator: Operator::WindowReduce(aggregate),
        })
    }

    pub(crate) fn register_side_output<T: 'static>(
        &mut self,
        producer: StreamNodeId,
        tag_id: String,
    ) {
        self.side_output_types
            .insert((producer, tag_id), (TypeId::of::<T>(), type_name::<T>()));
    }

    pub(crate) fn add_side_output<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        tag_id: String,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: format!("SideOutput({tag_id})"),
            kind: StreamNodeKind::SideOutput,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::SideOutput(tag_id),
        })
    }

    pub(crate) fn add_union<T: 'static>(&mut self, parents: Vec<StreamNodeId>) -> StreamNodeId {
        let input_type_ids = vec![TypeId::of::<T>(); parents.len()];
        let input_types = vec![type_name::<T>(); parents.len()];
        self.add_node(NodeSpec {
            name: "Union".to_owned(),
            kind: StreamNodeKind::Union,
            parents,
            input_type_ids,
            output_type_id: Some(TypeId::of::<T>()),
            input_types,
            output_type: Some(type_name::<T>()),
            operator: Operator::Union,
        })
    }

    pub(crate) fn add_sink<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        open: SinkOpenFn,
        invoke: SinkFn,
        close: SinkCloseFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "Sink".to_owned(),
            kind: StreamNodeKind::Sink,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<T>()],
            output_type_id: None,
            input_types: vec![type_name::<T>()],
            output_type: None,
            operator: Operator::Sink {
                open,
                invoke,
                close,
            },
        })
    }

    fn add_node(&mut self, spec: NodeSpec) -> StreamNodeId {
        let id = StreamNodeId(self.nodes.len());
        let descriptor = StreamNode {
            id,
            name: spec.name,
            kind: spec.kind,
            input_types: spec.input_types,
            output_type: spec.output_type,
        };

        self.nodes.push(OperatorNode {
            descriptor,
            parents: spec.parents,
            input_type_ids: spec.input_type_ids,
            output_type_id: spec.output_type_id,
            operator: spec.operator,
        });
        id
    }

    pub(crate) fn executable_graph(&self) -> Result<ExecutableGraph, GraphValidationError> {
        let sinks = self
            .nodes
            .iter()
            .filter(|node| node.descriptor.kind == StreamNodeKind::Sink)
            .map(|node| node.descriptor.id)
            .collect::<Vec<_>>();
        if sinks.is_empty() {
            return Err(GraphValidationError::NoSinks);
        }

        // Flink translates only transformations that are reachable from a sink.
        let mut active = HashSet::new();
        let mut pending = sinks;
        while let Some(node_id) = pending.pop() {
            let Some(node) = self.nodes.get(node_id.0) else {
                return Err(GraphValidationError::InvalidNodeId { node_id });
            };
            if !active.insert(node_id) {
                continue;
            }
            pending.extend(node.parents.iter().copied());
        }

        let mut active_ids = active.iter().copied().collect::<Vec<_>>();
        active_ids.sort_unstable();

        let mut source_count = 0;
        let mut selected_side_output_types = HashMap::new();
        let mut indegree = vec![0usize; self.nodes.len()];
        let mut children = vec![Vec::new(); self.nodes.len()];
        for node_id in &active_ids {
            let node = &self.nodes[node_id.0];
            if node.descriptor.id != *node_id {
                return Err(GraphValidationError::NodeIdMismatch {
                    expected: *node_id,
                    actual: node.descriptor.id,
                });
            }
            let input_arity = node.descriptor.kind.input_arity();
            if !input_arity.accepts(node.parents.len()) {
                return Err(GraphValidationError::InvalidInputArity {
                    node_id: *node_id,
                    kind: node.descriptor.kind,
                    expected: input_arity.description(),
                    actual: node.parents.len(),
                });
            }
            if !operator_matches_kind(node.descriptor.kind, &node.operator) {
                return Err(GraphValidationError::OperatorKindMismatch { node_id: *node_id });
            }
            if node.input_types_len() != node.parents.len()
                || node.input_type_ids.len() != node.parents.len()
                || node.output_type_id.is_some() != node.descriptor.output_type.is_some()
            {
                return Err(GraphValidationError::InvalidTypeMetadata { node_id: *node_id });
            }
            if node.descriptor.kind == StreamNodeKind::Source {
                source_count += 1;
            }
            if let Operator::SideOutput(tag_id) = &node.operator {
                let Some(output_type) = node.output_type_id else {
                    return Err(GraphValidationError::InvalidTypeMetadata { node_id: *node_id });
                };
                let output_name = node.descriptor.output_type.unwrap_or("unknown");
                let selected = selected_side_output_types
                    .entry((node.parents[0], tag_id.as_str()))
                    .or_insert_with(|| {
                        self.side_output_types
                            .get(&(node.parents[0], tag_id.clone()))
                            .copied()
                            .unwrap_or((output_type, output_name))
                    });
                if *selected != (output_type, output_name) {
                    return Err(GraphValidationError::SideOutputTypeMismatch {
                        node_id: *node_id,
                        tag_id: tag_id.clone(),
                        source_type: selected.1,
                        target_type: output_name,
                    });
                }
            }

            for (input_index, parent_id) in node.parents.iter().copied().enumerate() {
                let Some(parent) = self.nodes.get(parent_id.0) else {
                    return Err(GraphValidationError::InvalidNodeId { node_id: parent_id });
                };
                let Some(source_type) = parent.output_type_id else {
                    return Err(GraphValidationError::InputTypeMismatch {
                        node_id: *node_id,
                        input_index,
                        source_type: "sink output",
                        target_type: node
                            .descriptor
                            .input_types
                            .get(input_index)
                            .copied()
                            .unwrap_or("unknown"),
                    });
                };
                let source_type_name = parent.descriptor.output_type.unwrap_or("unknown");
                let target_type_name = node
                    .descriptor
                    .input_types
                    .get(input_index)
                    .copied()
                    .unwrap_or("unknown");
                if !active.contains(&parent_id) {
                    return Err(GraphValidationError::InvalidNodeId { node_id: parent_id });
                }
                if node.input_type_ids.get(input_index) != Some(&source_type)
                    || source_type_name != target_type_name
                {
                    return Err(GraphValidationError::InputTypeMismatch {
                        node_id: *node_id,
                        input_index,
                        source_type: source_type_name,
                        target_type: target_type_name,
                    });
                }
                indegree[node_id.0] += 1;
                children[parent_id.0].push(*node_id);
            }
        }
        if source_count == 0 {
            return Err(GraphValidationError::NoSources);
        }

        let mut ready = BinaryHeap::new();
        for node_id in &active_ids {
            if indegree[node_id.0] == 0 {
                ready.push(Reverse(node_id.0));
            }
        }
        let mut topological_order = Vec::with_capacity(active.len());
        while let Some(Reverse(node_index)) = ready.pop() {
            let node_id = StreamNodeId(node_index);
            topological_order.push(node_id);
            for child in &children[node_index] {
                indegree[child.0] -= 1;
                if indegree[child.0] == 0 {
                    ready.push(Reverse(child.0));
                }
            }
        }
        if topological_order.len() != active.len() {
            return Err(GraphValidationError::Cycle);
        }

        let graph_nodes = active_ids
            .iter()
            .map(|node_id| self.nodes[node_id.0].descriptor.clone())
            .collect();
        let graph_edges = active_ids
            .iter()
            .flat_map(|target_id| {
                self.nodes[target_id.0]
                    .parents
                    .iter()
                    .copied()
                    .enumerate()
                    .map(|(input_index, source)| StreamEdge {
                        source,
                        target: *target_id,
                        input_index,
                    })
            })
            .collect();
        let graph = StreamGraph {
            nodes: graph_nodes,
            edges: graph_edges,
        };
        let plan = ExecutionPlan {
            graph,
            topological_order,
        };
        let nodes = active_ids
            .iter()
            .map(|node_id| (*node_id, self.nodes[node_id.0].clone()))
            .collect();
        Ok(ExecutableGraph { plan, nodes })
    }
}

impl OperatorNode {
    fn input_types_len(&self) -> usize {
        self.descriptor.input_types.len()
    }
}

fn operator_matches_kind(kind: StreamNodeKind, operator: &Operator) -> bool {
    matches!(
        (kind, operator),
        (StreamNodeKind::Source, Operator::Source(_))
            | (StreamNodeKind::Source, Operator::IteratorSource(_))
            | (StreamNodeKind::Source, Operator::PollingSource(_))
            | (StreamNodeKind::Source, Operator::RichBoundedSource(_))
            | (StreamNodeKind::Map, Operator::Map(_))
            | (StreamNodeKind::Map, Operator::RichMap(_))
            | (StreamNodeKind::FlatMap, Operator::FlatMap(_))
            | (StreamNodeKind::FlatMap, Operator::RichFlatMap(_))
            | (StreamNodeKind::Filter, Operator::Filter(_))
            | (StreamNodeKind::Filter, Operator::RichFilter(_))
            | (StreamNodeKind::KeyBy, Operator::Map(_))
            | (StreamNodeKind::KeyGroupPartition, Operator::Map(_))
            | (StreamNodeKind::Reduce, Operator::Reduce(_))
            | (StreamNodeKind::WindowReduce, Operator::WindowReduce(_))
            | (StreamNodeKind::WindowAggregate, Operator::WindowReduce(_))
            | (StreamNodeKind::SideOutput, Operator::SideOutput(_))
            | (StreamNodeKind::Union, Operator::Union)
            | (StreamNodeKind::Sink, Operator::Sink { .. })
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn no_op_sink<T: 'static>(builder: &mut GraphBuilder, parent: StreamNodeId) -> StreamNodeId {
        builder.add_sink::<T>(
            parent,
            Arc::new(|| Ok(())),
            Arc::new(|_| Ok(())),
            Arc::new(|| Ok(())),
        )
    }

    fn validation_error(builder: &GraphBuilder) -> GraphValidationError {
        match builder.executable_graph() {
            Err(error) => error,
            Ok(_) => panic!("expected the graph to be rejected"),
        }
    }

    #[test]
    fn graph_without_a_sink_is_rejected() {
        let mut builder = GraphBuilder::new();
        builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));

        assert_eq!(validation_error(&builder), GraphValidationError::NoSinks);
    }

    #[test]
    fn graph_without_a_source_on_the_sink_path_is_rejected() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let union = builder.add_union::<i32>(vec![source, source]);
        no_op_sink::<i32>(&mut builder, union);
        builder.nodes[union.index()].parents = vec![union, union];

        assert_eq!(validation_error(&builder), GraphValidationError::NoSources);
    }

    #[test]
    fn graph_with_a_cycle_is_rejected() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let union = builder.add_union::<i32>(vec![source, source]);
        let map = builder.add_map::<i32, i32>(union, Arc::new(|_| Ok(Arc::new(0_i32))));
        no_op_sink::<i32>(&mut builder, map);
        builder.nodes[union.index()].parents[1] = map;

        assert_eq!(validation_error(&builder), GraphValidationError::Cycle);
    }

    #[test]
    fn graph_with_an_invalid_input_arity_is_rejected() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let map = builder.add_map::<i32, i64>(source, Arc::new(|_| Ok(Arc::new(0_i64))));
        no_op_sink::<i64>(&mut builder, map);
        builder.nodes[map.index()].parents.clear();

        assert_eq!(
            validation_error(&builder),
            GraphValidationError::InvalidInputArity {
                node_id: map,
                kind: StreamNodeKind::Map,
                expected: "exactly one input",
                actual: 0,
            }
        );
    }

    #[test]
    fn graph_with_a_missing_input_node_is_rejected() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let sink = no_op_sink::<i32>(&mut builder, source);
        builder.nodes[sink.index()].parents[0] = StreamNodeId(usize::MAX);

        assert_eq!(
            validation_error(&builder),
            GraphValidationError::InvalidNodeId {
                node_id: StreamNodeId(usize::MAX),
            }
        );
    }

    #[test]
    fn graph_with_a_mismatched_input_type_is_rejected() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let filter = builder.add_filter::<i32>(source, Arc::new(|_| Ok(true)));
        no_op_sink::<i32>(&mut builder, filter);
        builder.nodes[filter.index()].input_type_ids[0] = TypeId::of::<String>();
        builder.nodes[filter.index()].descriptor.input_types[0] = type_name::<String>();

        assert_eq!(
            validation_error(&builder),
            GraphValidationError::InputTypeMismatch {
                node_id: filter,
                input_index: 0,
                source_type: type_name::<i32>(),
                target_type: type_name::<String>(),
            }
        );
    }

    #[test]
    fn side_output_selection_still_validates_its_parent_main_type() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let side = builder.add_side_output::<bool, String>(source, "side".to_owned());
        no_op_sink::<String>(&mut builder, side);
        assert_eq!(
            validation_error(&builder),
            GraphValidationError::InputTypeMismatch {
                node_id: side,
                input_index: 0,
                source_type: type_name::<i32>(),
                target_type: type_name::<bool>(),
            }
        );
    }

    #[test]
    fn unused_conflicting_side_output_selections_do_not_affect_the_active_graph() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        builder.register_side_output::<String>(source, "side".to_owned());
        let active = builder.add_side_output::<i32, String>(source, "side".to_owned());
        no_op_sink::<String>(&mut builder, active);
        let unused = builder.add_side_output::<i32, bool>(source, "side".to_owned());
        let graph = builder.executable_graph().unwrap();
        assert!(graph.nodes.contains_key(&active));
        assert!(!graph.nodes.contains_key(&unused));
    }

    #[test]
    fn graph_with_inconsistent_type_metadata_is_rejected() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let sink = no_op_sink::<i32>(&mut builder, source);
        builder.nodes[sink.index()].descriptor.input_types.clear();

        assert_eq!(
            validation_error(&builder),
            GraphValidationError::InvalidTypeMetadata { node_id: sink }
        );
    }

    #[test]
    fn graph_with_an_inconsistent_type_name_is_rejected() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let filter = builder.add_filter::<i32>(source, Arc::new(|_| Ok(true)));
        no_op_sink::<i32>(&mut builder, filter);
        builder.nodes[filter.index()].descriptor.input_types[0] = type_name::<String>();

        assert_eq!(
            validation_error(&builder),
            GraphValidationError::InputTypeMismatch {
                node_id: filter,
                input_index: 0,
                source_type: type_name::<i32>(),
                target_type: type_name::<String>(),
            }
        );
    }

    #[test]
    fn graph_with_a_node_id_mismatch_is_rejected() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let filter = builder.add_filter::<i32>(source, Arc::new(|_| Ok(true)));
        no_op_sink::<i32>(&mut builder, filter);
        builder.nodes[filter.index()].descriptor.id = StreamNodeId(99);

        assert_eq!(
            validation_error(&builder),
            GraphValidationError::NodeIdMismatch {
                expected: filter,
                actual: StreamNodeId(99),
            }
        );
    }

    #[test]
    fn graph_with_a_mismatched_operator_implementation_is_rejected() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let filter = builder.add_filter::<i32>(source, Arc::new(|_| Ok(true)));
        no_op_sink::<i32>(&mut builder, filter);
        builder.nodes[filter.index()].operator = Operator::Map(Arc::new(|_| Ok(Arc::new(2_i32))));

        assert_eq!(
            validation_error(&builder),
            GraphValidationError::OperatorKindMismatch { node_id: filter }
        );
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Local bounded and polling graph execution and per-node record counts.

use std::collections::HashMap;
use std::fmt;
use std::hash::{BuildHasherDefault, Hasher};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;

use flink_rs_core::{
    RecordAttributes, StatusWatermarkValve, Watermark, WatermarkStatus, WatermarkValveOutput,
};

use crate::graph::{
    BatchError, ExecutableGraph, IncrementalFactoryFn, IncrementalOperator, IncrementalOutput,
    Operator, OperatorNode, OperatorOutput, PartitionFn, ProcessingTimeSnapshots, RichSourceFn,
    RuntimeEvent, RuntimePollingSource, RuntimeRecord, RuntimeRichBoundedSource, RuntimeSourcePoll,
    SinkCallbacks, SinkFactoryFn, StreamNodeId, StreamNodeKind,
};
use crate::stream::finish_bounded_source;
use crate::{ExecutionPlan, GraphValidationError};

mod errors;

mod linear_dispatch;
use self::linear_dispatch::*;

mod dispatch;
use self::dispatch::*;

mod batch_ops;
use self::batch_ops::*;

mod transforms;
use self::transforms::*;

mod polling;
use self::polling::*;

mod subtasks;
use self::subtasks::*;

mod lifecycle;
use self::lifecycle::*;

mod incremental;
use self::incremental::*;

mod bounded;
use self::bounded::*;

mod union;
use self::union::*;
pub use errors::{ExecutionError, OperatorStage};

/// Counts records entering and leaving one operator during a job execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NodeMetrics {
    node_id: StreamNodeId,
    records_in: usize,
    records_out: usize,
    late_records_dropped: usize,
}

impl NodeMetrics {
    /// Returns the operator node these counts describe.
    pub const fn node_id(self) -> StreamNodeId {
        self.node_id
    }

    /// Returns the number of input records consumed by the operator.
    pub const fn records_in(self) -> usize {
        self.records_in
    }

    /// Returns the number of output records emitted by the operator.
    pub const fn records_out(self) -> usize {
        self.records_out
    }

    /// Returns the number of window records dropped after allowed lateness.
    pub const fn late_records_dropped(self) -> usize {
        self.late_records_dropped
    }
}

/// Plan and record counts from one successful local execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ExecutionReport {
    plan: ExecutionPlan,
    node_metrics: Vec<NodeMetrics>,
}

impl ExecutionReport {
    /// Returns the validated plan that was executed.
    pub fn plan(&self) -> &ExecutionPlan {
        &self.plan
    }

    /// Returns per-node record counts in topological order.
    pub fn node_metrics(&self) -> &[NodeMetrics] {
        &self.node_metrics
    }

    /// Returns the metrics for a graph node, if it was part of this execution.
    pub fn metrics_for(&self, node_id: StreamNodeId) -> Option<NodeMetrics> {
        self.node_metrics
            .iter()
            .copied()
            .find(|metrics| metrics.node_id == node_id)
    }
}

pub(crate) fn execute(graph: ExecutableGraph) -> Result<ExecutionReport, ExecutionError> {
    if supports_incremental_graph(&graph) {
        return execute_incremental_graph(graph);
    }
    execute_bounded(graph)
}

// Keep the batch executor as a fallback when a future operator lacks incremental support.
fn supports_incremental_graph(graph: &ExecutableGraph) -> bool {
    graph.nodes.values().all(|node| match &node.operator {
        Operator::Source(_)
        | Operator::IteratorSource(_)
        | Operator::PollingSource(_)
        | Operator::RichBoundedSource(_)
        | Operator::Map(_)
        | Operator::KeyGroupPartition { .. }
        | Operator::RebalancePartition { .. }
        | Operator::FlatMap(_)
        | Operator::Filter(_)
        | Operator::RichMap(_)
        | Operator::RichFlatMap(_)
        | Operator::RichFilter(_)
        | Operator::Reduce(_)
        | Operator::WindowReduce(_)
        | Operator::SideOutput(_)
        | Operator::Union
        | Operator::Sink { .. }
        | Operator::ParallelSink(_) => true,
    })
}

fn bounded_records_in(
    node: &OperatorNode,
    inputs: &[&OperatorOutput],
) -> Result<usize, ExecutionError> {
    if let Operator::SideOutput(tag_id) = &node.operator {
        Ok(record_count(&side_output_events(node, inputs[0], tag_id)?))
    } else {
        inputs
            .iter()
            .try_fold(0usize, |total, output| {
                total.checked_add(record_count(&output.main))
            })
            .ok_or(ExecutionError::RecordCountOverflow {
                node_id: node.descriptor.id,
            })
    }
}

fn dispatch_bounded_operator(
    node: &OperatorNode,
    input_outputs: &[&OperatorOutput],
    parallelism: usize,
) -> Result<OperatorOutput, ExecutionError> {
    let output = match &node.operator {
        Operator::Source(source) => OperatorOutput::main(run_source(node, source)?),
        Operator::IteratorSource(source) => {
            let events = callback(
                node,
                OperatorStage::Process,
                None,
                || Ok(source().collect()),
            )?;
            OperatorOutput::main(finish_bounded_source(events))
        }
        Operator::RichBoundedSource(source) => {
            OperatorOutput::main(run_rich_bounded_source(node, source)?)
        }
        Operator::PollingSource(_) => {
            return Err(ExecutionError::UnsupportedPollingGraph {
                reason: "polling sources require the incremental polling executor",
            });
        }
        Operator::Map(mapper) => {
            OperatorOutput::main(run_map(node, &input_outputs[0].main, mapper)?)
        }
        Operator::KeyGroupPartition {
            assign,
            parallelism,
        } => OperatorOutput::main(run_key_group_partition(
            node,
            &input_outputs[0].main,
            assign,
            *parallelism,
            0,
        )?),
        Operator::RebalancePartition { parallelism } => {
            let events = &input_outputs[0].main;
            let input_parallelism = events
                .iter()
                .filter_map(|event| match event {
                    RuntimeEvent::Record(record) => record.subtask.checked_add(1),
                    _ => None,
                })
                .max()
                .unwrap_or(1);
            let mut state = RoundRobinPartitionState::new(input_parallelism, *parallelism);
            OperatorOutput::main(run_round_robin_partition(node, events, &mut state, 0)?)
        }
        Operator::FlatMap(mapper) => {
            OperatorOutput::main(run_flat_map(node, &input_outputs[0].main, mapper)?)
        }
        Operator::Filter(predicate) => {
            OperatorOutput::main(run_filter(node, &input_outputs[0].main, predicate)?)
        }
        Operator::Reduce(reducer)
        | Operator::WindowReduce(reducer)
        | Operator::RichMap(reducer)
        | Operator::RichFlatMap(reducer)
        | Operator::RichFilter(reducer) => {
            run_incremental_batch(node, &input_outputs[0].main, reducer)?
        }
        Operator::SideOutput(tag_id) => {
            OperatorOutput::main(side_output_events(node, input_outputs[0], tag_id)?)
        }
        Operator::Union => OperatorOutput::main(run_union(node, input_outputs)?),
        Operator::Sink {
            open,
            invoke,
            close,
        } => {
            run_sink(node, &input_outputs[0].main, open, invoke, close)?;
            OperatorOutput::default()
        }
        Operator::ParallelSink(factory) => {
            run_parallel_sink_batch(node, &input_outputs[0].main, parallelism, factory)?;
            OperatorOutput::default()
        }
    };
    Ok(output)
}

#[derive(Clone, Copy, Default)]
struct NodeCounters {
    records_in: usize,
    records_out: usize,
    late_records_dropped: usize,
}

type ExecutionCounters =
    HashMap<StreamNodeId, NodeCounters, BuildHasherDefault<ExecutionCounterHasher>>;

struct ParallelSinkInstances {
    instances: Vec<SinkCallbacks>,
    opened: usize,
}

impl ParallelSinkInstances {
    fn new(
        node: &OperatorNode,
        parallelism: usize,
        factory: &SinkFactoryFn,
    ) -> Result<Self, ExecutionError> {
        let mut instances = Vec::with_capacity(parallelism);
        for subtask in 0..parallelism {
            instances.push(callback(node, OperatorStage::Process, None, || {
                Ok(factory(subtask))
            })?);
        }
        Ok(Self {
            instances,
            opened: 0,
        })
    }

    fn open_next(&mut self, node: &OperatorNode) -> Result<(), ExecutionError> {
        let instance = &self.instances[self.opened];
        callback(node, OperatorStage::Open, None, || (instance.open)())?;
        self.opened += 1;
        Ok(())
    }

    fn invoke(
        &self,
        node: &OperatorNode,
        record: &RuntimeRecord,
        record_index: usize,
    ) -> Result<(), ExecutionError> {
        let Some(instance) = self.instances.get(record.subtask) else {
            return Err(operator_failure(
                node,
                Some(record_index),
                format!(
                    "record routes to subtask {}, but this sink has {} subtasks",
                    record.subtask,
                    self.instances.len()
                ),
            ));
        };
        callback(node, OperatorStage::Process, Some(record_index), || {
            (instance.invoke)(record)
        })
    }

    fn close_opened(&mut self, node: &OperatorNode) -> Vec<ExecutionError> {
        let mut errors = Vec::new();
        while self.opened > 0 {
            self.opened -= 1;
            let instance = &self.instances[self.opened];
            if let Err(error) = callback(node, OperatorStage::Close, None, || (instance.close)()) {
                errors.push(error);
            }
        }
        errors.reverse();
        errors
    }
}

struct IncrementalOperators {
    operators: NodeTable<Box<dyn IncrementalOperator>>,
    rebalance: NodeTable<RoundRobinPartitionState>,
    sinks: NodeTable<ParallelSinkInstances>,
}

impl IncrementalOperators {
    fn for_order(order: &[StreamNodeId]) -> Self {
        Self {
            operators: NodeTable::for_order(order),
            rebalance: NodeTable::for_order(order),
            sinks: NodeTable::for_order(order),
        }
    }

    fn get(&self, index: usize) -> Option<&(dyn IncrementalOperator + '_)> {
        self.operators.get(index).map(Box::as_ref)
    }

    fn get_mut<'a>(
        &'a mut self,
        index: usize,
    ) -> Option<&'a mut (dyn IncrementalOperator + 'static)> {
        match self.operators.get_mut(index) {
            Some(operator) => Some(&mut **operator),
            None => None,
        }
    }

    fn insert(&mut self, index: usize, operator: Box<dyn IncrementalOperator>) {
        self.operators.insert(index, operator);
    }

    fn insert_rebalance(&mut self, index: usize, state: RoundRobinPartitionState) {
        self.rebalance.insert(index, state);
    }

    fn rebalance_mut(&mut self, index: usize) -> Option<&mut RoundRobinPartitionState> {
        self.rebalance.get_mut(index)
    }

    fn insert_sinks(&mut self, index: usize, sinks: ParallelSinkInstances) {
        self.sinks.insert(index, sinks);
    }

    fn sinks_mut(&mut self, index: usize) -> Option<&mut ParallelSinkInstances> {
        self.sinks.get_mut(index)
    }
}

struct NodeTable<T> {
    slots: NodeTableSlots<T>,
}

enum NodeTableSlots<T> {
    Dense(Vec<Option<T>>),
    Sparse(HashMap<usize, T>),
}

impl<T> NodeTable<T> {
    fn for_order(order: &[StreamNodeId]) -> Self {
        let max_index = order.iter().map(|node_id| node_id.index()).max();
        Self::for_layout(order.len(), max_index)
    }

    fn for_layout(node_count: usize, max_index: Option<usize>) -> Self {
        let dense_len = match max_index {
            Some(index) => index.checked_add(1),
            None => Some(0),
        };
        if let Some(len) = dense_len {
            // Keep widely spaced graph ids from allocating oversized vectors.
            if len <= node_count.saturating_mul(2) {
                let mut slots = Vec::with_capacity(len);
                slots.resize_with(len, || None);
                return Self {
                    slots: NodeTableSlots::Dense(slots),
                };
            }
        }
        Self {
            slots: NodeTableSlots::Sparse(HashMap::new()),
        }
    }

    fn get(&self, index: usize) -> Option<&T> {
        match &self.slots {
            NodeTableSlots::Dense(slots) => slots.get(index).and_then(Option::as_ref),
            NodeTableSlots::Sparse(slots) => slots.get(&index),
        }
    }

    fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        match &mut self.slots {
            NodeTableSlots::Dense(slots) => slots.get_mut(index).and_then(Option::as_mut),
            NodeTableSlots::Sparse(slots) => slots.get_mut(&index),
        }
    }

    fn insert(&mut self, index: usize, value: T) -> Option<T> {
        match &mut self.slots {
            NodeTableSlots::Dense(slots) => slots
                .get_mut(index)
                .expect("node id from execution order fits the dense node table")
                .replace(value),
            NodeTableSlots::Sparse(slots) => slots.insert(index, value),
        }
    }
}

#[derive(Default)]
struct ExecutionCounterHasher(u64);

impl Hasher for ExecutionCounterHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut hash = 0xcbf29ce484222325u64;
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        self.0 = hash;
    }

    fn write_usize(&mut self, value: usize) {
        self.0 = value as u64;
    }
}

// Bound blocking so other sources and processing-time timers get regular turns.
const MULTI_SOURCE_POLL_INTERVAL: Duration = Duration::from_millis(10);

enum IncrementalSource {
    Polling(Box<dyn RuntimePollingSource>),
    RichBounded(Box<dyn RuntimeRichBoundedSource>),
    Bounded {
        events: Vec<RuntimeEvent>,
        next_event: usize,
    },
    Iterator {
        events: Box<dyn Iterator<Item = RuntimeEvent> + Send>,
        emitted_final_watermark: bool,
    },
}

impl IncrementalSource {
    fn poll_next(&mut self, max_wait: Option<Duration>) -> Result<RuntimeSourcePoll, String> {
        match self {
            Self::Polling(source) => source.poll_next(max_wait),
            Self::RichBounded(_) => Err("rich bounded source has not been run".to_owned()),
            Self::Bounded { events, next_event } => {
                let Some(event) = events.get(*next_event) else {
                    return Ok(RuntimeSourcePoll::Finished);
                };
                *next_event += 1;
                Ok(RuntimeSourcePoll::Event(event.clone()))
            }
            Self::Iterator {
                events,
                emitted_final_watermark,
            } => {
                if let Some(event) = events.next() {
                    return Ok(RuntimeSourcePoll::Event(event));
                }
                if !*emitted_final_watermark {
                    *emitted_final_watermark = true;
                    return Ok(RuntimeSourcePoll::Event(RuntimeEvent::Watermark(
                        Watermark::MAX,
                    )));
                }
                Ok(RuntimeSourcePoll::Finished)
            }
        }
    }

    fn needs_runtime_completion(&self) -> bool {
        matches!(self, Self::Polling(_))
    }

    fn close(&mut self) -> Result<(), String> {
        match self {
            Self::Polling(source) => source.close(),
            Self::RichBounded(source) => source.close(),
            Self::Bounded { .. } => Ok(()),
            Self::Iterator { .. } => Ok(()),
        }
    }

    fn open(&mut self) -> Result<(), String> {
        match self {
            Self::Polling(source) => source.open(),
            Self::RichBounded(source) => source.open(),
            Self::Bounded { .. } => Ok(()),
            Self::Iterator { .. } => Ok(()),
        }
    }
}

struct IncrementalSourceState {
    node_id: StreamNodeId,
    order_index: usize,
    source: IncrementalSource,
    status: WatermarkStatus,
    finished: bool,
    closed: bool,
}

type PollingTimerSnapshots = HashMap<StreamNodeId, ProcessingTimeSnapshots>;

fn build_incremental_source(
    node: &OperatorNode,
) -> Result<Option<IncrementalSource>, ExecutionError> {
    let source = match &node.operator {
        Operator::Source(factory) => Some(IncrementalSource::Bounded {
            events: run_source(node, factory)?,
            next_event: 0,
        }),
        Operator::IteratorSource(factory) => {
            let events = callback(node, OperatorStage::Process, None, || Ok(factory()))?;
            Some(IncrementalSource::Iterator {
                events,
                emitted_final_watermark: false,
            })
        }
        Operator::PollingSource(factory) => {
            let factory = Arc::clone(factory);
            let source = callback(node, OperatorStage::Process, None, || Ok(factory()))?;
            Some(IncrementalSource::Polling(source))
        }
        Operator::RichBoundedSource(factory) => {
            let factory = Arc::clone(factory);
            let source = callback(node, OperatorStage::Process, None, || Ok(factory()))?;
            Some(IncrementalSource::RichBounded(source))
        }
        _ => None,
    };
    Ok(source)
}

fn incremental_graph_order(graph: &ExecutableGraph) -> Result<Vec<StreamNodeId>, ExecutionError> {
    let order = graph.plan.topological_order();
    if order.len() < 2 {
        return Err(unsupported_incremental_graph());
    }

    let mut source_count = 0;
    let mut sink_count = 0;
    for node_id in order {
        let node = graph
            .nodes
            .get(node_id)
            .expect("plan references present nodes");
        let supported = match &node.operator {
            Operator::PollingSource(_) | Operator::RichBoundedSource(_) => {
                source_count += 1;
                node.parents.is_empty()
            }
            Operator::Source(_) | Operator::IteratorSource(_) => {
                source_count += 1;
                node.parents.is_empty()
            }
            Operator::Map(_)
            | Operator::KeyGroupPartition { .. }
            | Operator::RebalancePartition { .. }
            | Operator::FlatMap(_)
            | Operator::Filter(_)
            | Operator::RichMap(_)
            | Operator::RichFlatMap(_)
            | Operator::RichFilter(_)
            | Operator::Reduce(_)
            | Operator::WindowReduce(_)
            | Operator::SideOutput(_) => node.parents.len() == 1,
            Operator::Union => node.parents.len() >= 2,
            Operator::Sink { .. } | Operator::ParallelSink(_) => {
                sink_count += 1;
                node.parents.len() == 1
            }
        };
        if !supported {
            return Err(unsupported_incremental_graph());
        }
    }

    if source_count == 0 || sink_count == 0 {
        return Err(unsupported_incremental_graph());
    }

    Ok(order.to_vec())
}

fn unsupported_incremental_graph() -> ExecutionError {
    ExecutionError::UnsupportedPollingGraph {
        reason: "incremental execution requires supported source, transform, union, and sink nodes",
    }
}

fn poll_incremental_source(
    source: &mut IncrementalSourceState,
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    max_wait: Option<Duration>,
) -> Result<RuntimeSourcePoll, ExecutionError> {
    let node = nodes
        .get(&source.node_id)
        .expect("validated incremental source node");
    callback(node, OperatorStage::Process, None, || {
        source.source.poll_next(max_wait)
    })
}

fn add_incremental_mapped_record(
    counters: &mut ExecutionCounters,
    node_id: StreamNodeId,
) -> Result<usize, ExecutionError> {
    // Maps are one-to-one, and a failed map returns no execution report.
    let metrics = counters.entry(node_id).or_default();
    let record_index = metrics.records_in;
    let records_in = record_index
        .checked_add(1)
        .ok_or(ExecutionError::RecordCountOverflow { node_id })?;
    let records_out = metrics
        .records_out
        .checked_add(1)
        .ok_or(ExecutionError::RecordCountOverflow { node_id })?;
    metrics.records_in = records_in;
    metrics.records_out = records_out;
    Ok(record_index)
}

fn add_incremental_output_metrics(
    node_id: StreamNodeId,
    output: &OperatorOutput,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    let records_out = record_count(&output.main);
    if records_out == 0 && output.late_records_dropped == 0 {
        return Ok(());
    }
    let metrics = counters.entry(node_id).or_default();
    metrics.records_out = metrics
        .records_out
        .checked_add(records_out)
        .ok_or(ExecutionError::RecordCountOverflow { node_id })?;
    metrics.late_records_dropped = metrics
        .late_records_dropped
        .saturating_add(output.late_records_dropped);
    Ok(())
}

fn add_incremental_records_in(
    counters: &mut ExecutionCounters,
    node_id: StreamNodeId,
    count: usize,
) -> Result<usize, ExecutionError> {
    let metrics = counters.entry(node_id).or_default();
    let first_record_index = metrics.records_in;
    metrics.records_in = metrics
        .records_in
        .checked_add(count)
        .ok_or(ExecutionError::RecordCountOverflow { node_id })?;
    Ok(first_record_index)
}

fn emit_incremental_output(
    output: crate::graph::IncrementalOutput,
    producer_index: usize,
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut IncrementalOperators,
    union_states: &mut HashMap<StreamNodeId, UnionEventMerger>,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    process_incremental_output(
        output.output,
        producer_index,
        order,
        nodes,
        operators,
        union_states,
        counters,
    )
}

fn normalize_polling_source_event(
    event: RuntimeEvent,
    status: &mut flink_rs_core::WatermarkStatus,
) -> Vec<RuntimeEvent> {
    match event {
        RuntimeEvent::WatermarkStatus(next) if next == *status => Vec::new(),
        RuntimeEvent::WatermarkStatus(next) => {
            *status = next;
            vec![RuntimeEvent::WatermarkStatus(next)]
        }
        event @ (RuntimeEvent::Record(_) | RuntimeEvent::Watermark(_)) if status.is_idle() => {
            *status = flink_rs_core::WatermarkStatus::Active;
            vec![
                RuntimeEvent::WatermarkStatus(flink_rs_core::WatermarkStatus::Active),
                event,
            ]
        }
        event => vec![event],
    }
}

fn timer_wait(deadline: i64, current_time: i64) -> Duration {
    let milliseconds = (i128::from(deadline) - i128::from(current_time)).max(0);
    Duration::from_millis(u64::try_from(milliseconds).unwrap_or(u64::MAX))
}

fn run_incremental_call(
    node: &OperatorNode,
    operation: impl FnOnce() -> Result<crate::graph::IncrementalOutput, BatchError>,
) -> Result<crate::graph::IncrementalOutput, ExecutionError> {
    run_incremental_call_with_record_index(node, None, operation)
}

fn run_incremental_call_with_record_index(
    node: &OperatorNode,
    record_index: Option<usize>,
    operation: impl FnOnce() -> Result<crate::graph::IncrementalOutput, BatchError>,
) -> Result<crate::graph::IncrementalOutput, ExecutionError> {
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(output)) => Ok(output),
        Ok(Err(error)) => Err(operator_failure(node, error.record_index, error.message)),
        Err(payload) => Err(operator_failure(node, record_index, panic_message(payload))),
    }
}

fn operator_failure(
    node: &OperatorNode,
    record_index: Option<usize>,
    message: impl Into<String>,
) -> ExecutionError {
    ExecutionError::OperatorFailed {
        node_id: node.descriptor.id,
        operator: node.descriptor.name.clone(),
        stage: OperatorStage::Process,
        record_index,
        message: message.into(),
    }
}

fn append_operator_output(target: &mut OperatorOutput, mut next: OperatorOutput) {
    target.main.append(&mut next.main);
    target.late_records_dropped = target
        .late_records_dropped
        .saturating_add(next.late_records_dropped);
    for (tag_id, mut events) in next.side_outputs {
        target
            .side_outputs
            .entry(tag_id)
            .or_default()
            .append(&mut events);
    }
}

fn mapped_record(
    node: &OperatorNode,
    value: crate::graph::SharedValue,
    timestamp: Option<i64>,
    input_subtask: usize,
) -> RuntimeRecord {
    let subtask = if node.descriptor.kind == StreamNodeKind::KeyBy {
        0
    } else {
        input_subtask
    };
    RuntimeRecord::new(value, timestamp).with_subtask(subtask)
}

fn side_output_events(
    node: &OperatorNode,
    input: &OperatorOutput,
    tag_id: &str,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let events = input.side_outputs.get(tag_id).cloned().unwrap_or_else(|| {
        input
            .main
            .iter()
            .filter(|event| !matches!(event, RuntimeEvent::Record(_)))
            .cloned()
            .collect()
    });
    for event in &events {
        if let RuntimeEvent::Record(record) = event {
            if Some(record.value.as_ref().type_id()) != node.output_type_id {
                return Err(operator_failure(
                    node,
                    None,
                    format!(
                        "side output `{tag_id}` value does not match {}",
                        node.descriptor.output_type.unwrap_or("unknown")
                    ),
                ));
            }
        }
    }
    Ok(events)
}

fn run_sink(
    node: &OperatorNode,
    input: &[RuntimeEvent],
    open: &crate::graph::SinkOpenFn,
    invoke: &crate::graph::SinkFn,
    close: &crate::graph::SinkCloseFn,
) -> Result<(), ExecutionError> {
    callback(node, OperatorStage::Open, None, || open())?;

    let mut process_result = Ok(());
    let mut record_index = 0;
    for event in input {
        let RuntimeEvent::Record(record) = event else {
            continue;
        };
        match callback(node, OperatorStage::Process, Some(record_index), || {
            invoke(record)
        }) {
            Ok(()) => {}
            Err(error) => {
                process_result = Err(error);
                break;
            }
        }
        record_index += 1;
    }

    let close_result = callback(node, OperatorStage::Close, None, || close());
    with_cleanup_failures(process_result, close_result.err().into_iter().collect())
}

fn record_count(events: &[RuntimeEvent]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, RuntimeEvent::Record(_)))
        .count()
}

#[cfg(test)]
mod tests;

#[derive(Default)]
struct CollectedWatermarks(Vec<RuntimeEvent>);

impl WatermarkValveOutput for CollectedWatermarks {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.0.push(RuntimeEvent::Watermark(watermark));
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) {
        self.0.push(RuntimeEvent::WatermarkStatus(status));
    }
}

fn callback<T>(
    node: &OperatorNode,
    stage: OperatorStage,
    record_index: Option<usize>,
    callback: impl FnOnce() -> Result<T, String>,
) -> Result<T, ExecutionError> {
    let result = catch_unwind(AssertUnwindSafe(callback)).map_err(panic_message);
    match result {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(message)) | Err(message) => Err(ExecutionError::OperatorFailed {
            node_id: node.descriptor.id,
            operator: node.descriptor.name.clone(),
            stage,
            record_index,
            message,
        }),
    }
}

fn panic_message(payload: Box<dyn std::any::Any + Send>) -> String {
    if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else {
        "operator panicked with a non-string payload".to_owned()
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Bounded local graph execution and per-node record counts.

use std::collections::HashMap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;

use flink_rs_core::{
    RecordAttributes, StatusWatermarkValve, Watermark, WatermarkStatus, WatermarkValveOutput,
};

use crate::graph::{
    BatchError, BatchFn, ExecutableGraph, IncrementalFactoryFn, IncrementalOperator, Operator,
    OperatorNode, OperatorOutput, RuntimeEvent, RuntimeRecord, RuntimeSourcePoll, StreamNodeId,
};
use crate::{ExecutionPlan, GraphValidationError};

/// The lifecycle stage in which a local operator failed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OperatorStage {
    /// The operator's open callback failed.
    Open,
    /// The operator failed while processing a source or record.
    Process,
    /// The operator's close callback failed.
    Close,
}

impl fmt::Display for OperatorStage {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Open => write!(formatter, "open"),
            Self::Process => write!(formatter, "process"),
            Self::Close => write!(formatter, "close"),
        }
    }
}

/// An error encountered while validating or executing a stream graph.
#[derive(Debug)]
pub enum ExecutionError {
    /// The environment's graph could not be translated into a valid plan.
    InvalidGraph(GraphValidationError),
    /// Another execution using this environment is already running.
    ExecutionAlreadyRunning,
    /// The environment's execution guard was poisoned by a panic.
    ExecutionLockPoisoned,
    /// An operator returned an error or panicked during execution.
    OperatorFailed {
        /// The failed operator's graph node.
        node_id: StreamNodeId,
        /// The operator's display name.
        operator: String,
        /// The lifecycle stage in which the failure occurred.
        stage: OperatorStage,
        /// The zero-based record index, if the failure occurred for a record.
        record_index: Option<usize>,
        /// The operator error or panic message.
        message: String,
    },
    /// A validated operator's upstream output was missing during execution.
    MissingInput {
        /// The node whose input could not be found.
        node_id: StreamNodeId,
        /// The missing upstream node.
        input_id: StreamNodeId,
    },
    /// The number of records entering an operator exceeds `usize`.
    RecordCountOverflow {
        /// The node whose input count overflowed.
        node_id: StreamNodeId,
    },
    /// A multi-input watermark valve rejected an input event.
    WatermarkValveFailed {
        /// The union node whose input was rejected.
        node_id: StreamNodeId,
        /// The valve error.
        message: String,
    },
    /// A polling source is connected to a graph shape that does not support incremental execution.
    UnsupportedPollingGraph {
        /// The reason incremental execution cannot run this graph.
        reason: &'static str,
    },
}

impl fmt::Display for ExecutionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidGraph(error) => write!(formatter, "invalid stream graph: {error}"),
            Self::ExecutionAlreadyRunning => {
                write!(
                    formatter,
                    "this execution environment is already running a job"
                )
            }
            Self::ExecutionLockPoisoned => {
                write!(formatter, "the execution environment lock is poisoned")
            }
            Self::OperatorFailed {
                node_id,
                operator,
                stage,
                record_index,
                message,
            } => {
                write!(formatter, "{operator} node {node_id} failed during {stage}")?;
                if let Some(record_index) = record_index {
                    write!(formatter, " for record {record_index}")?;
                }
                write!(formatter, ": {message}")
            }
            Self::MissingInput { node_id, input_id } => write!(
                formatter,
                "node {node_id} is missing output from upstream node {input_id}"
            ),
            Self::RecordCountOverflow { node_id } => {
                write!(formatter, "input record count overflowed at node {node_id}")
            }
            Self::WatermarkValveFailed { node_id, message } => {
                write!(
                    formatter,
                    "watermark valve at node {node_id} failed: {message}"
                )
            }
            Self::UnsupportedPollingGraph { reason } => {
                write!(formatter, "polling source graph is unsupported: {reason}")
            }
        }
    }
}

impl std::error::Error for ExecutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidGraph(error) => Some(error),
            Self::ExecutionAlreadyRunning
            | Self::ExecutionLockPoisoned
            | Self::OperatorFailed { .. }
            | Self::MissingInput { .. }
            | Self::RecordCountOverflow { .. }
            | Self::WatermarkValveFailed { .. }
            | Self::UnsupportedPollingGraph { .. } => None,
        }
    }
}

impl From<GraphValidationError> for ExecutionError {
    fn from(error: GraphValidationError) -> Self {
        Self::InvalidGraph(error)
    }
}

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
    if graph
        .nodes
        .values()
        .any(|node| matches!(node.operator, Operator::PollingSource(_)))
    {
        return execute_polling_window_graph(graph);
    }
    execute_bounded(graph)
}

fn execute_bounded(graph: ExecutableGraph) -> Result<ExecutionReport, ExecutionError> {
    let ExecutableGraph { plan, nodes } = graph;
    let mut outputs = HashMap::<StreamNodeId, OperatorOutput>::with_capacity(nodes.len());
    let mut metrics = Vec::with_capacity(plan.topological_order().len());

    for node_id in plan.topological_order() {
        let node = nodes
            .get(node_id)
            .expect("validated execution plans only reference present nodes");
        let input_outputs = node
            .parents
            .iter()
            .map(|input_id| {
                outputs.get(input_id).ok_or(ExecutionError::MissingInput {
                    node_id: *node_id,
                    input_id: *input_id,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let records_in = if let Operator::SideOutput(tag_id) = &node.operator {
            record_count(&side_output_events(input_outputs[0], tag_id))
        } else {
            input_outputs
                .iter()
                .try_fold(0usize, |total, output| {
                    total.checked_add(record_count(&output.main))
                })
                .ok_or(ExecutionError::RecordCountOverflow { node_id: *node_id })?
        };

        let output = match &node.operator {
            Operator::Source(source) => OperatorOutput::main(run_source(node, source)?),
            Operator::PollingSource(_) => {
                return Err(ExecutionError::UnsupportedPollingGraph {
                    reason: "polling sources require the incremental window path",
                });
            }
            Operator::Map(mapper) => {
                OperatorOutput::main(run_map(node, &input_outputs[0].main, mapper)?)
            }
            Operator::FlatMap(mapper) => {
                OperatorOutput::main(run_flat_map(node, &input_outputs[0].main, mapper)?)
            }
            Operator::Filter(predicate) => {
                OperatorOutput::main(run_filter(node, &input_outputs[0].main, predicate)?)
            }
            Operator::Reduce(reducer) => run_batch(node, input_outputs[0], reducer)?,
            Operator::WindowReduce(reducer) => {
                run_incremental_batch(node, &input_outputs[0].main, reducer)?
            }
            Operator::SideOutput(tag_id) => {
                OperatorOutput::main(side_output_events(input_outputs[0], tag_id))
            }
            Operator::Union => OperatorOutput::main(run_union(node, &input_outputs)?),
            Operator::Sink {
                open,
                invoke,
                close,
            } => {
                run_sink(node, &input_outputs[0].main, open, invoke, close)?;
                OperatorOutput::default()
            }
        };

        metrics.push(NodeMetrics {
            node_id: *node_id,
            records_in,
            records_out: record_count(&output.main),
            late_records_dropped: output.late_records_dropped,
        });
        outputs.insert(*node_id, output);
    }

    Ok(ExecutionReport {
        plan,
        node_metrics: metrics,
    })
}

#[derive(Default)]
struct PollingWindowCounters {
    source_records_out: usize,
    key_records_in: usize,
    key_records_out: usize,
    window_records_in: usize,
    window_records_out: usize,
    late_records_dropped: usize,
    sink_records_in: usize,
}

fn execute_polling_window_graph(graph: ExecutableGraph) -> Result<ExecutionReport, ExecutionError> {
    let path = polling_window_graph_path(&graph)?;
    let source_node = graph.nodes.get(&path[0]).expect("validated source node");
    let key_node = graph.nodes.get(&path[1]).expect("validated key node");
    let window_node = graph.nodes.get(&path[2]).expect("validated window node");
    let sink_node = graph.nodes.get(&path[3]).expect("validated sink node");

    let (source_factory, key_selector, window_factory, open, invoke, close) = match (
        &source_node.operator,
        &key_node.operator,
        &window_node.operator,
        &sink_node.operator,
    ) {
        (
            Operator::PollingSource(source),
            Operator::Map(key_selector),
            Operator::WindowReduce(window),
            Operator::Sink {
                open,
                invoke,
                close,
            },
        ) => (
            Arc::clone(source),
            Arc::clone(key_selector),
            Arc::clone(window),
            Arc::clone(open),
            Arc::clone(invoke),
            Arc::clone(close),
        ),
        _ => unreachable!("polling graph path was validated"),
    };

    let mut source = callback(source_node, OperatorStage::Process, None, || {
        Ok(source_factory())
    })?;
    let mut window = window_factory();
    let polling_path = PollingWindowPath {
        key_node,
        window_node,
        sink_node,
        key_selector: &key_selector,
        sink: &invoke,
    };
    callback(sink_node, OperatorStage::Open, None, || open())?;

    let execution = (|| {
        let mut counters = PollingWindowCounters::default();
        let mut source_status = WatermarkStatus::Active;

        loop {
            // Refresh processing time before choosing a source wait. This also
            // fires timers that became due while downstream callbacks ran.
            let previous_deadline = window.next_processing_time_timer();
            let previous_time = window.current_processing_time();
            let timer_output = run_incremental_call(window_node, || window.on_processing_time())?;
            emit_window_output(timer_output, &polling_path, &mut counters)?;
            let current_time = window.current_processing_time();
            let next_deadline = window.next_processing_time_timer();
            if previous_deadline.is_some_and(|deadline| deadline <= previous_time)
                && next_deadline.is_some_and(|deadline| deadline <= current_time)
            {
                return Err(operator_failure(
                    window_node,
                    None,
                    "processing-time trigger repeatedly registered a due timer",
                ));
            }

            let max_wait = next_deadline.map(|deadline| timer_wait(deadline, current_time));
            let result = callback(source_node, OperatorStage::Process, None, || {
                source.poll_next(max_wait)
            })?;

            match result {
                RuntimeSourcePoll::Event(event) => {
                    let Some(event) = normalize_polling_source_event(event, &mut source_status)
                    else {
                        continue;
                    };
                    if matches!(event, RuntimeEvent::Record(_)) {
                        increment_record_count(
                            &mut counters.source_records_out,
                            source_node.descriptor.id,
                        )?;
                    }
                    process_polling_window_event(
                        &event,
                        &polling_path,
                        window.as_mut(),
                        &mut counters,
                    )?;
                }
                RuntimeSourcePoll::Pending => {
                    let Some(waited) = max_wait else {
                        return Err(operator_failure(
                            source_node,
                            None,
                            "polling source returned Pending without a timeout",
                        ));
                    };
                    let before_wait = window.current_processing_time();
                    let timer_output =
                        run_incremental_call(window_node, || window.on_processing_time())?;
                    emit_window_output(timer_output, &polling_path, &mut counters)?;
                    if !waited.is_zero()
                        && window.current_processing_time() <= before_wait
                        && window.next_processing_time_timer().is_some()
                    {
                        return Err(operator_failure(
                            window_node,
                            None,
                            "processing-time clock did not advance while the source was idle",
                        ));
                    }
                }
                RuntimeSourcePoll::Finished => {
                    if source_status.is_idle() {
                        process_polling_window_event(
                            &RuntimeEvent::WatermarkStatus(WatermarkStatus::Active),
                            &polling_path,
                            window.as_mut(),
                            &mut counters,
                        )?;
                    }
                    process_polling_window_event(
                        &RuntimeEvent::Watermark(flink_rs_core::Watermark::MAX),
                        &polling_path,
                        window.as_mut(),
                        &mut counters,
                    )?;
                    let finish_output = run_incremental_call(window_node, || window.finish())?;
                    emit_window_output(finish_output, &polling_path, &mut counters)?;
                    return Ok(counters);
                }
            }
        }
    })();

    let close_result = callback(sink_node, OperatorStage::Close, None, || close());
    let counters = match execution {
        Ok(counters) => {
            close_result?;
            counters
        }
        Err(error) => {
            let _ = close_result;
            return Err(error);
        }
    };
    let metrics = vec![
        NodeMetrics {
            node_id: path[0],
            records_in: 0,
            records_out: counters.source_records_out,
            late_records_dropped: 0,
        },
        NodeMetrics {
            node_id: path[1],
            records_in: counters.key_records_in,
            records_out: counters.key_records_out,
            late_records_dropped: 0,
        },
        NodeMetrics {
            node_id: path[2],
            records_in: counters.window_records_in,
            records_out: counters.window_records_out,
            late_records_dropped: counters.late_records_dropped,
        },
        NodeMetrics {
            node_id: path[3],
            records_in: counters.sink_records_in,
            records_out: 0,
            late_records_dropped: 0,
        },
    ];

    Ok(ExecutionReport {
        plan: graph.plan,
        node_metrics: metrics,
    })
}

fn polling_window_graph_path(graph: &ExecutableGraph) -> Result<[StreamNodeId; 4], ExecutionError> {
    let order = graph.plan.topological_order();
    if order.len() != 4 {
        return Err(ExecutionError::UnsupportedPollingGraph {
            reason: "the current polling path requires source -> key_by -> window reduce -> sink",
        });
    }
    let nodes = order
        .iter()
        .map(|node_id| {
            graph
                .nodes
                .get(node_id)
                .expect("plan references present nodes")
        })
        .collect::<Vec<_>>();
    let kinds_match = matches!(
        (
            &nodes[0].operator,
            &nodes[1].operator,
            &nodes[2].operator,
            &nodes[3].operator
        ),
        (
            Operator::PollingSource(_),
            Operator::Map(_),
            Operator::WindowReduce(_),
            Operator::Sink { .. }
        )
    ) && nodes[1].descriptor.kind == crate::StreamNodeKind::KeyBy
        && nodes[2].descriptor.kind == crate::StreamNodeKind::WindowReduce;
    let edges_match = nodes[0].parents.is_empty()
        && nodes[1].parents == [nodes[0].descriptor.id]
        && nodes[2].parents == [nodes[1].descriptor.id]
        && nodes[3].parents == [nodes[2].descriptor.id];
    if !kinds_match || !edges_match {
        return Err(ExecutionError::UnsupportedPollingGraph {
            reason: "the current polling path requires source -> key_by -> window reduce -> sink",
        });
    }
    Ok([
        nodes[0].descriptor.id,
        nodes[1].descriptor.id,
        nodes[2].descriptor.id,
        nodes[3].descriptor.id,
    ])
}

struct PollingWindowPath<'a> {
    key_node: &'a OperatorNode,
    window_node: &'a OperatorNode,
    sink_node: &'a OperatorNode,
    key_selector: &'a crate::graph::MapFn,
    sink: &'a crate::graph::SinkFn,
}

fn process_polling_window_event(
    event: &RuntimeEvent,
    path: &PollingWindowPath<'_>,
    window: &mut dyn IncrementalOperator,
    counters: &mut PollingWindowCounters,
) -> Result<(), ExecutionError> {
    let keyed_event = if let RuntimeEvent::Record(record) = event {
        let record_index = counters.key_records_in;
        increment_record_count(&mut counters.key_records_in, path.key_node.descriptor.id)?;
        let value = callback(
            path.key_node,
            OperatorStage::Process,
            Some(record_index),
            || (path.key_selector)(record),
        )?;
        increment_record_count(&mut counters.key_records_out, path.key_node.descriptor.id)?;
        RuntimeEvent::Record(RuntimeRecord::new(value, record.timestamp))
    } else {
        event.clone()
    };

    if matches!(keyed_event, RuntimeEvent::Record(_)) {
        increment_record_count(
            &mut counters.window_records_in,
            path.window_node.descriptor.id,
        )?;
    }
    let output = run_incremental_call(path.window_node, || window.process_event(&keyed_event))?;
    emit_window_output(output, path, counters)
}

fn emit_window_output(
    output: crate::graph::IncrementalOutput,
    path: &PollingWindowPath<'_>,
    counters: &mut PollingWindowCounters,
) -> Result<(), ExecutionError> {
    let main = output.output.main;
    for _ in 0..record_count(&main) {
        increment_record_count(
            &mut counters.window_records_out,
            path.window_node.descriptor.id,
        )?;
    }
    counters.late_records_dropped = counters
        .late_records_dropped
        .saturating_add(output.output.late_records_dropped);

    for event in main {
        let RuntimeEvent::Record(record) = event else {
            continue;
        };
        let record_index = counters.sink_records_in;
        increment_record_count(&mut counters.sink_records_in, path.sink_node.descriptor.id)?;
        callback(
            path.sink_node,
            OperatorStage::Process,
            Some(record_index),
            || (path.sink)(&record),
        )?;
    }
    Ok(())
}

fn normalize_polling_source_event(
    event: RuntimeEvent,
    status: &mut flink_rs_core::WatermarkStatus,
) -> Option<RuntimeEvent> {
    match event {
        RuntimeEvent::Watermark(_) if status.is_idle() => None,
        RuntimeEvent::WatermarkStatus(next) if next == *status => None,
        RuntimeEvent::WatermarkStatus(next) => {
            *status = next;
            Some(RuntimeEvent::WatermarkStatus(next))
        }
        event => Some(event),
    }
}

fn timer_wait(deadline: i64, current_time: i64) -> Duration {
    let milliseconds = (i128::from(deadline) - i128::from(current_time)).max(0);
    Duration::from_millis(u64::try_from(milliseconds).unwrap_or(u64::MAX))
}

fn increment_record_count(count: &mut usize, node_id: StreamNodeId) -> Result<(), ExecutionError> {
    *count = count
        .checked_add(1)
        .ok_or(ExecutionError::RecordCountOverflow { node_id })?;
    Ok(())
}

fn run_incremental_call(
    node: &OperatorNode,
    operation: impl FnOnce() -> Result<crate::graph::IncrementalOutput, BatchError>,
) -> Result<crate::graph::IncrementalOutput, ExecutionError> {
    match catch_unwind(AssertUnwindSafe(operation)) {
        Ok(Ok(output)) => Ok(output),
        Ok(Err(error)) => Err(operator_failure(node, error.record_index, error.message)),
        Err(payload) => Err(operator_failure(node, None, panic_message(payload))),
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

fn run_source(
    node: &OperatorNode,
    source: &crate::graph::SourceFn,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    callback(node, OperatorStage::Process, None, || source())
}

fn run_map(
    node: &OperatorNode,
    input: &[RuntimeEvent],
    mapper: &crate::graph::MapFn,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let mut output = Vec::with_capacity(input.len());
    let mut record_index = 0;
    for event in input {
        match event {
            RuntimeEvent::Record(record) => {
                let value = callback(node, OperatorStage::Process, Some(record_index), || {
                    mapper(record)
                })?;
                output.push(RuntimeEvent::Record(RuntimeRecord::new(
                    value,
                    record.timestamp,
                )));
                record_index += 1;
            }
            event => output.push(event.clone()),
        }
    }
    Ok(output)
}

fn run_flat_map(
    node: &OperatorNode,
    input: &[RuntimeEvent],
    mapper: &crate::graph::FlatMapFn,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let mut output = Vec::new();
    let mut record_index = 0;
    for event in input {
        match event {
            RuntimeEvent::Record(record) => {
                let values = callback(node, OperatorStage::Process, Some(record_index), || {
                    mapper(record)
                })?;
                output.extend(values.into_iter().map(|value| {
                    RuntimeEvent::Record(RuntimeRecord::new(value, record.timestamp))
                }));
                record_index += 1;
            }
            event => output.push(event.clone()),
        }
    }
    Ok(output)
}

fn run_filter(
    node: &OperatorNode,
    input: &[RuntimeEvent],
    predicate: &crate::graph::FilterFn,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let mut output = Vec::new();
    let mut record_index = 0;
    for event in input {
        match event {
            RuntimeEvent::Record(record) => {
                let keep = callback(node, OperatorStage::Process, Some(record_index), || {
                    predicate(record)
                })?;
                if keep {
                    output.push(event.clone());
                }
                record_index += 1;
            }
            event => output.push(event.clone()),
        }
    }
    Ok(output)
}

fn run_batch(
    node: &OperatorNode,
    input: &OperatorOutput,
    operation: &BatchFn,
) -> Result<OperatorOutput, ExecutionError> {
    match catch_unwind(AssertUnwindSafe(|| operation(&input.main))) {
        Ok(Ok(output)) => Ok(output),
        Ok(Err(error)) => Err(ExecutionError::OperatorFailed {
            node_id: node.descriptor.id,
            operator: node.descriptor.name.clone(),
            stage: OperatorStage::Process,
            record_index: error.record_index,
            message: error.message,
        }),
        Err(payload) => Err(ExecutionError::OperatorFailed {
            node_id: node.descriptor.id,
            operator: node.descriptor.name.clone(),
            stage: OperatorStage::Process,
            record_index: None,
            message: panic_message(payload),
        }),
    }
}

fn run_incremental_batch(
    node: &OperatorNode,
    input: &[RuntimeEvent],
    factory: &IncrementalFactoryFn,
) -> Result<OperatorOutput, ExecutionError> {
    match catch_unwind(AssertUnwindSafe(|| {
        let mut operation = factory();
        let mut output = OperatorOutput::default();
        for event in input {
            append_operator_output(&mut output, operation.process_event(event)?.output);
        }
        append_operator_output(&mut output, operation.finish()?.output);
        Ok::<_, crate::graph::BatchError>(output)
    })) {
        Ok(Ok(output)) => Ok(output),
        Ok(Err(error)) => Err(ExecutionError::OperatorFailed {
            node_id: node.descriptor.id,
            operator: node.descriptor.name.clone(),
            stage: OperatorStage::Process,
            record_index: error.record_index,
            message: error.message,
        }),
        Err(payload) => Err(ExecutionError::OperatorFailed {
            node_id: node.descriptor.id,
            operator: node.descriptor.name.clone(),
            stage: OperatorStage::Process,
            record_index: None,
            message: panic_message(payload),
        }),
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

fn side_output_events(input: &OperatorOutput, tag_id: &str) -> Vec<RuntimeEvent> {
    input.side_outputs.get(tag_id).cloned().unwrap_or_else(|| {
        input
            .main
            .iter()
            .filter(|event| !matches!(event, RuntimeEvent::Record(_)))
            .cloned()
            .collect()
    })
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
    process_result.and(close_result)
}

fn record_count(events: &[RuntimeEvent]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, RuntimeEvent::Record(_)))
        .count()
}

fn run_union(
    node: &OperatorNode,
    inputs: &[&OperatorOutput],
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let mut positions = vec![0usize; inputs.len()];
    let mut valve = StatusWatermarkValve::new(inputs.len());
    let mut record_attributes = RecordAttributesCombiner::new(inputs.len());
    let mut output = Vec::new();
    let mut valve_output = CollectedWatermarks::default();

    loop {
        let mut advanced = false;
        for (channel, input) in inputs.iter().enumerate() {
            let Some(event) = input.main.get(positions[channel]) else {
                continue;
            };
            positions[channel] += 1;
            advanced = true;
            match event {
                RuntimeEvent::Record(_) => output.push(event.clone()),
                RuntimeEvent::LatencyMarker(marker) => {
                    output.push(RuntimeEvent::LatencyMarker(*marker));
                }
                RuntimeEvent::RecordAttributes(attributes) => {
                    if let Some(attributes) =
                        record_attributes.input_record_attributes(channel, *attributes)
                    {
                        output.push(RuntimeEvent::RecordAttributes(attributes));
                    }
                }
                RuntimeEvent::Watermark(watermark) => valve
                    .input_watermark(channel, *watermark, &mut valve_output)
                    .map_err(|error| ExecutionError::WatermarkValveFailed {
                        node_id: node.descriptor.id,
                        message: error.to_string(),
                    })?,
                RuntimeEvent::WatermarkStatus(status) => valve
                    .input_watermark_status(channel, *status, &mut valve_output)
                    .map_err(|error| ExecutionError::WatermarkValveFailed {
                        node_id: node.descriptor.id,
                        message: error.to_string(),
                    })?,
            }
            output.append(&mut valve_output.0);
        }
        if !advanced {
            break;
        }
    }

    Ok(output)
}

struct RecordAttributesCombiner {
    input_attributes: Vec<Option<RecordAttributes>>,
    backlog_inputs: usize,
    undefined_inputs: usize,
    last_output: Option<RecordAttributes>,
}

impl RecordAttributesCombiner {
    fn new(input_count: usize) -> Self {
        Self {
            input_attributes: vec![None; input_count],
            backlog_inputs: 0,
            undefined_inputs: input_count,
            last_output: None,
        }
    }

    fn input_record_attributes(
        &mut self,
        channel: usize,
        attributes: RecordAttributes,
    ) -> Option<RecordAttributes> {
        let previous = self.input_attributes[channel];
        if previous == Some(attributes) {
            return None;
        }

        match previous {
            Some(previous) if previous.is_backlog() != attributes.is_backlog() => {
                if attributes.is_backlog() {
                    self.backlog_inputs += 1;
                } else {
                    self.backlog_inputs -= 1;
                }
            }
            None => {
                self.undefined_inputs -= 1;
                if attributes.is_backlog() {
                    self.backlog_inputs += 1;
                }
            }
            Some(_) => {}
        }
        self.input_attributes[channel] = Some(attributes);

        let is_backlog = if self.backlog_inputs > 0 {
            true
        } else if self.undefined_inputs == 0 {
            false
        } else {
            return None;
        };
        let combined = RecordAttributes::new(is_backlog);
        if self.last_output == Some(combined) {
            return None;
        }

        self.last_output = Some(combined);
        Some(combined)
    }
}

#[cfg(test)]
mod tests {
    use super::{RecordAttributesCombiner, run_map, run_union};
    use crate::graph::{
        GraphBuilder, Operator, OperatorOutput, RuntimeEvent, RuntimeRecord, SharedValue,
    };
    use flink_rs_core::{LatencyMarker, RecordAttributes, Watermark, WatermarkStatus};
    use std::sync::Arc;

    #[test]
    fn waits_for_all_inputs_before_emitting_false_backlog() {
        let mut combiner = RecordAttributesCombiner::new(2);

        assert_eq!(
            combiner.input_record_attributes(0, RecordAttributes::new(false)),
            None
        );
        assert_eq!(
            combiner.input_record_attributes(1, RecordAttributes::new(false)),
            Some(RecordAttributes::new(false))
        );
    }

    #[test]
    fn emits_only_backlog_changes_across_active_inputs() {
        let mut combiner = RecordAttributesCombiner::new(2);

        assert_eq!(
            combiner.input_record_attributes(0, RecordAttributes::new(true)),
            Some(RecordAttributes::new(true))
        );
        assert_eq!(
            combiner.input_record_attributes(0, RecordAttributes::new(true)),
            None
        );
        assert_eq!(
            combiner.input_record_attributes(0, RecordAttributes::new(false)),
            None
        );
        assert_eq!(
            combiner.input_record_attributes(1, RecordAttributes::new(false)),
            Some(RecordAttributes::new(false))
        );
        assert_eq!(
            combiner.input_record_attributes(1, RecordAttributes::new(true)),
            Some(RecordAttributes::new(true))
        );
        assert_eq!(
            combiner.input_record_attributes(0, RecordAttributes::new(true)),
            None
        );
        assert_eq!(
            combiner.input_record_attributes(1, RecordAttributes::new(false)),
            None
        );
        assert_eq!(
            combiner.input_record_attributes(0, RecordAttributes::new(false)),
            Some(RecordAttributes::new(false))
        );
    }

    #[test]
    fn map_preserves_latency_and_record_attribute_events() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let mapped = builder.add_map::<i32, i32>(
            source,
            Arc::new(|record| {
                let value = record.value.downcast_ref::<i32>().unwrap();
                Ok(Arc::new(value + 1) as SharedValue)
            }),
        );
        builder.add_sink::<i32>(
            mapped,
            Arc::new(|| Ok(())),
            Arc::new(|_| Ok(())),
            Arc::new(|| Ok(())),
        );
        let graph = builder.executable_graph().unwrap();
        let node = graph.nodes.get(&mapped).unwrap();
        let Operator::Map(mapper) = &node.operator else {
            unreachable!();
        };

        let marker = LatencyMarker::new(123, 456, 7);
        let attributes = RecordAttributes::new(true);
        let input = vec![
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(4), Some(17))),
            RuntimeEvent::LatencyMarker(marker),
            RuntimeEvent::RecordAttributes(attributes),
            RuntimeEvent::Watermark(Watermark::new(18)),
            RuntimeEvent::WatermarkStatus(WatermarkStatus::Idle),
        ];

        let output = run_map(node, &input, mapper).unwrap();

        assert_eq!(output.len(), 5);
        let RuntimeEvent::Record(record) = &output[0] else {
            panic!("the first output should be a record");
        };
        assert_eq!(*record.value.downcast_ref::<i32>().unwrap(), 5);
        assert_eq!(record.timestamp, Some(17));
        assert!(matches!(&output[1], RuntimeEvent::LatencyMarker(value) if *value == marker));
        assert!(
            matches!(&output[2], RuntimeEvent::RecordAttributes(value) if *value == attributes)
        );
        assert!(
            matches!(&output[3], RuntimeEvent::Watermark(value) if *value == Watermark::new(18))
        );
        assert!(
            matches!(&output[4], RuntimeEvent::WatermarkStatus(value) if *value == WatermarkStatus::Idle)
        );
    }

    #[test]
    fn union_forwards_latency_markers_and_combines_backlog_attributes() {
        let mut builder = GraphBuilder::new();
        let left = builder.add_source::<i32>("left", Arc::new(|| Ok(Vec::new())));
        let right = builder.add_source::<i32>("right", Arc::new(|| Ok(Vec::new())));
        let union = builder.add_union::<i32>(vec![left, right]);
        builder.add_sink::<i32>(
            union,
            Arc::new(|| Ok(())),
            Arc::new(|_| Ok(())),
            Arc::new(|| Ok(())),
        );
        let graph = builder.executable_graph().unwrap();
        let node = graph.nodes.get(&union).unwrap();
        let marker = LatencyMarker::new(123, 456, 7);
        let left_output = OperatorOutput::main(vec![
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(1), Some(10))),
            RuntimeEvent::RecordAttributes(RecordAttributes::new(true)),
            RuntimeEvent::LatencyMarker(marker),
            RuntimeEvent::RecordAttributes(RecordAttributes::new(false)),
        ]);
        let right_output = OperatorOutput::main(vec![
            RuntimeEvent::RecordAttributes(RecordAttributes::new(false)),
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(2), Some(20))),
        ]);

        let output = run_union(node, &[&left_output, &right_output]).unwrap();

        assert_eq!(output.len(), 5);
        let RuntimeEvent::Record(first) = &output[0] else {
            panic!("the first output should be a record");
        };
        assert_eq!(*first.value.downcast_ref::<i32>().unwrap(), 1);
        assert!(matches!(&output[1], RuntimeEvent::RecordAttributes(value) if value.is_backlog()));
        let RuntimeEvent::Record(second) = &output[2] else {
            panic!("the third output should be a record");
        };
        assert_eq!(*second.value.downcast_ref::<i32>().unwrap(), 2);
        assert!(matches!(&output[3], RuntimeEvent::LatencyMarker(value) if *value == marker));
        assert!(matches!(&output[4], RuntimeEvent::RecordAttributes(value) if !value.is_backlog()));
    }
}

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

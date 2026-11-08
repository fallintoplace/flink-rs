// SPDX-License-Identifier: MIT OR Apache-2.0
//! Bounded local graph execution and per-node record counts.

use std::collections::HashMap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};

use flink_rs_core::{StatusWatermarkValve, Watermark, WatermarkStatus, WatermarkValveOutput};

use crate::graph::{
    BatchFn, ExecutableGraph, Operator, OperatorNode, OperatorOutput, RuntimeEvent, RuntimeRecord,
    StreamNodeId,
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
            | Self::WatermarkValveFailed { .. } => None,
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

fn run_source(
    node: &OperatorNode,
    source: &crate::graph::SourceFn,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    callback(node, OperatorStage::Process, None, || Ok(source()))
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
            RuntimeEvent::Watermark(_) | RuntimeEvent::WatermarkStatus(_) => {
                output.push(event.clone());
            }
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
            RuntimeEvent::Watermark(_) | RuntimeEvent::WatermarkStatus(_) => {
                output.push(event.clone());
            }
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
            RuntimeEvent::Watermark(_) | RuntimeEvent::WatermarkStatus(_) => {
                output.push(event.clone());
            }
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

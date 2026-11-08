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
    BatchError, ExecutableGraph, IncrementalFactoryFn, IncrementalOperator, Operator, OperatorNode,
    OperatorOutput, RuntimeEvent, RuntimeRecord, RuntimeSourcePoll, StreamNodeId,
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
        return execute_polling_graph(graph);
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
                    reason: "polling sources require the incremental polling executor",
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
            Operator::Reduce(reducer) => {
                run_incremental_batch(node, &input_outputs[0].main, reducer)?
            }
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

#[derive(Clone, Copy, Default)]
struct PollingNodeCounters {
    records_in: usize,
    records_out: usize,
    late_records_dropped: usize,
}

type PollingCounters = HashMap<StreamNodeId, PollingNodeCounters>;

#[derive(Clone, Copy)]
struct PollingTimerSnapshot {
    current_time: i64,
    next_deadline: Option<i64>,
}

type PollingTimerSnapshots = HashMap<StreamNodeId, PollingTimerSnapshot>;

fn execute_polling_graph(graph: ExecutableGraph) -> Result<ExecutionReport, ExecutionError> {
    let path = polling_graph_path(&graph)?;
    let source_node = graph.nodes.get(&path[0]).expect("validated source node");
    let sink_id = *path.last().expect("validated sink node");
    let sink_node = graph.nodes.get(&sink_id).expect("validated sink node");
    let source_factory = match &source_node.operator {
        Operator::PollingSource(source) => Arc::clone(source),
        _ => unreachable!("polling graph path was validated"),
    };
    let (open, close) = match &sink_node.operator {
        Operator::Sink { open, close, .. } => (Arc::clone(open), Arc::clone(close)),
        _ => unreachable!("polling graph path was validated"),
    };

    let mut source = callback(source_node, OperatorStage::Process, None, || {
        Ok(source_factory())
    })?;
    let mut operators = HashMap::<StreamNodeId, Box<dyn IncrementalOperator>>::new();
    for node_id in &path {
        let node = graph.nodes.get(node_id).expect("validated path node");
        let factory = match &node.operator {
            Operator::Reduce(factory) | Operator::WindowReduce(factory) => {
                Some(Arc::clone(factory))
            }
            _ => None,
        };
        if let Some(factory) = factory {
            let operator = callback(node, OperatorStage::Process, None, || Ok(factory()))?;
            operators.insert(*node_id, operator);
        }
    }
    callback(sink_node, OperatorStage::Open, None, || open())?;

    let execution = (|| {
        let mut counters = PollingCounters::new();
        let mut source_status = WatermarkStatus::Active;

        loop {
            let (max_wait, timer_snapshots) =
                prepare_polling_source_wait(&path, &graph.nodes, &mut operators, &mut counters)?;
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
                            &mut counters.entry(path[0]).or_default().records_out,
                            path[0],
                        )?;
                    }
                    process_polling_events(
                        vec![event],
                        1,
                        &path,
                        &graph.nodes,
                        &mut operators,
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
                    process_polling_source_wait(
                        waited,
                        &timer_snapshots,
                        &path,
                        &graph.nodes,
                        &mut operators,
                        &mut counters,
                    )?;
                }
                RuntimeSourcePoll::Finished => {
                    if source_status.is_idle() {
                        process_polling_events(
                            vec![RuntimeEvent::WatermarkStatus(WatermarkStatus::Active)],
                            1,
                            &path,
                            &graph.nodes,
                            &mut operators,
                            &mut counters,
                        )?;
                    }
                    process_polling_events(
                        vec![RuntimeEvent::Watermark(flink_rs_core::Watermark::MAX)],
                        1,
                        &path,
                        &graph.nodes,
                        &mut operators,
                        &mut counters,
                    )?;

                    for (index, node_id) in path.iter().enumerate() {
                        let Some(operator) = operators.get_mut(node_id) else {
                            continue;
                        };
                        let node = graph.nodes.get(node_id).expect("validated path node");
                        let output = run_incremental_call(node, || operator.finish())?;
                        emit_polling_incremental_output(
                            output,
                            index,
                            &path,
                            &graph.nodes,
                            &mut operators,
                            &mut counters,
                        )?;
                    }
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
    let metrics = path
        .iter()
        .map(|node_id| {
            let counters = counters.get(node_id).copied().unwrap_or_default();
            NodeMetrics {
                node_id: *node_id,
                records_in: counters.records_in,
                records_out: counters.records_out,
                late_records_dropped: counters.late_records_dropped,
            }
        })
        .collect();

    Ok(ExecutionReport {
        plan: graph.plan,
        node_metrics: metrics,
    })
}

fn polling_graph_path(graph: &ExecutableGraph) -> Result<Vec<StreamNodeId>, ExecutionError> {
    let order = graph.plan.topological_order();
    if order.len() < 2 {
        return Err(unsupported_polling_graph());
    }

    for (index, node_id) in order.iter().enumerate() {
        let node = graph
            .nodes
            .get(node_id)
            .expect("plan references present nodes");
        let parents_match = if index == 0 {
            node.parents.is_empty()
        } else {
            node.parents == [order[index - 1]]
        };
        let is_supported = match &node.operator {
            Operator::PollingSource(_) => index == 0,
            Operator::Map(_) | Operator::FlatMap(_) | Operator::Filter(_) => {
                index > 0 && index + 1 < order.len()
            }
            Operator::Reduce(_) | Operator::WindowReduce(_) => index > 0 && index + 1 < order.len(),
            Operator::Sink { .. } => index + 1 == order.len(),
            Operator::Source(_) | Operator::SideOutput(_) | Operator::Union => false,
        };
        if !parents_match || !is_supported {
            return Err(unsupported_polling_graph());
        }
    }

    Ok(order.to_vec())
}

fn unsupported_polling_graph() -> ExecutionError {
    ExecutionError::UnsupportedPollingGraph {
        reason: "polling sources require one linear path of supported transforms and one sink",
    }
}

fn prepare_polling_source_wait(
    path: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    counters: &mut PollingCounters,
) -> Result<(Option<Duration>, PollingTimerSnapshots), ExecutionError> {
    let mut max_wait = None::<Duration>;
    let mut timer_snapshots = HashMap::new();

    for (index, node_id) in path.iter().enumerate() {
        let Some(operator) = operators.get_mut(node_id) else {
            continue;
        };
        let node = nodes.get(node_id).expect("validated path node");
        let previous_deadline = operator.next_processing_time_timer();
        let output = run_incremental_call(node, || operator.on_processing_time())?;
        emit_polling_incremental_output(output, index, path, nodes, operators, counters)?;

        let operator = operators.get(node_id).expect("stateful path node");
        let current_time = operator.current_processing_time();
        let next_deadline = operator.next_processing_time_timer();
        if previous_deadline.is_some_and(|deadline| deadline <= current_time)
            && next_deadline.is_some_and(|deadline| deadline <= current_time)
        {
            return Err(operator_failure(
                node,
                None,
                "processing-time trigger repeatedly registered a due timer",
            ));
        }
        if let Some(deadline) = next_deadline {
            let wait = timer_wait(deadline, current_time);
            max_wait = Some(max_wait.map_or(wait, |previous| previous.min(wait)));
        }
        timer_snapshots.insert(
            *node_id,
            PollingTimerSnapshot {
                current_time,
                next_deadline,
            },
        );
    }

    Ok((max_wait, timer_snapshots))
}

fn process_polling_source_wait(
    waited: Duration,
    timer_snapshots: &PollingTimerSnapshots,
    path: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    counters: &mut PollingCounters,
) -> Result<(), ExecutionError> {
    for (index, node_id) in path.iter().enumerate() {
        let Some(operator) = operators.get_mut(node_id) else {
            continue;
        };
        let node = nodes.get(node_id).expect("validated path node");
        let output = run_incremental_call(node, || operator.on_processing_time())?;
        emit_polling_incremental_output(output, index, path, nodes, operators, counters)?;

        let operator = operators.get(node_id).expect("stateful path node");
        let current_time = operator.current_processing_time();
        let next_deadline = operator.next_processing_time_timer();
        if let Some(snapshot) = timer_snapshots.get(node_id).copied() {
            if !waited.is_zero()
                && snapshot.next_deadline.is_some()
                && next_deadline.is_some()
                && current_time <= snapshot.current_time
            {
                return Err(operator_failure(
                    node,
                    None,
                    "processing-time clock did not advance while the source was idle",
                ));
            }
            if snapshot
                .next_deadline
                .is_some_and(|deadline| deadline <= current_time)
                && next_deadline.is_some_and(|deadline| deadline <= current_time)
            {
                return Err(operator_failure(
                    node,
                    None,
                    "processing-time trigger repeatedly registered a due timer",
                ));
            }
        }
    }
    Ok(())
}

fn process_polling_events(
    mut events: Vec<RuntimeEvent>,
    start_index: usize,
    path: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    counters: &mut PollingCounters,
) -> Result<(), ExecutionError> {
    for node_id in path.iter().skip(start_index) {
        let node = nodes.get(node_id).expect("validated path node");
        let output = match &node.operator {
            Operator::Map(mapper) => run_polling_map(node, &events, mapper, counters)?,
            Operator::FlatMap(mapper) => run_polling_flat_map(node, &events, mapper, counters)?,
            Operator::Filter(predicate) => run_polling_filter(node, &events, predicate, counters)?,
            Operator::Reduce(_) | Operator::WindowReduce(_) => {
                let input_records = record_count(&events);
                add_polling_records_in(counters, *node_id, input_records)?;
                let operator = operators
                    .get_mut(node_id)
                    .expect("stateful operator factory was initialized");
                let mut output = OperatorOutput::default();
                for event in &events {
                    let next = run_incremental_call(node, || operator.process_event(event))?;
                    append_operator_output(&mut output, next.output);
                }
                output
            }
            Operator::Sink { invoke, .. } => {
                let mut record_index =
                    add_polling_records_in(counters, *node_id, record_count(&events))?;
                for event in &events {
                    let RuntimeEvent::Record(record) = event else {
                        continue;
                    };
                    callback(node, OperatorStage::Process, Some(record_index), || {
                        invoke(record)
                    })?;
                    record_index += 1;
                }
                OperatorOutput::default()
            }
            Operator::PollingSource(_)
            | Operator::Source(_)
            | Operator::SideOutput(_)
            | Operator::Union => {
                return Err(unsupported_polling_graph());
            }
        };

        let metrics = counters.entry(*node_id).or_default();
        metrics.records_out = metrics
            .records_out
            .checked_add(record_count(&output.main))
            .ok_or(ExecutionError::RecordCountOverflow { node_id: *node_id })?;
        metrics.late_records_dropped = metrics
            .late_records_dropped
            .saturating_add(output.late_records_dropped);
        events = output.main;
    }
    Ok(())
}

fn run_polling_map(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    mapper: &crate::graph::MapFn,
    counters: &mut PollingCounters,
) -> Result<OperatorOutput, ExecutionError> {
    let mut record_index =
        add_polling_records_in(counters, node.descriptor.id, record_count(events))?;
    let mut output = Vec::with_capacity(events.len());
    for event in events {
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
    Ok(OperatorOutput::main(output))
}

fn run_polling_flat_map(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    mapper: &crate::graph::FlatMapFn,
    counters: &mut PollingCounters,
) -> Result<OperatorOutput, ExecutionError> {
    let mut record_index =
        add_polling_records_in(counters, node.descriptor.id, record_count(events))?;
    let mut output = Vec::new();
    for event in events {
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
    Ok(OperatorOutput::main(output))
}

fn run_polling_filter(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    predicate: &crate::graph::FilterFn,
    counters: &mut PollingCounters,
) -> Result<OperatorOutput, ExecutionError> {
    let mut record_index =
        add_polling_records_in(counters, node.descriptor.id, record_count(events))?;
    let mut output = Vec::with_capacity(events.len());
    for event in events {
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
    Ok(OperatorOutput::main(output))
}

fn add_polling_records_in(
    counters: &mut PollingCounters,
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

fn emit_polling_incremental_output(
    output: crate::graph::IncrementalOutput,
    producer_index: usize,
    path: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    counters: &mut PollingCounters,
) -> Result<(), ExecutionError> {
    let producer_id = path[producer_index];
    let main = output.output.main;
    let metrics = counters.entry(producer_id).or_default();
    metrics.records_out = metrics.records_out.checked_add(record_count(&main)).ok_or(
        ExecutionError::RecordCountOverflow {
            node_id: producer_id,
        },
    )?;
    metrics.late_records_dropped = metrics
        .late_records_dropped
        .saturating_add(output.output.late_records_dropped);
    process_polling_events(main, producer_index + 1, path, nodes, operators, counters)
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

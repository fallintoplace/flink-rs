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
    BatchError, ExecutableGraph, IncrementalFactoryFn, IncrementalOperator, Operator, OperatorNode,
    OperatorOutput, RichSourceFn, RuntimeEvent, RuntimePollingSource, RuntimeRecord,
    RuntimeRichBoundedSource, RuntimeSourcePoll, StreamNodeId,
};
use crate::stream::finish_bounded_source;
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
    /// Multiple failures encountered during execution or sink cleanup.
    MultipleFailures {
        /// The execution failure, or first cleanup failure if execution succeeded.
        primary: Box<ExecutionError>,
        /// Other execution or cleanup failures encountered after the primary failure.
        additional: Vec<ExecutionError>,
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
    /// A source graph uses a shape unsupported by the incremental executor.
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
            Self::MultipleFailures {
                primary,
                additional,
            } => {
                write!(formatter, "{primary}")?;
                if additional.is_empty() {
                    return Ok(());
                }
                write!(formatter, "; additional failures: ")?;
                for (index, error) in additional.iter().enumerate() {
                    if index > 0 {
                        write!(formatter, "; ")?;
                    }
                    write!(formatter, "{error}")?;
                }
                Ok(())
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
                write!(
                    formatter,
                    "source graph is unsupported by this executor: {reason}"
                )
            }
        }
    }
}

impl std::error::Error for ExecutionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidGraph(error) => Some(error),
            Self::MultipleFailures { primary, .. } => Some(primary.as_ref()),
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
        | Operator::FlatMap(_)
        | Operator::Filter(_)
        | Operator::RichMap(_)
        | Operator::RichFlatMap(_)
        | Operator::RichFilter(_)
        | Operator::Reduce(_)
        | Operator::WindowReduce(_)
        | Operator::SideOutput(_)
        | Operator::Union
        | Operator::Sink { .. } => true,
    })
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
            record_count(&side_output_events(node, input_outputs[0], tag_id)?)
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
            Operator::IteratorSource(source) => {
                let events =
                    callback(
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
struct NodeCounters {
    records_in: usize,
    records_out: usize,
    late_records_dropped: usize,
}

type ExecutionCounters =
    HashMap<StreamNodeId, NodeCounters, BuildHasherDefault<ExecutionCounterHasher>>;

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

#[derive(Clone, Copy)]
struct PollingTimerSnapshot {
    current_time: i64,
    next_deadline: Option<i64>,
}

type PollingTimerSnapshots = HashMap<StreamNodeId, PollingTimerSnapshot>;

/// Runs bounded and polling inputs through the event-at-a-time executor.
fn execute_incremental_graph(graph: ExecutableGraph) -> Result<ExecutionReport, ExecutionError> {
    execute_incremental_graph_with_dispatch(graph, true)
}

fn execute_incremental_graph_with_dispatch(
    graph: ExecutableGraph,
    allow_linear_dispatch: bool,
) -> Result<ExecutionReport, ExecutionError> {
    let order = incremental_graph_order(&graph)?;
    let linear_dispatch =
        allow_linear_dispatch && is_single_source_single_sink_chain(&order, &graph.nodes);
    let ordered_nodes = order
        .iter()
        .map(|node_id| {
            graph
                .nodes
                .get(node_id)
                .expect("validated graph node exists")
        })
        .collect::<Vec<_>>();
    let single_event_dispatch =
        linear_dispatch && is_single_event_linear_chain(&order, &ordered_nodes);
    let sink_ids = order
        .iter()
        .filter_map(|node_id| {
            let node = graph.nodes.get(node_id).expect("validated graph node");
            matches!(node.operator, Operator::Sink { .. }).then_some(*node_id)
        })
        .collect::<Vec<_>>();
    let mut sources = Vec::new();
    let mut operators = HashMap::<StreamNodeId, Box<dyn IncrementalOperator>>::new();
    let mut union_states = HashMap::<StreamNodeId, UnionEventMerger>::new();
    let setup = (|| {
        for (order_index, node_id) in order.iter().enumerate() {
            let node = graph.nodes.get(node_id).expect("validated graph node");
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
            if let Some(source) = source {
                sources.push(IncrementalSourceState {
                    node_id: *node_id,
                    order_index,
                    source,
                    status: WatermarkStatus::Active,
                    finished: false,
                    closed: false,
                });
            }
            if matches!(node.operator, Operator::Union) {
                union_states.insert(*node_id, UnionEventMerger::new(node.parents.len()));
            }
            let factory = match &node.operator {
                Operator::Reduce(factory)
                | Operator::WindowReduce(factory)
                | Operator::RichMap(factory)
                | Operator::RichFlatMap(factory)
                | Operator::RichFilter(factory) => Some(Arc::clone(factory)),
                _ => None,
            };
            if let Some(factory) = factory {
                let operator = callback(node, OperatorStage::Process, None, || Ok(factory()))?;
                operators.insert(*node_id, operator);
            }
        }
        Ok::<(), ExecutionError>(())
    })();
    if let Err(error) = setup {
        return Err(combine_failures(
            error,
            close_sources(&mut sources, &graph.nodes),
        ));
    }
    if let Err(error) = open_sources(&mut sources, &graph.nodes) {
        return Err(combine_failures(
            error,
            close_sources(&mut sources, &graph.nodes),
        ));
    }
    let opened_operators = match open_incremental_operators(&order, &mut operators, &graph.nodes) {
        Ok(opened_operators) => opened_operators,
        Err(error) => {
            return Err(combine_failures(
                error,
                close_sources(&mut sources, &graph.nodes),
            ));
        }
    };
    let opened_sinks = match open_incremental_sinks(&sink_ids, &graph.nodes) {
        Ok(opened_sinks) => opened_sinks,
        Err(error) => {
            let error = combine_failures(
                error,
                close_incremental_operators(&opened_operators, &mut operators, &graph.nodes),
            );
            return Err(combine_failures(
                error,
                close_sources(&mut sources, &graph.nodes),
            ));
        }
    };
    let has_polling_sources = sources
        .iter()
        .any(|source| matches!(&source.source, IncrementalSource::Polling(_)));

    let execution = (|| {
        run_rich_bounded_sources(&mut sources, &graph.nodes)?;
        let mut counters = ExecutionCounters::default();
        let mut next_source_index = 0;

        loop {
            let (max_wait, timer_snapshots) = if has_polling_sources {
                prepare_polling_source_wait(
                    &order,
                    &graph.nodes,
                    &mut operators,
                    &mut union_states,
                    &mut counters,
                )?
            } else {
                (None, PollingTimerSnapshots::new())
            };
            let (source_index, result, waited) = if sources.len() == 1 {
                let source = &mut sources[0];
                let node = graph
                    .nodes
                    .get(&source.node_id)
                    .expect("validated incremental source node");
                let result = callback(node, OperatorStage::Process, None, || {
                    source.source.poll_next(max_wait)
                })?;
                (0, result, max_wait)
            } else {
                poll_multi_source(&mut sources, &graph.nodes, max_wait, &mut next_source_index)?
            };
            let source_node_id = sources[source_index].node_id;
            let source_order_index = sources[source_index].order_index;
            if timer_snapshots
                .values()
                .any(|snapshot| snapshot.next_deadline.is_some())
                && !matches!(&result, RuntimeSourcePoll::Pending)
            {
                // Recheck timers after source polling and before dispatching an
                // event or completion signal.
                process_polling_source_wait(
                    Duration::ZERO,
                    &timer_snapshots,
                    &order,
                    &graph.nodes,
                    &mut operators,
                    &mut union_states,
                    &mut counters,
                )?;
            }

            match result {
                RuntimeSourcePoll::Event(event) => {
                    if single_event_dispatch {
                        process_linear_source_event(
                            event,
                            &mut sources[source_index].status,
                            source_order_index,
                            &order,
                            &ordered_nodes,
                            &mut operators,
                            &mut counters,
                        )?;
                    } else {
                        let events = normalize_polling_source_event(
                            event,
                            &mut sources[source_index].status,
                        );
                        if !events.is_empty() {
                            let output = OperatorOutput::main(events);
                            if linear_dispatch {
                                process_linear_incremental_output(
                                    output,
                                    source_order_index,
                                    &order,
                                    &ordered_nodes,
                                    &mut operators,
                                    &mut counters,
                                )?;
                            } else {
                                process_incremental_output(
                                    output,
                                    source_order_index,
                                    &order,
                                    &graph.nodes,
                                    &mut operators,
                                    &mut union_states,
                                    &mut counters,
                                )?;
                            }
                        }
                    }
                }
                RuntimeSourcePoll::Pending => {
                    let Some(waited) = waited else {
                        let source_node = graph
                            .nodes
                            .get(&source_node_id)
                            .expect("validated polling source node");
                        return Err(operator_failure(
                            source_node,
                            None,
                            "polling source returned Pending without a timeout",
                        ));
                    };
                    process_polling_source_wait(
                        waited,
                        &timer_snapshots,
                        &order,
                        &graph.nodes,
                        &mut operators,
                        &mut union_states,
                        &mut counters,
                    )?;
                }
                RuntimeSourcePoll::Finished => {
                    if sources[source_index].source.needs_runtime_completion()
                        && sources[source_index].status.is_idle()
                    {
                        process_incremental_output(
                            OperatorOutput::main(vec![RuntimeEvent::WatermarkStatus(
                                WatermarkStatus::Active,
                            )]),
                            source_order_index,
                            &order,
                            &graph.nodes,
                            &mut operators,
                            &mut union_states,
                            &mut counters,
                        )?;
                    }
                    if sources[source_index].source.needs_runtime_completion() {
                        process_incremental_output(
                            OperatorOutput::main(vec![RuntimeEvent::Watermark(
                                flink_rs_core::Watermark::MAX,
                            )]),
                            source_order_index,
                            &order,
                            &graph.nodes,
                            &mut operators,
                            &mut union_states,
                            &mut counters,
                        )?;
                    }

                    sources[source_index].finished = true;
                    close_source(&mut sources[source_index], &graph.nodes)?;
                    if !sources.iter().all(|source| source.finished) {
                        continue;
                    }

                    for (index, node_id) in order.iter().enumerate() {
                        let Some(operator) = operators.get_mut(node_id) else {
                            continue;
                        };
                        let node = graph.nodes.get(node_id).expect("validated graph node");
                        let output = run_incremental_call(node, || operator.finish())?;
                        emit_incremental_output(
                            output,
                            index,
                            &order,
                            &graph.nodes,
                            &mut operators,
                            &mut union_states,
                            &mut counters,
                        )?;
                    }
                    return Ok(counters);
                }
            }
        }
    })();

    let execution = with_cleanup_failures(
        execution,
        close_incremental_sinks(&opened_sinks, &graph.nodes),
    );
    let execution = with_cleanup_failures(
        execution,
        close_incremental_operators(&opened_operators, &mut operators, &graph.nodes),
    );
    let counters = with_cleanup_failures(execution, close_sources(&mut sources, &graph.nodes))?;
    let metrics = order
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

fn close_sources(
    sources: &mut [IncrementalSourceState],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Vec<ExecutionError> {
    let mut errors = Vec::new();
    for source in sources {
        if let Err(error) = close_source(source, nodes) {
            errors.push(error);
        }
    }
    errors
}

fn open_sources(
    sources: &mut [IncrementalSourceState],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<(), ExecutionError> {
    for source in sources {
        let node = nodes
            .get(&source.node_id)
            .expect("validated incremental source node");
        callback(node, OperatorStage::Open, None, || source.source.open())?;
    }
    Ok(())
}

fn run_rich_bounded_sources(
    sources: &mut [IncrementalSourceState],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<(), ExecutionError> {
    for source in sources {
        if !matches!(&source.source, IncrementalSource::RichBounded(_)) {
            continue;
        }
        let node = nodes
            .get(&source.node_id)
            .expect("validated incremental source node");
        let run = match &mut source.source {
            IncrementalSource::RichBounded(rich_source) => {
                callback(node, OperatorStage::Process, None, || rich_source.run())
            }
            IncrementalSource::Polling(_)
            | IncrementalSource::Bounded { .. }
            | IncrementalSource::Iterator { .. } => {
                unreachable!("checked rich bounded source variant")
            }
        };
        let close = close_source(source, nodes);
        let events = with_cleanup_failures(run, close.err().into_iter().collect())?;
        source.source = IncrementalSource::Bounded {
            events: finish_bounded_source(events),
            next_event: 0,
        };
    }
    Ok(())
}

fn open_incremental_operators(
    order: &[StreamNodeId],
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<Vec<StreamNodeId>, ExecutionError> {
    let mut opened = Vec::new();
    for node_id in order {
        let Some(operator) = operators.get_mut(node_id) else {
            continue;
        };
        let node = nodes
            .get(node_id)
            .expect("validated stateful operator node");
        let open_result = callback(node, OperatorStage::Open, None, || operator.open());
        if let Err(error) = open_result {
            return Err(combine_failures(
                error,
                close_incremental_operators(&opened, operators, nodes),
            ));
        }
        opened.push(*node_id);
    }
    Ok(opened)
}

fn close_incremental_operators(
    opened: &[StreamNodeId],
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Vec<ExecutionError> {
    let mut errors = Vec::new();
    for node_id in opened.iter().rev() {
        let node = nodes
            .get(node_id)
            .expect("validated stateful operator node");
        let operator = operators
            .get_mut(node_id)
            .expect("opened stateful operator is still initialized");
        if let Err(error) = callback(node, OperatorStage::Close, None, || operator.close()) {
            errors.push(error);
        }
    }
    errors
}

fn close_source(
    source: &mut IncrementalSourceState,
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<(), ExecutionError> {
    if source.closed {
        return Ok(());
    }
    source.closed = true;
    let node = nodes
        .get(&source.node_id)
        .expect("validated incremental source node");
    callback(node, OperatorStage::Close, None, || source.source.close())
}

fn open_incremental_sinks(
    sink_ids: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<Vec<StreamNodeId>, ExecutionError> {
    let mut opened = Vec::with_capacity(sink_ids.len());
    for sink_id in sink_ids {
        let node = nodes.get(sink_id).expect("validated sink node");
        let Operator::Sink { open, .. } = &node.operator else {
            unreachable!("validated sink node")
        };
        if let Err(error) = callback(node, OperatorStage::Open, None, || open()) {
            return Err(combine_failures(
                error,
                close_incremental_sinks(&opened, nodes),
            ));
        }
        opened.push(*sink_id);
    }
    Ok(opened)
}

fn close_incremental_sinks(
    sink_ids: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Vec<ExecutionError> {
    let mut errors = Vec::new();
    for sink_id in sink_ids {
        let node = nodes.get(sink_id).expect("validated sink node");
        let Operator::Sink { close, .. } = &node.operator else {
            unreachable!("validated sink node")
        };
        if let Err(error) = callback(node, OperatorStage::Close, None, || close()) {
            errors.push(error);
        }
    }
    errors
}

fn combine_failures(
    primary: ExecutionError,
    mut additional: Vec<ExecutionError>,
) -> ExecutionError {
    if additional.is_empty() {
        return primary;
    }

    match primary {
        ExecutionError::MultipleFailures {
            primary,
            additional: mut previous,
        } => {
            previous.append(&mut additional);
            ExecutionError::MultipleFailures {
                primary,
                additional: previous,
            }
        }
        primary => ExecutionError::MultipleFailures {
            primary: Box::new(primary),
            additional,
        },
    }
}

fn with_cleanup_failures<T>(
    execution: Result<T, ExecutionError>,
    cleanup_errors: Vec<ExecutionError>,
) -> Result<T, ExecutionError> {
    if cleanup_errors.is_empty() {
        return execution;
    }

    match execution {
        Ok(_) => {
            let mut cleanup_errors = cleanup_errors.into_iter();
            let primary = cleanup_errors
                .next()
                .expect("checked that cleanup errors are present");
            Err(combine_failures(primary, cleanup_errors.collect()))
        }
        Err(primary) => Err(combine_failures(primary, cleanup_errors)),
    }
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
            | Operator::FlatMap(_)
            | Operator::Filter(_)
            | Operator::RichMap(_)
            | Operator::RichFlatMap(_)
            | Operator::RichFilter(_)
            | Operator::Reduce(_)
            | Operator::WindowReduce(_)
            | Operator::SideOutput(_) => node.parents.len() == 1,
            Operator::Union => node.parents.len() >= 2,
            Operator::Sink { .. } => {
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

fn poll_multi_source(
    sources: &mut [IncrementalSourceState],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    max_wait: Option<Duration>,
    next_source_index: &mut usize,
) -> Result<(usize, RuntimeSourcePoll, Option<Duration>), ExecutionError> {
    for offset in 0..sources.len() {
        let source_index = (*next_source_index + offset) % sources.len();
        if sources[source_index].finished {
            continue;
        }
        let source = &mut sources[source_index];
        let node = nodes
            .get(&source.node_id)
            .expect("validated incremental source node");
        let result = callback(node, OperatorStage::Process, None, || {
            source.source.poll_next(Some(Duration::ZERO))
        })?;
        if matches!(result, RuntimeSourcePoll::Pending) {
            continue;
        }
        *next_source_index = (source_index + 1) % sources.len();
        return Ok((source_index, result, None));
    }

    let source_index = (0..sources.len())
        .map(|offset| (*next_source_index + offset) % sources.len())
        .find(|index| !sources[*index].finished)
        .expect("at least one source is still active");
    let wait = max_wait
        .unwrap_or(MULTI_SOURCE_POLL_INTERVAL)
        .min(MULTI_SOURCE_POLL_INTERVAL);
    let source = &mut sources[source_index];
    let node = nodes
        .get(&source.node_id)
        .expect("validated incremental source node");
    let result = callback(node, OperatorStage::Process, None, || {
        source.source.poll_next(Some(wait))
    })?;
    *next_source_index = (source_index + 1) % sources.len();
    Ok((source_index, result, Some(wait)))
}

fn prepare_polling_source_wait(
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    union_states: &mut HashMap<StreamNodeId, UnionEventMerger>,
    counters: &mut ExecutionCounters,
) -> Result<(Option<Duration>, PollingTimerSnapshots), ExecutionError> {
    let mut max_wait = None::<Duration>;
    let mut timer_snapshots = HashMap::new();

    for (index, node_id) in order.iter().enumerate() {
        let Some(operator) = operators.get_mut(node_id) else {
            continue;
        };
        let node = nodes.get(node_id).expect("validated graph node");
        let previous_deadline = operator.next_processing_time_timer();
        let output = run_incremental_call(node, || operator.on_processing_time())?;
        emit_incremental_output(
            output,
            index,
            order,
            nodes,
            operators,
            union_states,
            counters,
        )?;

        let operator = operators.get(node_id).expect("stateful graph node");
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
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    union_states: &mut HashMap<StreamNodeId, UnionEventMerger>,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    for (index, node_id) in order.iter().enumerate() {
        let Some(operator) = operators.get_mut(node_id) else {
            continue;
        };
        let node = nodes.get(node_id).expect("validated graph node");
        let output = run_incremental_call(node, || operator.on_processing_time())?;
        emit_incremental_output(
            output,
            index,
            order,
            nodes,
            operators,
            union_states,
            counters,
        )?;

        let operator = operators.get(node_id).expect("stateful graph node");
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
                    "processing-time clock did not advance during the requested source wait",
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

fn process_incremental_output(
    output: OperatorOutput,
    producer_index: usize,
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    union_states: &mut HashMap<StreamNodeId, UnionEventMerger>,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    let producer_id = order[producer_index];
    add_incremental_output_metrics(producer_id, &output, counters)?;
    let mut outputs = HashMap::with_capacity(order.len());
    outputs.insert(producer_id, output);

    for node_id in order.iter().skip(producer_index + 1) {
        let node = nodes.get(node_id).expect("validated graph node");
        let parent_outputs = node
            .parents
            .iter()
            .enumerate()
            .filter_map(|(channel, parent_id)| {
                outputs.get(parent_id).map(|output| (channel, output))
            })
            .collect::<Vec<_>>();
        if parent_outputs.is_empty() {
            continue;
        }
        let parent_output = parent_outputs[0].1;
        let events = match &node.operator {
            Operator::SideOutput(tag_id) => side_output_events(node, parent_output, tag_id)?,
            Operator::Union => Vec::new(),
            _ => parent_output.main.clone(),
        };
        let output = match &node.operator {
            Operator::Map(mapper) => run_incremental_map(node, &events, mapper, counters)?,
            Operator::FlatMap(mapper) => run_incremental_flat_map(node, &events, mapper, counters)?,
            Operator::Filter(predicate) => {
                run_incremental_filter(node, &events, predicate, counters)?
            }
            Operator::Reduce(_)
            | Operator::WindowReduce(_)
            | Operator::RichMap(_)
            | Operator::RichFlatMap(_)
            | Operator::RichFilter(_) => {
                let input_records = record_count(&events);
                let mut record_index =
                    add_incremental_records_in(counters, *node_id, input_records)?;
                let operator = operators
                    .get_mut(node_id)
                    .expect("stateful operator factory was initialized");
                let mut output = OperatorOutput::default();
                for event in &events {
                    let is_record = matches!(event, RuntimeEvent::Record(_));
                    let next = run_incremental_call_with_record_index(
                        node,
                        is_record.then_some(record_index),
                        || operator.process_event(event),
                    )?;
                    append_operator_output(&mut output, next.output);
                    if is_record {
                        record_index += 1;
                    }
                }
                output
            }
            Operator::SideOutput(_) => {
                add_incremental_records_in(counters, *node_id, record_count(&events))?;
                OperatorOutput::main(events)
            }
            Operator::Union => {
                let input_records = parent_outputs
                    .iter()
                    .try_fold(0usize, |total, (_, output)| {
                        total.checked_add(record_count(&output.main))
                    })
                    .ok_or(ExecutionError::RecordCountOverflow { node_id: *node_id })?;
                add_incremental_records_in(counters, *node_id, input_records)?;
                let state = union_states
                    .get_mut(node_id)
                    .expect("union runtime state was initialized");
                OperatorOutput::main(run_union_inputs(node, &parent_outputs, state)?)
            }
            Operator::Sink { invoke, .. } => {
                let mut record_index =
                    add_incremental_records_in(counters, *node_id, record_count(&events))?;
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
            | Operator::RichBoundedSource(_)
            | Operator::Source(_)
            | Operator::IteratorSource(_) => {
                return Err(unsupported_incremental_graph());
            }
        };

        add_incremental_output_metrics(*node_id, &output, counters)?;
        outputs.insert(*node_id, output);
    }
    Ok(())
}

fn is_single_source_single_sink_chain(
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> bool {
    if order.len() < 2 || order.len() != nodes.len() {
        return false;
    }

    let mut child_counts = HashMap::<StreamNodeId, usize>::with_capacity(order.len());
    for node in nodes.values() {
        for parent_id in &node.parents {
            *child_counts.entry(*parent_id).or_default() += 1;
        }
    }

    for (index, node_id) in order.iter().enumerate() {
        let Some(node) = nodes.get(node_id) else {
            return false;
        };
        if index == 0 {
            if !node.parents.is_empty()
                || !matches!(
                    &node.operator,
                    Operator::Source(_)
                        | Operator::IteratorSource(_)
                        | Operator::PollingSource(_)
                        | Operator::RichBoundedSource(_)
                )
            {
                return false;
            }
        } else if node.parents.as_slice() != [order[index - 1]] {
            return false;
        }

        if index + 1 == order.len() {
            if !matches!(&node.operator, Operator::Sink { .. })
                || child_counts.contains_key(node_id)
            {
                return false;
            }
        } else if child_counts.get(node_id) != Some(&1)
            || (index > 0
                && matches!(
                    &node.operator,
                    Operator::Source(_)
                        | Operator::IteratorSource(_)
                        | Operator::PollingSource(_)
                        | Operator::RichBoundedSource(_)
                ))
            || matches!(&node.operator, Operator::Sink { .. })
        {
            return false;
        }
    }

    true
}

fn is_single_event_linear_chain(order: &[StreamNodeId], nodes: &[&OperatorNode]) -> bool {
    order.iter().enumerate().all(|(index, _)| {
        let operator = &nodes[index].operator;
        match (index, operator) {
            (0, Operator::Source(_) | Operator::IteratorSource(_) | Operator::PollingSource(_)) => {
                true
            }
            (_, Operator::Map(_) | Operator::Filter(_))
            | (_, Operator::Reduce(_))
            | (_, Operator::WindowReduce(_))
            | (_, Operator::RichMap(_) | Operator::RichFlatMap(_) | Operator::RichFilter(_)) => {
                index != 0
            }
            (_, Operator::Sink { .. }) => index + 1 == order.len(),
            _ => false,
        }
    })
}

fn process_linear_source_event(
    event: RuntimeEvent,
    status: &mut WatermarkStatus,
    producer_index: usize,
    order: &[StreamNodeId],
    nodes: &[&OperatorNode],
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    match event {
        RuntimeEvent::WatermarkStatus(next) if next == *status => Ok(()),
        RuntimeEvent::WatermarkStatus(next) => {
            *status = next;
            process_linear_single_event(
                RuntimeEvent::WatermarkStatus(next),
                producer_index,
                order,
                nodes,
                operators,
                counters,
            )
        }
        event @ (RuntimeEvent::Record(_) | RuntimeEvent::Watermark(_)) if status.is_idle() => {
            *status = WatermarkStatus::Active;
            process_linear_single_event(
                RuntimeEvent::WatermarkStatus(WatermarkStatus::Active),
                producer_index,
                order,
                nodes,
                operators,
                counters,
            )?;
            process_linear_single_event(event, producer_index, order, nodes, operators, counters)
        }
        event => {
            process_linear_single_event(event, producer_index, order, nodes, operators, counters)
        }
    }
}

fn process_linear_single_event(
    mut event: RuntimeEvent,
    producer_index: usize,
    order: &[StreamNodeId],
    nodes: &[&OperatorNode],
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    add_incremental_single_event_output(order[producer_index], &event, counters)?;

    for (index, node_id) in order.iter().enumerate().skip(producer_index + 1) {
        let node = nodes[index];
        let is_record = matches!(event, RuntimeEvent::Record(_));
        let record_index = if is_record {
            Some(add_incremental_records_in(counters, *node_id, 1)?)
        } else {
            None
        };

        match &node.operator {
            Operator::Map(mapper) => {
                event = match event {
                    RuntimeEvent::Record(record) => {
                        let value = callback(node, OperatorStage::Process, record_index, || {
                            mapper(&record)
                        })?;
                        RuntimeEvent::Record(RuntimeRecord::new(value, record.timestamp))
                    }
                    event => event,
                };
                add_incremental_single_event_output(*node_id, &event, counters)?;
            }
            Operator::Filter(predicate) => {
                if let RuntimeEvent::Record(record) = &event {
                    let keep = callback(node, OperatorStage::Process, record_index, || {
                        predicate(record)
                    })?;
                    if !keep {
                        break;
                    }
                }
                add_incremental_single_event_output(*node_id, &event, counters)?;
            }
            Operator::Reduce(_)
            | Operator::WindowReduce(_)
            | Operator::RichMap(_)
            | Operator::RichFlatMap(_)
            | Operator::RichFilter(_) => {
                let operator = operators
                    .get_mut(node_id)
                    .expect("stateful graph node was initialized");
                let next = run_incremental_call_with_record_index(node, record_index, || {
                    operator.process_event(&event)
                })?;
                if next.output.main.is_empty() && next.output.side_outputs.is_empty() {
                    add_incremental_output_metrics(*node_id, &next.output, counters)?;
                    return Ok(());
                }
                return process_linear_incremental_output(
                    next.output,
                    index,
                    order,
                    nodes,
                    operators,
                    counters,
                );
            }
            Operator::Sink { invoke, .. } => {
                if let RuntimeEvent::Record(record) = &event {
                    callback(node, OperatorStage::Process, record_index, || {
                        invoke(record)
                    })?;
                }
                return Ok(());
            }
            _ => return Err(unsupported_incremental_graph()),
        }
    }
    Ok(())
}

fn add_incremental_single_event_output(
    node_id: StreamNodeId,
    event: &RuntimeEvent,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    if matches!(event, RuntimeEvent::Record(_)) {
        let metrics = counters.entry(node_id).or_default();
        metrics.records_out = metrics
            .records_out
            .checked_add(1)
            .ok_or(ExecutionError::RecordCountOverflow { node_id })?;
    }
    Ok(())
}

/// Dispatches through a single-parent chain without building a node-output map
/// or cloning the incoming event vector at every operator.
fn process_linear_incremental_output(
    output: OperatorOutput,
    producer_index: usize,
    order: &[StreamNodeId],
    ordered_nodes: &[&OperatorNode],
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    let producer_id = order[producer_index];
    add_incremental_output_metrics(producer_id, &output, counters)?;
    let mut input = output;

    for (index, node_id) in order.iter().enumerate().skip(producer_index + 1) {
        let node = ordered_nodes[index];
        let output = match &node.operator {
            Operator::Map(mapper) => run_incremental_map(node, &input.main, mapper, counters)?,
            Operator::FlatMap(mapper) => {
                run_incremental_flat_map(node, &input.main, mapper, counters)?
            }
            Operator::Filter(predicate) => {
                run_incremental_filter(node, &input.main, predicate, counters)?
            }
            Operator::Reduce(_)
            | Operator::WindowReduce(_)
            | Operator::RichMap(_)
            | Operator::RichFlatMap(_)
            | Operator::RichFilter(_) => {
                let input_records = record_count(&input.main);
                let mut record_index =
                    add_incremental_records_in(counters, *node_id, input_records)?;
                let operator = operators
                    .get_mut(node_id)
                    .expect("stateful graph node was initialized");
                let mut output = OperatorOutput::default();
                for event in &input.main {
                    let is_record = matches!(event, RuntimeEvent::Record(_));
                    let next = run_incremental_call_with_record_index(
                        node,
                        is_record.then_some(record_index),
                        || operator.process_event(event),
                    )?;
                    append_operator_output(&mut output, next.output);
                    if is_record {
                        record_index += 1;
                    }
                }
                output
            }
            Operator::SideOutput(tag_id) => {
                let output = OperatorOutput::main(side_output_events(node, &input, tag_id)?);
                add_incremental_records_in(counters, *node_id, record_count(&output.main))?;
                output
            }
            Operator::Sink { invoke, .. } => {
                let mut record_index =
                    add_incremental_records_in(counters, *node_id, record_count(&input.main))?;
                for event in &input.main {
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
            Operator::Union
            | Operator::Source(_)
            | Operator::IteratorSource(_)
            | Operator::PollingSource(_)
            | Operator::RichBoundedSource(_) => {
                return Err(unsupported_incremental_graph());
            }
        };

        add_incremental_output_metrics(*node_id, &output, counters)?;
        input = output;
    }
    Ok(())
}

fn add_incremental_output_metrics(
    node_id: StreamNodeId,
    output: &OperatorOutput,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    let metrics = counters.entry(node_id).or_default();
    metrics.records_out = metrics
        .records_out
        .checked_add(record_count(&output.main))
        .ok_or(ExecutionError::RecordCountOverflow { node_id })?;
    metrics.late_records_dropped = metrics
        .late_records_dropped
        .saturating_add(output.late_records_dropped);
    Ok(())
}

fn run_incremental_map(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    mapper: &crate::graph::MapFn,
    counters: &mut ExecutionCounters,
) -> Result<OperatorOutput, ExecutionError> {
    let mut record_index =
        add_incremental_records_in(counters, node.descriptor.id, record_count(events))?;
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

fn run_incremental_flat_map(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    mapper: &crate::graph::FlatMapFn,
    counters: &mut ExecutionCounters,
) -> Result<OperatorOutput, ExecutionError> {
    let mut record_index =
        add_incremental_records_in(counters, node.descriptor.id, record_count(events))?;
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

fn run_incremental_filter(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    predicate: &crate::graph::FilterFn,
    counters: &mut ExecutionCounters,
) -> Result<OperatorOutput, ExecutionError> {
    let mut record_index =
        add_incremental_records_in(counters, node.descriptor.id, record_count(events))?;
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
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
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

fn run_source(
    node: &OperatorNode,
    source: &crate::graph::SourceFn,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    callback(node, OperatorStage::Process, None, || source())
}

fn run_rich_bounded_source(
    node: &OperatorNode,
    factory: &RichSourceFn,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let factory = Arc::clone(factory);
    let mut source = callback(node, OperatorStage::Process, None, || Ok(factory()))?;
    if let Err(error) = callback(node, OperatorStage::Open, None, || source.open()) {
        let close = callback(node, OperatorStage::Close, None, || source.close());
        return with_cleanup_failures(Err(error), close.err().into_iter().collect());
    }
    let run = callback(node, OperatorStage::Process, None, || source.run());
    let close = callback(node, OperatorStage::Close, None, || source.close());
    let events = with_cleanup_failures(run, close.err().into_iter().collect())?;
    Ok(finish_bounded_source(events))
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
    let mut operation = callback(node, OperatorStage::Process, None, || Ok(factory()))?;
    callback(node, OperatorStage::Open, None, || operation.open())?;

    let execution = (|| {
        let mut output = OperatorOutput::default();
        let mut record_index = 0;
        for event in input {
            let is_record = matches!(event, RuntimeEvent::Record(_));
            let next = run_incremental_call_with_record_index(
                node,
                is_record.then_some(record_index),
                || operation.process_event(event),
            )?;
            append_operator_output(&mut output, next.output);
            if is_record {
                record_index += 1;
            }
        }
        let finished = run_incremental_call(node, || operation.finish())?;
        append_operator_output(&mut output, finished.output);
        Ok(output)
    })();
    let close_errors = callback(node, OperatorStage::Close, None, || operation.close())
        .err()
        .into_iter()
        .collect();
    with_cleanup_failures(execution, close_errors)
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

struct UnionEventMerger {
    valve: StatusWatermarkValve,
    record_attributes: RecordAttributesCombiner,
}

impl UnionEventMerger {
    fn new(input_count: usize) -> Self {
        Self {
            valve: StatusWatermarkValve::new(input_count),
            record_attributes: RecordAttributesCombiner::new(input_count),
        }
    }
}

fn run_union(
    node: &OperatorNode,
    inputs: &[&OperatorOutput],
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let inputs = inputs
        .iter()
        .enumerate()
        .map(|(index, input)| (index, *input))
        .collect::<Vec<_>>();
    let mut merger = UnionEventMerger::new(inputs.len());
    run_union_inputs(node, &inputs, &mut merger)
}

fn run_union_inputs(
    node: &OperatorNode,
    inputs: &[(usize, &OperatorOutput)],
    merger: &mut UnionEventMerger,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let mut positions = vec![0usize; inputs.len()];
    let mut output = Vec::new();
    let mut valve_output = CollectedWatermarks::default();

    loop {
        let mut advanced = false;
        for (input_index, (channel, input)) in inputs.iter().enumerate() {
            let Some(event) = input.main.get(positions[input_index]) else {
                continue;
            };
            positions[input_index] += 1;
            advanced = true;
            match event {
                RuntimeEvent::Record(_) => output.push(event.clone()),
                RuntimeEvent::LatencyMarker(marker) => {
                    output.push(RuntimeEvent::LatencyMarker(*marker));
                }
                RuntimeEvent::RecordAttributes(attributes) => {
                    if let Some(attributes) = merger
                        .record_attributes
                        .input_record_attributes(*channel, *attributes)
                    {
                        output.push(RuntimeEvent::RecordAttributes(attributes));
                    }
                }
                RuntimeEvent::Watermark(watermark) => merger
                    .valve
                    .input_watermark(*channel, *watermark, &mut valve_output)
                    .map_err(|error| ExecutionError::WatermarkValveFailed {
                        node_id: node.descriptor.id,
                        message: error.to_string(),
                    })?,
                RuntimeEvent::WatermarkStatus(status) => merger
                    .valve
                    .input_watermark_status(*channel, *status, &mut valve_output)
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
    use super::{
        ExecutionError, OperatorStage, RecordAttributesCombiner,
        execute_incremental_graph_with_dispatch, incremental_graph_order,
        is_single_source_single_sink_chain, normalize_polling_source_event, run_map, run_union,
        side_output_events,
    };
    use crate::graph::{
        ExecutableGraph, GraphBuilder, Operator, OperatorOutput, RuntimeEvent, RuntimeRecord,
        SharedValue, StreamNodeId,
    };
    use flink_rs_core::{LatencyMarker, RecordAttributes, Watermark, WatermarkStatus};
    use std::sync::{Arc, Mutex};

    type CollectedRecords = Arc<Mutex<Vec<(i32, Option<i64>)>>>;

    fn side_output_graph() -> (ExecutableGraph, StreamNodeId) {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let side = builder.add_side_output::<i32, String>(source, "side".to_owned());
        builder.add_sink::<String>(
            side,
            Arc::new(|| Ok(())),
            Arc::new(|_| Ok(())),
            Arc::new(|| Ok(())),
        );
        (builder.executable_graph().unwrap(), side)
    }

    #[test]
    fn side_output_projection_rejects_a_mismatched_runtime_payload() {
        let (graph, side) = side_output_graph();
        let mut input = OperatorOutput::default();
        input.side_outputs.insert(
            "side".to_owned(),
            vec![RuntimeEvent::Record(RuntimeRecord::new(
                Arc::new(7_i32),
                Some(2),
            ))],
        );
        let error = side_output_events(&graph.nodes[&side], &input, "side")
            .err()
            .expect("projection should reject the wrong type");
        assert!(matches!(error, ExecutionError::OperatorFailed {
            node_id, stage: OperatorStage::Process, record_index: None, message, ..
        } if node_id == side && message.contains("side") && message.contains("String")));
    }

    #[test]
    fn side_output_projection_checks_the_selected_port_and_keeps_control_events() {
        let (graph, side) = side_output_graph();
        let node = &graph.nodes[&side];
        let mut input = OperatorOutput::main(vec![
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(42_i32), Some(1))),
            RuntimeEvent::Watermark(Watermark::new(5)),
        ]);
        input.side_outputs.insert(
            "side".to_owned(),
            vec![
                RuntimeEvent::Record(RuntimeRecord::new(Arc::new("selected".to_owned()), Some(2))),
                RuntimeEvent::Watermark(Watermark::new(5)),
            ],
        );
        let selected = side_output_events(node, &input, "side").unwrap();
        assert_eq!(selected.len(), 2);
        let RuntimeEvent::Record(record) = &selected[0] else {
            panic!("expected selected record");
        };
        assert_eq!(record.value.downcast_ref::<String>().unwrap(), "selected");
        assert_eq!(record.timestamp, Some(2));
        assert!(
            matches!(selected[1], RuntimeEvent::Watermark(watermark) if watermark == Watermark::new(5))
        );
        let absent = side_output_events(node, &input, "absent").unwrap();
        assert_eq!(absent.len(), 1);
        assert!(
            matches!(absent[0], RuntimeEvent::Watermark(watermark) if watermark == Watermark::new(5))
        );
    }

    fn linear_map_graph(collected: CollectedRecords) -> ExecutableGraph {
        let mut builder = GraphBuilder::new();
        let events = vec![
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(3), Some(10))),
            RuntimeEvent::Watermark(Watermark::new(10)),
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(8), Some(20))),
            RuntimeEvent::Watermark(Watermark::MAX),
        ];
        let source = builder.add_source::<i32>("source", Arc::new(move || Ok(events.clone())));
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
            Arc::new(move |record| {
                let value = *record.value.downcast_ref::<i32>().unwrap();
                collected.lock().unwrap().push((value, record.timestamp));
                Ok(())
            }),
            Arc::new(|| Ok(())),
        );
        builder.executable_graph().unwrap()
    }

    #[test]
    fn linear_dispatch_matches_general_dispatch_for_records_and_control_events() {
        let general_records = Arc::new(Mutex::new(Vec::new()));
        let general_graph = linear_map_graph(Arc::clone(&general_records));
        let order = incremental_graph_order(&general_graph).unwrap();
        assert!(is_single_source_single_sink_chain(
            &order,
            &general_graph.nodes
        ));
        let general_report = execute_incremental_graph_with_dispatch(general_graph, false).unwrap();

        let linear_records = Arc::new(Mutex::new(Vec::new()));
        let linear_graph = linear_map_graph(Arc::clone(&linear_records));
        let linear_report = execute_incremental_graph_with_dispatch(linear_graph, true).unwrap();

        assert_eq!(linear_report, general_report);
        assert_eq!(
            *linear_records.lock().unwrap(),
            *general_records.lock().unwrap()
        );
        assert_eq!(
            *linear_records.lock().unwrap(),
            vec![(4, Some(10)), (9, Some(20))]
        );
    }

    #[test]
    fn linear_dispatch_rejects_fanout_graphs() {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let mapped =
            builder.add_map::<i32, i32>(source, Arc::new(|record| Ok(Arc::clone(&record.value))));
        builder.add_sink::<i32>(
            mapped,
            Arc::new(|| Ok(())),
            Arc::new(|_| Ok(())),
            Arc::new(|| Ok(())),
        );
        builder.add_sink::<i32>(
            mapped,
            Arc::new(|| Ok(())),
            Arc::new(|_| Ok(())),
            Arc::new(|| Ok(())),
        );
        let graph = builder.executable_graph().unwrap();
        let order = incremental_graph_order(&graph).unwrap();

        assert!(!is_single_source_single_sink_chain(&order, &graph.nodes));
    }

    #[test]
    fn polling_source_events_reactivate_an_idle_source_before_forwarding() {
        let mut status = WatermarkStatus::Idle;
        let record = normalize_polling_source_event(
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(7), Some(12))),
            &mut status,
        );

        assert_eq!(status, WatermarkStatus::Active);
        assert!(matches!(
            record.as_slice(),
            [
                RuntimeEvent::WatermarkStatus(WatermarkStatus::Active),
                RuntimeEvent::Record(_)
            ]
        ));

        let mut status = WatermarkStatus::Idle;
        let watermark = normalize_polling_source_event(
            RuntimeEvent::Watermark(Watermark::new(20)),
            &mut status,
        );

        assert_eq!(status, WatermarkStatus::Active);
        assert!(matches!(
            watermark.as_slice(),
            [
                RuntimeEvent::WatermarkStatus(WatermarkStatus::Active),
                RuntimeEvent::Watermark(value)
            ] if *value == Watermark::new(20)
        ));
    }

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

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Put incremental source polling and graph scheduling control in a dedicated module.

use super::*;

/// Runs bounded and polling inputs through the event-at-a-time executor.
pub(super) fn execute_incremental_graph(
    graph: ExecutableGraph,
) -> Result<ExecutionReport, ExecutionError> {
    execute_incremental_graph_with_dispatch(graph, true)
}

pub(super) fn execute_incremental_graph_with_dispatch(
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
    let mut operators = IncrementalOperators::for_order(&order);
    let mut union_states = HashMap::<StreamNodeId, UnionEventMerger>::new();
    let setup = (|| {
        for (order_index, node_id) in order.iter().enumerate() {
            let node = graph.nodes.get(node_id).expect("validated graph node");
            let source = build_incremental_source(node)?;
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
                operators.insert(node_id.index(), operator);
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
    // from_record_source iterators emit records and a runtime final watermark only.
    // They start active and cannot emit idle status events, so skip status normalization.
    let direct_iterator_dispatch = single_event_dispatch
        && sources.len() == 1
        && matches!(&sources[0].source, IncrementalSource::Iterator { .. });
    let direct_iterator_map_sink_dispatch = direct_iterator_dispatch
        && order.len() == 3
        && matches!(&ordered_nodes[1].operator, Operator::Map(_))
        && matches!(&ordered_nodes[2].operator, Operator::Sink { .. });
    let (execution, loop_operators) = if direct_iterator_map_sink_dispatch {
        execute_incremental_source_loop::<DirectIteratorMapSinkDispatch>(
            &graph,
            &order,
            &ordered_nodes,
            linear_dispatch,
            single_event_dispatch,
            has_polling_sources,
            &mut sources,
            operators,
            &mut union_states,
        )
    } else if direct_iterator_dispatch {
        execute_incremental_source_loop::<DirectIteratorEventDispatch>(
            &graph,
            &order,
            &ordered_nodes,
            linear_dispatch,
            single_event_dispatch,
            has_polling_sources,
            &mut sources,
            operators,
            &mut union_states,
        )
    } else {
        execute_incremental_source_loop::<SourceStatusEventDispatch>(
            &graph,
            &order,
            &ordered_nodes,
            linear_dispatch,
            single_event_dispatch,
            has_polling_sources,
            &mut sources,
            operators,
            &mut union_states,
        )
    };
    operators = loop_operators;

    let execution = with_cleanup_failures(
        execution,
        close_incremental_sinks(&opened_sinks, &graph.nodes),
    );
    let execution = with_cleanup_failures(
        execution,
        close_incremental_operators(&opened_operators, &mut operators, &graph.nodes),
    );
    let counters = with_cleanup_failures(execution, close_sources(&mut sources, &graph.nodes))?;
    let metrics = incremental_metrics(&order, &counters);

    Ok(ExecutionReport {
        plan: graph.plan,
        node_metrics: metrics,
    })
}

trait SingleEventSourceDispatch {
    const DIRECT_ITERATOR: bool;

    fn process_single_event(
        event: RuntimeEvent,
        status: &mut WatermarkStatus,
        producer_index: usize,
        order: &[StreamNodeId],
        nodes: &[&OperatorNode],
        operators: &mut IncrementalOperators,
        counters: &mut ExecutionCounters,
    ) -> Result<(), ExecutionError>;
}
struct SourceStatusEventDispatch;
impl SingleEventSourceDispatch for SourceStatusEventDispatch {
    const DIRECT_ITERATOR: bool = false;

    fn process_single_event(
        event: RuntimeEvent,
        status: &mut WatermarkStatus,
        producer_index: usize,
        order: &[StreamNodeId],
        nodes: &[&OperatorNode],
        operators: &mut IncrementalOperators,
        counters: &mut ExecutionCounters,
    ) -> Result<(), ExecutionError> {
        process_linear_source_event(
            event,
            status,
            producer_index,
            order,
            nodes,
            operators,
            counters,
        )
    }
}
struct DirectIteratorEventDispatch;
impl SingleEventSourceDispatch for DirectIteratorEventDispatch {
    const DIRECT_ITERATOR: bool = true;

    fn process_single_event(
        event: RuntimeEvent,
        _status: &mut WatermarkStatus,
        producer_index: usize,
        order: &[StreamNodeId],
        nodes: &[&OperatorNode],
        operators: &mut IncrementalOperators,
        counters: &mut ExecutionCounters,
    ) -> Result<(), ExecutionError> {
        process_linear_single_event(event, producer_index, order, nodes, operators, counters)
    }
}

struct DirectIteratorMapSinkDispatch;
impl SingleEventSourceDispatch for DirectIteratorMapSinkDispatch {
    const DIRECT_ITERATOR: bool = true;

    fn process_single_event(
        event: RuntimeEvent,
        _status: &mut WatermarkStatus,
        producer_index: usize,
        order: &[StreamNodeId],
        nodes: &[&OperatorNode],
        _operators: &mut IncrementalOperators,
        counters: &mut ExecutionCounters,
    ) -> Result<(), ExecutionError> {
        process_linear_map_sink_event(event, producer_index, order, nodes, counters)
    }
}

fn execute_incremental_source_loop<D: SingleEventSourceDispatch>(
    graph: &ExecutableGraph,
    order: &[StreamNodeId],
    ordered_nodes: &[&OperatorNode],
    linear_dispatch: bool,
    single_event_dispatch: bool,
    has_polling_sources: bool,
    sources: &mut [IncrementalSourceState],
    mut operators: IncrementalOperators,
    union_states: &mut HashMap<StreamNodeId, UnionEventMerger>,
) -> (
    Result<ExecutionCounters, ExecutionError>,
    IncrementalOperators,
) {
    let execution = (|| {
        run_rich_bounded_sources(sources, &graph.nodes)?;
        let mut counters = ExecutionCounters::default();
        let mut next_source_index = 0;
        loop {
            let (max_wait, timer_snapshots) = if has_polling_sources {
                prepare_polling_source_wait(
                    &order,
                    &graph.nodes,
                    &mut operators,
                    union_states,
                    &mut counters,
                )?
            } else {
                (None, PollingTimerSnapshots::new())
            };
            let (source_index, result, waited) = if sources.len() == 1 {
                let source = &mut sources[0];
                let result = poll_incremental_source(source, &graph.nodes, max_wait)?;
                (0, result, max_wait)
            } else {
                poll_multi_source(sources, &graph.nodes, max_wait, &mut next_source_index)?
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
                    union_states,
                    &mut counters,
                )?;
            }
            match result {
                RuntimeSourcePoll::Event(event) => {
                    if D::DIRECT_ITERATOR {
                        D::process_single_event(
                            event,
                            &mut sources[source_index].status,
                            source_order_index,
                            &order,
                            &ordered_nodes,
                            &mut operators,
                            &mut counters,
                        )?;
                    } else if single_event_dispatch {
                        D::process_single_event(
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
                                    union_states,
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
                        union_states,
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
                            union_states,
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
                            union_states,
                            &mut counters,
                        )?;
                    }
                    sources[source_index].finished = true;
                    close_source(&mut sources[source_index], &graph.nodes)?;
                    if !sources.iter().all(|source| source.finished) {
                        continue;
                    }
                    for (index, node_id) in order.iter().enumerate() {
                        let Some(operator) = operators.get_mut(node_id.index()) else {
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
                            union_states,
                            &mut counters,
                        )?;
                    }
                    return Ok(counters);
                }
            }
        }
    })();
    (execution, operators)
}
fn incremental_metrics(order: &[StreamNodeId], counters: &ExecutionCounters) -> Vec<NodeMetrics> {
    order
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
        .collect()
}

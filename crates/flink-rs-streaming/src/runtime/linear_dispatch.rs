// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep linear single-event fast paths separate from general DAG dispatch.

use super::*;

pub(super) fn is_single_source_single_sink_chain(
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
            if !matches!(
                &node.operator,
                Operator::Sink { .. } | Operator::ParallelSink(_)
            ) || child_counts.contains_key(node_id)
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
            || matches!(
                &node.operator,
                Operator::Sink { .. } | Operator::ParallelSink(_)
            )
        {
            return false;
        }
    }

    true
}

pub(super) fn is_single_event_linear_chain(
    order: &[StreamNodeId],
    nodes: &[&OperatorNode],
) -> bool {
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

pub(super) fn process_linear_source_event(
    event: RuntimeEvent,
    status: &mut WatermarkStatus,
    producer_index: usize,
    order: &[StreamNodeId],
    nodes: &[&OperatorNode],
    operators: &mut IncrementalOperators,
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

pub(super) fn process_linear_single_event(
    mut event: RuntimeEvent,
    producer_index: usize,
    order: &[StreamNodeId],
    nodes: &[&OperatorNode],
    operators: &mut IncrementalOperators,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    add_incremental_single_event_output(order[producer_index], &event, counters)?;

    for (index, node_id) in order.iter().enumerate().skip(producer_index + 1) {
        let node = nodes[index];
        let is_record = matches!(event, RuntimeEvent::Record(_));
        let record_index = if is_record {
            Some(if matches!(&node.operator, Operator::Map(_)) {
                add_incremental_mapped_record(counters, *node_id)?
            } else {
                add_incremental_records_in(counters, *node_id, 1)?
            })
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
                        RuntimeEvent::Record(mapped_record(
                            node,
                            value,
                            record.timestamp,
                            record.subtask,
                        ))
                    }
                    event => event,
                };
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
                    .get_mut(node_id.index())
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

pub(super) fn add_incremental_single_event_output(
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
pub(super) fn process_linear_incremental_output(
    output: OperatorOutput,
    producer_index: usize,
    order: &[StreamNodeId],
    ordered_nodes: &[&OperatorNode],
    operators: &mut IncrementalOperators,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    let producer_id = order[producer_index];
    add_incremental_output_metrics(producer_id, &output, counters)?;
    let mut input = output;

    for (index, node_id) in order.iter().enumerate().skip(producer_index + 1) {
        let node = ordered_nodes[index];
        let output = match &node.operator {
            Operator::Map(mapper) => run_incremental_map(node, &input.main, mapper, counters)?,
            Operator::KeyGroupPartition {
                assign,
                parallelism,
            } => {
                let first_record_index =
                    add_incremental_records_in(counters, *node_id, record_count(&input.main))?;
                OperatorOutput::main(run_key_group_partition(
                    node,
                    &input.main,
                    assign,
                    *parallelism,
                    first_record_index,
                )?)
            }
            Operator::RebalancePartition { .. } => {
                let first_record_index =
                    add_incremental_records_in(counters, *node_id, record_count(&input.main))?;
                let state = operators
                    .rebalance_mut(node_id.index())
                    .expect("rebalance routing state was initialized");
                OperatorOutput::main(run_round_robin_partition(
                    node,
                    &input.main,
                    state,
                    first_record_index,
                )?)
            }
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
                    .get_mut(node_id.index())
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
            Operator::ParallelSink(_) => {
                let mut record_index =
                    add_incremental_records_in(counters, *node_id, record_count(&input.main))?;
                let sinks = operators
                    .sinks_mut(node_id.index())
                    .expect("parallel sink instances were initialized");
                for event in &input.main {
                    let RuntimeEvent::Record(record) = event else {
                        continue;
                    };
                    sinks.invoke(node, record, record_index)?;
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

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep fanout routing and incremental event delivery separate from scheduling.

use super::*;

pub(super) fn process_incremental_output(
    output: OperatorOutput,
    producer_index: usize,
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut IncrementalOperators,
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
            Operator::KeyGroupPartition {
                assign,
                parallelism,
            } => {
                let first_record_index =
                    add_incremental_records_in(counters, *node_id, record_count(&events))?;
                OperatorOutput::main(run_key_group_partition(
                    node,
                    &events,
                    assign,
                    *parallelism,
                    first_record_index,
                )?)
            }
            Operator::RebalancePartition { parallelism: _ } => {
                let first_record_index =
                    add_incremental_records_in(counters, *node_id, record_count(&events))?;
                let state = operators
                    .rebalance_mut(node_id.index())
                    .expect("rebalance routing state was initialized");
                OperatorOutput::main(run_round_robin_partition(
                    node,
                    &events,
                    state,
                    first_record_index,
                )?)
            }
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
                    .get_mut(node_id.index())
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
            Operator::ParallelSink(_) => {
                let mut record_index =
                    add_incremental_records_in(counters, *node_id, record_count(&events))?;
                let sinks = operators
                    .sinks_mut(node_id.index())
                    .expect("parallel sink instances were initialized");
                for event in &events {
                    let RuntimeEvent::Record(record) = event else {
                        continue;
                    };
                    sinks.invoke(node, record, record_index)?;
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

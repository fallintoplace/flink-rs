// SPDX-License-Identifier: MIT OR Apache-2.0
//! Group incremental map, flat-map, and filter execution.

use super::*;

pub(super) fn run_incremental_map(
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
                output.push(RuntimeEvent::Record(mapped_record(
                    node,
                    value,
                    record.timestamp,
                    record.subtask,
                )));
                record_index += 1;
            }
            event => output.push(event.clone()),
        }
    }
    Ok(OperatorOutput::main(output))
}

pub(super) fn run_incremental_flat_map(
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
                    RuntimeEvent::Record(mapped_record(
                        node,
                        value,
                        record.timestamp,
                        record.subtask,
                    ))
                }));
                record_index += 1;
            }
            event => output.push(event.clone()),
        }
    }
    Ok(OperatorOutput::main(output))
}

pub(super) fn run_key_group_partition(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    assign: &PartitionFn,
    parallelism: usize,
    first_record_index: usize,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    run_partition(
        node,
        events,
        assign,
        parallelism,
        first_record_index,
        "key-group partition",
    )
}

pub(super) fn run_custom_partition(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    assign: &PartitionFn,
    parallelism: usize,
    first_record_index: usize,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    run_partition(
        node,
        events,
        assign,
        parallelism,
        first_record_index,
        "custom partition",
    )
}

fn run_partition(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    assign: &PartitionFn,
    parallelism: usize,
    first_record_index: usize,
    partition_name: &str,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let mut record_index = first_record_index;
    let mut output = Vec::with_capacity(events.len());
    for event in events {
        match event {
            RuntimeEvent::Record(record) => {
                let (value, subtask) =
                    callback(node, OperatorStage::Process, Some(record_index), || {
                        assign(record)
                    })?;
                if subtask >= parallelism {
                    return Err(operator_failure(
                        node,
                        Some(record_index),
                        format!(
                            "{partition_name} selected subtask {subtask} outside 0..{parallelism}"
                        ),
                    ));
                }
                output.push(RuntimeEvent::Record(
                    RuntimeRecord::new(value, record.timestamp).with_subtask(subtask),
                ));
                record_index += 1;
            }
            event => output.push(event.clone()),
        }
    }
    Ok(output)
}

pub(super) fn run_round_robin_partition(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    state: &mut RoundRobinPartitionState,
    first_record_index: usize,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    let mut record_index = first_record_index;
    let mut output = Vec::with_capacity(events.len());
    for event in events {
        match event {
            RuntimeEvent::Record(record) => {
                let Some(subtask) = state.next_subtask(record.subtask) else {
                    return Err(operator_failure(
                        node,
                        Some(record_index),
                        format!(
                            "record routes from input subtask {}, but this partition has {} input subtasks",
                            record.subtask,
                            state.input_parallelism()
                        ),
                    ));
                };
                output.push(RuntimeEvent::Record(record.clone().with_subtask(subtask)));
                record_index += 1;
            }
            event => output.push(event.clone()),
        }
    }
    Ok(output)
}

pub(super) fn run_incremental_filter(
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

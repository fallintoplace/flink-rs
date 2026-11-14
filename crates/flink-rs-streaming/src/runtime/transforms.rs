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
                output.push(RuntimeEvent::Record(value));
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
                    RuntimeEvent::Record(RuntimeRecord::with_subtask(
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

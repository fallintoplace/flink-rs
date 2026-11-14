// SPDX-License-Identifier: MIT OR Apache-2.0
//! Separate bounded source and operator callbacks from runtime scheduling.

use super::*;

pub(super) fn run_source(
    node: &OperatorNode,
    source: &crate::graph::SourceFn,
) -> Result<Vec<RuntimeEvent>, ExecutionError> {
    callback(node, OperatorStage::Process, None, || source())
}

pub(super) fn run_rich_bounded_source(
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

pub(super) fn run_map(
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
    Ok(output)
}

pub(super) fn run_flat_map(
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
    Ok(output)
}

pub(super) fn run_filter(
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

pub(super) fn run_incremental_batch(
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

pub(super) fn run_parallel_sink_batch(
    node: &OperatorNode,
    events: &[RuntimeEvent],
    parallelism: usize,
    factory: &crate::graph::SinkFactoryFn,
) -> Result<(), ExecutionError> {
    let mut sinks = ParallelSinkInstances::new(node, parallelism, factory)?;
    for _ in 0..parallelism {
        if let Err(error) = sinks.open_next(node) {
            return Err(combine_failures(error, sinks.close_opened(node)));
        }
    }

    let execution = (|| {
        let mut record_index = 0;
        for event in events {
            let RuntimeEvent::Record(record) = event else {
                continue;
            };
            sinks.invoke(node, record, record_index)?;
            record_index += 1;
        }
        Ok(())
    })();
    with_cleanup_failures(execution, sinks.close_opened(node))
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep union input ordering, watermark valves, and backlog status aggregation together.

use super::*;

pub(super) struct UnionEventMerger {
    pub(super) valve: StatusWatermarkValve,
    pub(super) record_attributes: RecordAttributesCombiner,
    input_parallelisms: Vec<usize>,
    output_parallelism: usize,
    next_subtasks: Vec<Vec<usize>>,
}

impl UnionEventMerger {
    pub(super) fn new(input_count: usize) -> Self {
        Self::with_parallelism(vec![1; input_count], 1)
    }

    pub(super) fn with_parallelism(
        input_parallelisms: Vec<usize>,
        output_parallelism: usize,
    ) -> Self {
        let input_count = input_parallelisms.len();
        Self {
            valve: StatusWatermarkValve::new(input_count),
            record_attributes: RecordAttributesCombiner::new(input_count),
            next_subtasks: input_parallelisms
                .iter()
                .map(|parallelism| vec![0; *parallelism])
                .collect(),
            input_parallelisms,
            output_parallelism,
        }
    }

    fn forward_event(
        &mut self,
        node: &OperatorNode,
        channel: usize,
        event: &RuntimeEvent,
        output: &mut Vec<RuntimeEvent>,
        valve_output: &mut CollectedWatermarks,
    ) -> Result<(), ExecutionError> {
        match event {
            RuntimeEvent::Record(record) => {
                let input_parallelism = self.input_parallelisms[channel];
                if record.subtask >= input_parallelism {
                    return Err(operator_failure(
                        node,
                        None,
                        format!(
                            "record routes to input subtask {}, but this union input has {} subtasks",
                            record.subtask, input_parallelism
                        ),
                    ));
                }

                if input_parallelism == self.output_parallelism {
                    output.push(event.clone());
                } else {
                    let next_subtask = &mut self.next_subtasks[channel][record.subtask];
                    let subtask = *next_subtask;
                    *next_subtask = (subtask + 1) % self.output_parallelism;
                    output.push(RuntimeEvent::Record(record.clone().with_subtask(subtask)));
                }
            }
            RuntimeEvent::LatencyMarker(marker) => {
                output.push(RuntimeEvent::LatencyMarker(*marker));
            }
            RuntimeEvent::RecordAttributes(attributes) => {
                if let Some(attributes) = self
                    .record_attributes
                    .input_record_attributes(channel, *attributes)
                {
                    output.push(RuntimeEvent::RecordAttributes(attributes));
                }
            }
            RuntimeEvent::Watermark(watermark) => self
                .valve
                .input_watermark(channel, *watermark, valve_output)
                .map_err(|error| ExecutionError::WatermarkValveFailed {
                    node_id: node.descriptor.id,
                    message: error.to_string(),
                })?,
            RuntimeEvent::WatermarkStatus(status) => self
                .valve
                .input_watermark_status(channel, *status, valve_output)
                .map_err(|error| ExecutionError::WatermarkValveFailed {
                    node_id: node.descriptor.id,
                    message: error.to_string(),
                })?,
        }
        output.append(&mut valve_output.0);
        Ok(())
    }
}

pub(super) fn run_union(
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

pub(super) fn run_union_inputs(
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
            merger.forward_event(node, *channel, event, &mut output, &mut valve_output)?;
        }
        if !advanced {
            break;
        }
    }

    Ok(output)
}

pub(super) struct RecordAttributesCombiner {
    input_attributes: Vec<Option<RecordAttributes>>,
    backlog_inputs: usize,
    undefined_inputs: usize,
    last_output: Option<RecordAttributes>,
}

impl RecordAttributesCombiner {
    pub(super) fn new(input_count: usize) -> Self {
        Self {
            input_attributes: vec![None; input_count],
            backlog_inputs: 0,
            undefined_inputs: input_count,
            last_output: None,
        }
    }

    pub(super) fn input_record_attributes(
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

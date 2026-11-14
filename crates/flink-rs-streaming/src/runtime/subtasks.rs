// SPDX-License-Identifier: MIT OR Apache-2.0
//! Route local records and control events to independent operator subtasks.

use super::*;

pub(super) fn subtask_parallelism(
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> HashMap<StreamNodeId, usize> {
    let mut parallelism_by_node = HashMap::with_capacity(order.len());

    for node_id in order {
        let node = nodes.get(node_id).expect("validated graph node");
        let upstream_parallelism = node
            .parents
            .iter()
            .filter_map(|parent| parallelism_by_node.get(parent))
            .copied()
            .max()
            .unwrap_or(1);
        let parallelism = match &node.operator {
            Operator::KeyGroupPartition { parallelism, .. } => *parallelism,
            Operator::RebalancePartition { parallelism }
            | Operator::RescalePartition { parallelism } => *parallelism,
            _ if node.descriptor.kind == StreamNodeKind::KeyBy => 1,
            _ => upstream_parallelism,
        };
        parallelism_by_node.insert(*node_id, parallelism);
    }

    parallelism_by_node
}

pub(super) struct RoundRobinPartitionState {
    next_subtasks: Vec<usize>,
    output_subtasks: Vec<usize>,
    ranges_by_input_subtask: Vec<(usize, usize)>,
}

impl RoundRobinPartitionState {
    pub(super) fn new(input_parallelism: usize, output_parallelism: usize) -> Self {
        let output_subtasks = (0..output_parallelism).collect::<Vec<_>>();
        Self {
            next_subtasks: vec![0; input_parallelism],
            ranges_by_input_subtask: vec![(0, output_parallelism); input_parallelism],
            output_subtasks,
        }
    }

    pub(super) fn for_rescale(input_parallelism: usize, output_parallelism: usize) -> Self {
        // Pointwise connections group output subtasks by input subtask. Mirror
        // uneven ratios to keep the same group boundaries Flink builds.
        let mut output_subtasks = Vec::with_capacity(input_parallelism.max(output_parallelism));
        let mut ranges_by_input_subtask = Vec::with_capacity(input_parallelism);

        if input_parallelism <= output_parallelism {
            let factor = output_parallelism as f32 / input_parallelism as f32;
            for input_subtask in 0..input_parallelism {
                let range_start = output_subtasks.len();
                if output_parallelism % input_parallelism == 0 {
                    let targets_per_subtask = output_parallelism / input_parallelism;
                    let first_target = input_subtask * targets_per_subtask;
                    output_subtasks.extend(first_target..first_target + targets_per_subtask);
                } else {
                    let mirror_subtask = input_parallelism - 1 - input_subtask;
                    let first_mirror_target = (mirror_subtask as f32 * factor) as usize;
                    let end_mirror_target = if mirror_subtask == input_parallelism - 1 {
                        output_parallelism
                    } else {
                        ((mirror_subtask + 1) as f32 * factor) as usize
                    };
                    output_subtasks.extend(
                        (first_mirror_target..end_mirror_target)
                            .map(|target| output_parallelism - 1 - target),
                    );
                }
                ranges_by_input_subtask.push((range_start, output_subtasks.len()));
            }
        } else {
            let factor = input_parallelism as f32 / output_parallelism as f32;
            for input_subtask in 0..input_parallelism {
                let range_start = output_subtasks.len();
                let target = if input_parallelism % output_parallelism == 0 {
                    input_subtask / (input_parallelism / output_parallelism)
                } else {
                    let mirror_subtask = input_parallelism - 1 - input_subtask;
                    let mirror_target = (mirror_subtask as f32 / factor) as usize;
                    output_parallelism - 1 - mirror_target
                };
                output_subtasks.push(target);
                ranges_by_input_subtask.push((range_start, output_subtasks.len()));
            }
        }

        Self {
            next_subtasks: vec![0; input_parallelism],
            output_subtasks,
            ranges_by_input_subtask,
        }
    }

    pub(super) fn next_subtask(&mut self, input_subtask: usize) -> Option<usize> {
        let (start, end) = *self.ranges_by_input_subtask.get(input_subtask)?;
        let next_subtask = self.next_subtasks.get_mut(input_subtask)?;
        let target = *self.output_subtasks.get(start + *next_subtask)?;
        *next_subtask = if start + *next_subtask + 1 == end {
            0
        } else {
            *next_subtask + 1
        };
        Some(target)
    }

    pub(super) fn input_parallelism(&self) -> usize {
        self.next_subtasks.len()
    }
}

pub(super) struct ParallelIncrementalOperator {
    operators: Vec<Box<dyn IncrementalOperator>>,
    opened: usize,
    records_seen: usize,
}

impl ParallelIncrementalOperator {
    pub(super) fn new(parallelism: usize, factory: &IncrementalFactoryFn) -> Self {
        let operators = (0..parallelism).map(|_| factory()).collect();
        Self {
            operators,
            opened: 0,
            records_seen: 0,
        }
    }

    fn process_routed_event(
        &mut self,
        event: &RuntimeEvent,
    ) -> Result<IncrementalOutput, BatchError> {
        let RuntimeEvent::Record(record) = event else {
            unreachable!("routed record handler receives only records")
        };
        let record_index = self.records_seen;
        self.records_seen = self.records_seen.saturating_add(1);
        let Some(operator) = self.operators.get_mut(record.subtask) else {
            return Err(BatchError {
                record_index: Some(record_index),
                message: format!(
                    "record routes to subtask {}, but this operator has {} subtasks",
                    record.subtask,
                    self.operators.len()
                ),
            });
        };

        let mut output = operator.process_event(event).map_err(|mut error| {
            if error.record_index.is_some() {
                error.record_index = Some(record_index);
            }
            error
        })?;
        set_output_subtask(&mut output.output, record.subtask);
        Ok(output)
    }

    fn process_broadcast_event(
        &mut self,
        event: &RuntimeEvent,
    ) -> Result<IncrementalOutput, BatchError> {
        let mut outputs = Vec::with_capacity(self.operators.len());
        for (subtask, operator) in self.operators.iter_mut().enumerate() {
            let mut output = operator.process_event(event)?;
            set_output_subtask(&mut output.output, subtask);
            outputs.push(output);
        }
        Ok(merge_subtask_outputs(outputs, Some(event)))
    }

    fn process_all(
        &mut self,
        operation: impl Fn(&mut dyn IncrementalOperator) -> Result<IncrementalOutput, BatchError>,
    ) -> Result<IncrementalOutput, BatchError> {
        let mut outputs = Vec::with_capacity(self.operators.len());
        for (subtask, operator) in self.operators.iter_mut().enumerate() {
            let mut output = operation(operator.as_mut())?;
            set_output_subtask(&mut output.output, subtask);
            outputs.push(output);
        }
        Ok(merge_subtask_outputs(outputs, None))
    }
}

fn open_subtask(operator: &mut dyn IncrementalOperator) -> Result<(), String> {
    match catch_unwind(AssertUnwindSafe(|| operator.open())) {
        Ok(result) => result,
        Err(payload) => Err(panic_message(payload)),
    }
}

fn close_subtask(operator: &mut dyn IncrementalOperator) -> Result<(), String> {
    match catch_unwind(AssertUnwindSafe(|| operator.close())) {
        Ok(result) => result,
        Err(payload) => Err(panic_message(payload)),
    }
}

impl IncrementalOperator for ParallelIncrementalOperator {
    fn open(&mut self) -> Result<(), String> {
        for index in 0..self.operators.len() {
            if let Err(error) = open_subtask(self.operators[index].as_mut()) {
                let mut close_errors = Vec::new();
                while self.opened > 0 {
                    self.opened -= 1;
                    if let Err(close_error) = close_subtask(self.operators[self.opened].as_mut()) {
                        close_errors.push(close_error);
                    }
                }
                if close_errors.is_empty() {
                    return Err(error);
                }
                close_errors.reverse();
                return Err(format!(
                    "{error}; closing earlier subtasks failed: {}",
                    close_errors.join("; ")
                ));
            }
            self.opened += 1;
        }
        Ok(())
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        if matches!(event, RuntimeEvent::Record(_)) {
            self.process_routed_event(event)
        } else {
            self.process_broadcast_event(event)
        }
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.process_all(|operator| operator.on_processing_time())
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.process_all(|operator| operator.finish())
    }

    fn close(&mut self) -> Result<(), String> {
        let mut errors = Vec::new();
        while self.opened > 0 {
            self.opened -= 1;
            if let Err(error) = close_subtask(self.operators[self.opened].as_mut()) {
                errors.push(error);
            }
        }
        errors.reverse();
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }

    fn current_processing_time(&self) -> i64 {
        self.operators
            .iter()
            .map(|operator| operator.current_processing_time())
            .max()
            .unwrap_or(i64::MIN)
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        self.operators
            .iter()
            .filter_map(|operator| operator.next_processing_time_timer())
            .min()
    }

    fn processing_time_snapshots(&self) -> ProcessingTimeSnapshots {
        ProcessingTimeSnapshots::from_iter(
            self.operators
                .iter()
                .flat_map(|operator| operator.processing_time_snapshots().into_iter()),
        )
    }
}

fn set_output_subtask(output: &mut OperatorOutput, subtask: usize) {
    for events in std::iter::once(&mut output.main).chain(output.side_outputs.values_mut()) {
        for event in events {
            if let RuntimeEvent::Record(record) = event {
                record.subtask = subtask;
            }
        }
    }
}

fn merge_subtask_outputs(
    outputs: Vec<IncrementalOutput>,
    broadcast_event: Option<&RuntimeEvent>,
) -> IncrementalOutput {
    let mut merged = OperatorOutput::default();
    let mut control_events = Vec::new();
    let mut current_processing_time = i64::MIN;
    let mut next_processing_time_timer = None::<i64>;

    for mut output in outputs {
        current_processing_time = current_processing_time.max(output.current_processing_time);
        next_processing_time_timer = match (
            next_processing_time_timer,
            output.next_processing_time_timer,
        ) {
            (Some(current), Some(next)) => Some(current.min(next)),
            (Some(current), None) => Some(current),
            (None, Some(next)) => Some(next),
            (None, None) => None,
        };
        merge_event_list(
            &mut merged.main,
            &mut control_events,
            &mut output.output.main,
            broadcast_event,
        );
        merged.late_records_dropped = merged
            .late_records_dropped
            .saturating_add(output.output.late_records_dropped);
        for (tag_id, mut events) in output.output.side_outputs {
            let target = merged.side_outputs.entry(tag_id).or_default();
            merge_event_list(target, &mut control_events, &mut events, broadcast_event);
        }
    }

    if let Some(control) = control_events.pop() {
        merged.main.push(control);
    }

    IncrementalOutput {
        output: merged,
        current_processing_time,
        next_processing_time_timer,
    }
}

fn merge_event_list(
    target: &mut Vec<RuntimeEvent>,
    control_events: &mut Vec<RuntimeEvent>,
    events: &mut Vec<RuntimeEvent>,
    broadcast_event: Option<&RuntimeEvent>,
) {
    for event in events.drain(..) {
        if is_broadcast_control(&event, broadcast_event) {
            if control_events.is_empty() {
                control_events.push(event);
            }
        } else {
            target.push(event);
        }
    }
}

fn is_broadcast_control(event: &RuntimeEvent, input: Option<&RuntimeEvent>) -> bool {
    matches!(
        (event, input),
        (
            RuntimeEvent::LatencyMarker(_),
            Some(RuntimeEvent::LatencyMarker(_))
        ) | (
            RuntimeEvent::RecordAttributes(_),
            Some(RuntimeEvent::RecordAttributes(_))
        ) | (RuntimeEvent::Watermark(_), Some(RuntimeEvent::Watermark(_)))
            | (
                RuntimeEvent::WatermarkStatus(_),
                Some(RuntimeEvent::WatermarkStatus(_))
            )
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::ProcessingTimeSnapshot;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TimedOperator(ProcessingTimeSnapshot);

    impl TimedOperator {
        fn output(&self) -> IncrementalOutput {
            IncrementalOutput {
                output: OperatorOutput::default(),
                current_processing_time: self.0.current_time,
                next_processing_time_timer: self.0.next_deadline,
            }
        }
    }

    impl IncrementalOperator for TimedOperator {
        fn process_event(
            &mut self,
            _event: &RuntimeEvent,
        ) -> Result<IncrementalOutput, BatchError> {
            Ok(self.output())
        }

        fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
            Ok(self.output())
        }

        fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
            Ok(self.output())
        }

        fn current_processing_time(&self) -> i64 {
            self.0.current_time
        }

        fn next_processing_time_timer(&self) -> Option<i64> {
            self.0.next_deadline
        }
    }

    #[test]
    fn parallel_operator_keeps_each_clock_paired_with_its_timer() {
        let next_subtask = Arc::new(AtomicUsize::new(0));
        let factory_subtask = Arc::clone(&next_subtask);
        let factory: IncrementalFactoryFn = Arc::new(move || {
            let snapshot = match factory_subtask.fetch_add(1, Ordering::Relaxed) {
                0 => ProcessingTimeSnapshot {
                    current_time: 100,
                    next_deadline: Some(101),
                },
                _ => ProcessingTimeSnapshot {
                    current_time: 101,
                    next_deadline: Some(102),
                },
            };
            Box::new(TimedOperator(snapshot))
        });
        let operator = ParallelIncrementalOperator::new(2, &factory);

        assert_eq!(
            operator
                .processing_time_snapshots()
                .iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![
                ProcessingTimeSnapshot {
                    current_time: 100,
                    next_deadline: Some(101),
                },
                ProcessingTimeSnapshot {
                    current_time: 101,
                    next_deadline: Some(102),
                },
            ]
        );
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Separate multi-source fairness and processing-time timer waits from event dispatch.

use super::*;

pub(super) fn poll_multi_source(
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
        let result = poll_incremental_source(source, nodes, Some(Duration::ZERO))?;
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
    let result = poll_incremental_source(source, nodes, Some(wait))?;
    *next_source_index = (source_index + 1) % sources.len();
    Ok((source_index, result, Some(wait)))
}

fn repeats_due_processing_timer(previous: Option<i64>, next: Option<i64>, now: i64) -> bool {
    previous.is_some_and(|deadline| deadline <= now) && next.is_some_and(|deadline| deadline <= now)
}

fn repeats_due_processing_timer_for_any_subtask(
    previous: &ProcessingTimeSnapshots,
    next: &ProcessingTimeSnapshots,
) -> bool {
    next.iter().enumerate().any(|(index, current)| {
        previous.get(index).is_some_and(|previous| {
            repeats_due_processing_timer(
                previous.next_deadline,
                current.next_deadline,
                current.current_time,
            )
        })
    })
}

fn min_processing_time_wait(snapshots: &ProcessingTimeSnapshots) -> Option<Duration> {
    snapshots
        .iter()
        .filter_map(|snapshot| {
            snapshot
                .next_deadline
                .map(|deadline| timer_wait(deadline, snapshot.current_time))
        })
        .min()
}

fn has_processing_time_deadline(snapshots: &ProcessingTimeSnapshots) -> bool {
    snapshots
        .iter()
        .any(|snapshot| snapshot.next_deadline.is_some())
}

pub(super) fn prepare_polling_source_wait(
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut IncrementalOperators,
    union_states: &mut HashMap<StreamNodeId, UnionEventMerger>,
    counters: &mut ExecutionCounters,
) -> Result<(Option<Duration>, PollingTimerSnapshots), ExecutionError> {
    let mut max_wait = None::<Duration>;
    let mut timer_snapshots = HashMap::new();

    for (index, node_id) in order.iter().enumerate() {
        let Some(operator) = operators.get_mut(node_id.index()) else {
            continue;
        };
        if operator.next_processing_time_timer().is_none() {
            continue;
        }
        let node = nodes.get(node_id).expect("validated graph node");
        let previous_snapshots = operator.processing_time_snapshots();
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

        let operator = operators.get(node_id.index()).expect("stateful graph node");
        let snapshots = operator.processing_time_snapshots();
        if repeats_due_processing_timer_for_any_subtask(&previous_snapshots, &snapshots) {
            return Err(operator_failure(
                node,
                None,
                "processing-time trigger repeatedly registered a due timer",
            ));
        }
        if let Some(wait) = min_processing_time_wait(&snapshots) {
            max_wait = Some(max_wait.map_or(wait, |previous| previous.min(wait)));
        }
        if has_processing_time_deadline(&snapshots) {
            timer_snapshots.insert(*node_id, snapshots);
        }
    }

    Ok((max_wait, timer_snapshots))
}

pub(super) fn process_polling_source_wait(
    waited: Duration,
    timer_snapshots: &PollingTimerSnapshots,
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut IncrementalOperators,
    union_states: &mut HashMap<StreamNodeId, UnionEventMerger>,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    if timer_snapshots.is_empty() {
        return Ok(());
    }

    for (index, node_id) in order.iter().enumerate() {
        let Some(previous_snapshots) = timer_snapshots.get(node_id) else {
            continue;
        };
        if !has_processing_time_deadline(previous_snapshots) {
            continue;
        }
        let Some(operator) = operators.get_mut(node_id.index()) else {
            continue;
        };
        if operator.next_processing_time_timer().is_none() {
            continue;
        }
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

        let operator = operators.get(node_id.index()).expect("stateful graph node");
        let snapshots = operator.processing_time_snapshots();
        if !waited.is_zero()
            && previous_snapshots
                .iter()
                .zip(snapshots.iter())
                .any(|(previous, current)| {
                    previous.next_deadline.is_some()
                        && current.next_deadline.is_some()
                        && current.current_time <= previous.current_time
                })
        {
            return Err(operator_failure(
                node,
                None,
                "processing-time clock did not advance during the requested source wait",
            ));
        }
        if repeats_due_processing_timer_for_any_subtask(previous_snapshots, &snapshots) {
            return Err(operator_failure(
                node,
                None,
                "processing-time trigger repeatedly registered a due timer",
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{
        BatchError, GraphBuilder, IncrementalOperator, IncrementalOutput, OperatorOutput,
        ProcessingTimeSnapshot,
    };
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn snapshot(current_time: i64, next_deadline: i64) -> ProcessingTimeSnapshot {
        ProcessingTimeSnapshot {
            current_time,
            next_deadline: Some(next_deadline),
        }
    }

    #[test]
    fn processing_time_wait_pairs_each_deadline_with_its_subtask_clock() {
        let snapshots = ProcessingTimeSnapshots::from_iter(
            [snapshot(100, 101), snapshot(101, 102)].into_iter(),
        );

        assert_eq!(
            min_processing_time_wait(&snapshots),
            Some(Duration::from_millis(1))
        );
    }

    #[test]
    fn a_due_timer_on_one_subtask_does_not_use_another_subtasks_clock() {
        let snapshots = ProcessingTimeSnapshots::from_iter(
            [snapshot(100, 101), snapshot(101, 102)].into_iter(),
        );

        assert!(!repeats_due_processing_timer_for_any_subtask(
            &snapshots, &snapshots
        ));
    }

    #[test]
    fn repeated_due_timer_is_detected_for_its_owning_subtask() {
        let previous = ProcessingTimeSnapshots::one(snapshot(100, 101));
        let next = ProcessingTimeSnapshots::one(snapshot(101, 101));

        assert!(repeats_due_processing_timer_for_any_subtask(
            &previous, &next
        ));
    }

    struct CountingTimerOperator {
        calls: Arc<AtomicUsize>,
        current_time: i64,
        next_deadline: Option<i64>,
    }

    impl CountingTimerOperator {
        fn output(&self) -> IncrementalOutput {
            IncrementalOutput {
                output: OperatorOutput::default(),
                current_processing_time: self.current_time,
                next_processing_time_timer: self.next_deadline,
            }
        }
    }

    impl IncrementalOperator for CountingTimerOperator {
        fn process_event(
            &mut self,
            _event: &RuntimeEvent,
        ) -> Result<IncrementalOutput, BatchError> {
            Ok(self.output())
        }

        fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
            let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            self.current_time = if call == 1 { 1 } else { 10 };
            if call > 1 {
                self.next_deadline = None;
            }
            Ok(self.output())
        }

        fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
            Ok(self.output())
        }

        fn current_processing_time(&self) -> i64 {
            self.current_time
        }

        fn next_processing_time_timer(&self) -> Option<i64> {
            self.next_deadline
        }
    }

    fn graph_with_rich_map() -> (ExecutableGraph, StreamNodeId) {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let map = builder.add_rich_map::<i32, i32>(
            source,
            Arc::new(|| {
                Box::new(CountingTimerOperator {
                    calls: Arc::new(AtomicUsize::new(0)),
                    current_time: 0,
                    next_deadline: None,
                })
            }),
        );
        builder.add_sink::<i32>(
            map,
            Arc::new(|| Ok(())),
            Arc::new(|_record| Ok(())),
            Arc::new(|| Ok(())),
        );
        (builder.executable_graph().unwrap(), map)
    }

    fn operator_table(
        order: &[StreamNodeId],
        node_id: StreamNodeId,
        operator: impl IncrementalOperator + 'static,
    ) -> IncrementalOperators {
        let mut operators = IncrementalOperators::for_order(order);
        operators.insert(node_id.index(), Box::new(operator));
        operators
    }

    #[test]
    fn polling_scheduler_skips_operators_without_processing_timers() {
        let (graph, node_id) = graph_with_rich_map();
        let order = incremental_graph_order(&graph).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let mut operators = operator_table(
            &order,
            node_id,
            CountingTimerOperator {
                calls: Arc::clone(&calls),
                current_time: 0,
                next_deadline: None,
            },
        );
        let mut unions = HashMap::new();
        let mut counters = ExecutionCounters::default();

        let (wait, snapshots) = prepare_polling_source_wait(
            &order,
            &graph.nodes,
            &mut operators,
            &mut unions,
            &mut counters,
        )
        .unwrap();

        assert_eq!(wait, None);
        assert!(snapshots.is_empty());
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        process_polling_source_wait(
            Duration::from_millis(10),
            &snapshots,
            &order,
            &graph.nodes,
            &mut operators,
            &mut unions,
            &mut counters,
        )
        .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn polling_scheduler_keeps_operators_with_processing_timers_active() {
        let (graph, node_id) = graph_with_rich_map();
        let order = incremental_graph_order(&graph).unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let mut operators = operator_table(
            &order,
            node_id,
            CountingTimerOperator {
                calls: Arc::clone(&calls),
                current_time: 0,
                next_deadline: Some(10),
            },
        );
        let mut unions = HashMap::new();
        let mut counters = ExecutionCounters::default();

        let (wait, snapshots) = prepare_polling_source_wait(
            &order,
            &graph.nodes,
            &mut operators,
            &mut unions,
            &mut counters,
        )
        .unwrap();

        assert_eq!(wait, Some(Duration::from_millis(9)));
        assert!(snapshots.contains_key(&node_id));
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        process_polling_source_wait(
            wait.unwrap(),
            &snapshots,
            &order,
            &graph.nodes,
            &mut operators,
            &mut unions,
            &mut counters,
        )
        .unwrap();

        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }
}

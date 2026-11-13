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
        timer_snapshots.insert(*node_id, snapshots);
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
    for (index, node_id) in order.iter().enumerate() {
        let Some(operator) = operators.get_mut(node_id.index()) else {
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

        let operator = operators.get(node_id.index()).expect("stateful graph node");
        let snapshots = operator.processing_time_snapshots();
        if let Some(previous_snapshots) = timer_snapshots.get(node_id) {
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
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::ProcessingTimeSnapshot;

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
}

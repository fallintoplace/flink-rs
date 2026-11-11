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
        let node = nodes
            .get(&source.node_id)
            .expect("validated incremental source node");
        let result = callback(node, OperatorStage::Process, None, || {
            source.source.poll_next(Some(Duration::ZERO))
        })?;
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
    let node = nodes
        .get(&source.node_id)
        .expect("validated incremental source node");
    let result = callback(node, OperatorStage::Process, None, || {
        source.source.poll_next(Some(wait))
    })?;
    *next_source_index = (source_index + 1) % sources.len();
    Ok((source_index, result, Some(wait)))
}

pub(super) fn prepare_polling_source_wait(
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    union_states: &mut HashMap<StreamNodeId, UnionEventMerger>,
    counters: &mut ExecutionCounters,
) -> Result<(Option<Duration>, PollingTimerSnapshots), ExecutionError> {
    let mut max_wait = None::<Duration>;
    let mut timer_snapshots = HashMap::new();

    for (index, node_id) in order.iter().enumerate() {
        let Some(operator) = operators.get_mut(node_id) else {
            continue;
        };
        let node = nodes.get(node_id).expect("validated graph node");
        let previous_deadline = operator.next_processing_time_timer();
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

        let operator = operators.get(node_id).expect("stateful graph node");
        let current_time = operator.current_processing_time();
        let next_deadline = operator.next_processing_time_timer();
        if previous_deadline.is_some_and(|deadline| deadline <= current_time)
            && next_deadline.is_some_and(|deadline| deadline <= current_time)
        {
            return Err(operator_failure(
                node,
                None,
                "processing-time trigger repeatedly registered a due timer",
            ));
        }
        if let Some(deadline) = next_deadline {
            let wait = timer_wait(deadline, current_time);
            max_wait = Some(max_wait.map_or(wait, |previous| previous.min(wait)));
        }
        timer_snapshots.insert(
            *node_id,
            PollingTimerSnapshot {
                current_time,
                next_deadline,
            },
        );
    }

    Ok((max_wait, timer_snapshots))
}

pub(super) fn process_polling_source_wait(
    waited: Duration,
    timer_snapshots: &PollingTimerSnapshots,
    order: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut HashMap<StreamNodeId, Box<dyn IncrementalOperator>>,
    union_states: &mut HashMap<StreamNodeId, UnionEventMerger>,
    counters: &mut ExecutionCounters,
) -> Result<(), ExecutionError> {
    for (index, node_id) in order.iter().enumerate() {
        let Some(operator) = operators.get_mut(node_id) else {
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

        let operator = operators.get(node_id).expect("stateful graph node");
        let current_time = operator.current_processing_time();
        let next_deadline = operator.next_processing_time_timer();
        if let Some(snapshot) = timer_snapshots.get(node_id).copied() {
            if !waited.is_zero()
                && snapshot.next_deadline.is_some()
                && next_deadline.is_some()
                && current_time <= snapshot.current_time
            {
                return Err(operator_failure(
                    node,
                    None,
                    "processing-time clock did not advance during the requested source wait",
                ));
            }
            if snapshot
                .next_deadline
                .is_some_and(|deadline| deadline <= current_time)
                && next_deadline.is_some_and(|deadline| deadline <= current_time)
            {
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

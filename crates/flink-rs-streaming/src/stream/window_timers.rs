// SPDX-License-Identifier: MIT OR Apache-2.0
//! Separate due timer queues, firing, and trigger state merging from window API construction.

use super::*;

#[cfg(test)]
pub(super) fn fire_due_window_timers<K, T, ACC, OUT>(
    state: &mut HashMap<(K, TimeWindow), WindowAccumulator<ACC>>,
    timer_context: &mut WindowTimerContext<'_, T, ACC, OUT>,
    cleanup: WindowCleanupConfig,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    K: Clone + Eq + Hash,
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    fire_due_window_timers_with_index(state, None, timer_context, cleanup, output)
}

pub(super) fn fire_due_window_timers_with_index<K, T, ACC, OUT>(
    state: &mut HashMap<(K, TimeWindow), WindowAccumulator<ACC>>,
    mut windows_by_key: Option<&mut HashMap<K, HashSet<TimeWindow>>>,
    timer_context: &mut WindowTimerContext<'_, T, ACC, OUT>,
    cleanup: WindowCleanupConfig,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    K: Clone + Eq + Hash,
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    let mut due_timers = DueEventTimeTimers::default();
    for ((key, window), accumulator) in state.iter() {
        let cleanup_time =
            window_cleanup_time(*window, cleanup.allowed_lateness, cleanup.time_domain);
        for timestamp in &accumulator.trigger_state.event_time_timers {
            if *timestamp <= timer_context.current_watermark {
                due_timers.enqueue(
                    key,
                    *window,
                    *timestamp,
                    accumulator.insertion_order,
                    cleanup.time_domain == WindowTimeDomain::EventTime
                        && *timestamp == cleanup_time,
                );
            }
        }
        // Flink does not schedule cleanup at end-of-time, but an existing
        // trigger timer there still runs the cleanup callback.
        if cleanup.time_domain == WindowTimeDomain::EventTime
            && cleanup_time != i64::MAX
            && cleanup_time <= timer_context.current_watermark
        {
            due_timers.enqueue(
                key,
                *window,
                cleanup_time,
                accumulator.insertion_order,
                true,
            );
        }
    }

    while let Some(pending_index) = due_timers.pop() {
        let timer = &due_timers.pending[pending_index];
        let timestamp = timer.timestamp;
        let key = timer.key.clone();
        let window = timer.window;
        let is_cleanup = timer.is_cleanup;
        let Some(accumulator) = state.get_mut(&(key.clone(), window)) else {
            continue;
        };
        let cleanup_time =
            window_cleanup_time(window, cleanup.allowed_lateness, cleanup.time_domain);
        let is_registered = accumulator
            .trigger_state
            .event_time_timers
            .contains(&timestamp)
            || (cleanup.time_domain == WindowTimeDomain::EventTime && timestamp == cleanup_time);
        if !is_registered {
            continue;
        }
        accumulator
            .trigger_state
            .event_time_timers
            .remove(&timestamp);
        let result = {
            let mut trigger_context = TriggerContext {
                window,
                current_watermark: timer_context.current_watermark,
                current_processing_time: timer_context.current_processing_time,
                state: &mut accumulator.trigger_state,
                merge_states: None,
                processing_time_timer_index: timer_context.processing_time_timer_index,
            };
            timer_context
                .trigger
                .on_event_time(timestamp, window, &mut trigger_context)
                .map_err(|message| BatchError {
                    record_index: None,
                    message,
                })?
        };
        apply_trigger_result(
            accumulator,
            result,
            window,
            timer_context.operation,
            None,
            output,
        )?;

        if is_cleanup {
            {
                let mut trigger_context = TriggerContext {
                    window,
                    current_watermark: timer_context.current_watermark,
                    current_processing_time: timer_context.current_processing_time,
                    state: &mut accumulator.trigger_state,
                    merge_states: None,
                    processing_time_timer_index: timer_context.processing_time_timer_index,
                };
                timer_context
                    .trigger
                    .clear(window, &mut trigger_context)
                    .map_err(|message| BatchError {
                        record_index: None,
                        message,
                    })?
            };
            accumulator.trigger_state.event_time_timers.clear();
            for timestamp in &accumulator.trigger_state.processing_time_timers {
                timer_context.processing_time_timer_index.delete(*timestamp);
            }
            accumulator.trigger_state.processing_time_timers.clear();
            if let Some(timestamp) = accumulator.processing_time_cleanup_timer.take() {
                timer_context.processing_time_timer_index.delete(timestamp);
            }
            accumulator.trigger_state.user_state.clear();
            state.remove(&(key.clone(), window));
            if let Some(windows_by_key) = windows_by_key.as_deref_mut() {
                remove_window_from_index(windows_by_key, &key, window);
            }
        } else if let Some(accumulator) = state.get(&(key.clone(), window)) {
            let cleanup_time =
                window_cleanup_time(window, cleanup.allowed_lateness, cleanup.time_domain);
            for timestamp in &accumulator.trigger_state.event_time_timers {
                if *timestamp <= timer_context.current_watermark {
                    due_timers.enqueue(
                        &key,
                        window,
                        *timestamp,
                        accumulator.insertion_order,
                        cleanup.time_domain == WindowTimeDomain::EventTime
                            && *timestamp == cleanup_time,
                    );
                }
            }
        }
    }
    Ok(())
}

pub(super) fn remove_window_from_index<K: Eq + Hash>(
    windows_by_key: &mut HashMap<K, HashSet<TimeWindow>>,
    key: &K,
    window: TimeWindow,
) {
    let remove_key = windows_by_key.get_mut(key).is_some_and(|windows| {
        windows.remove(&window);
        windows.is_empty()
    });
    if remove_key {
        windows_by_key.remove(key);
    }
}

pub(super) fn fire_due_processing_time_timers_with_index<K, T, ACC, OUT>(
    state: &mut HashMap<(K, TimeWindow), WindowAccumulator<ACC>>,
    mut windows_by_key: Option<&mut HashMap<K, HashSet<TimeWindow>>>,
    timer_context: &mut WindowTimerContext<'_, T, ACC, OUT>,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    K: Clone + Eq + Hash,
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    let mut handled = HashSet::new();
    loop {
        if timer_context
            .processing_time_timer_index
            .next_timestamp()
            .is_none_or(|timestamp| timestamp > timer_context.current_processing_time)
        {
            break;
        }

        let mut due = Vec::new();
        let mut due_seen = HashSet::new();
        for ((key, window), accumulator) in state.iter() {
            for timestamp in &accumulator.trigger_state.processing_time_timers {
                if *timestamp <= timer_context.current_processing_time {
                    enqueue_due_processing_time_timer(
                        &mut due,
                        &mut due_seen,
                        &handled,
                        key,
                        *window,
                        *timestamp,
                        accumulator.insertion_order,
                    );
                }
            }
            if let Some(timestamp) = accumulator.processing_time_cleanup_timer {
                if timestamp <= timer_context.current_processing_time {
                    enqueue_due_processing_time_timer(
                        &mut due,
                        &mut due_seen,
                        &handled,
                        key,
                        *window,
                        timestamp,
                        accumulator.insertion_order,
                    );
                }
            }
        }
        due.sort_by_key(|(timestamp, order, _, _)| (*timestamp, *order));
        if due.is_empty() {
            break;
        }

        let mut due = due.into_iter().peekable();
        while let Some((timestamp, insertion_order, key, window)) = due.next() {
            handled.insert((key.clone(), window, timestamp));

            let Some(accumulator) = state.get_mut(&(key.clone(), window)) else {
                continue;
            };
            let trigger_is_registered = accumulator
                .trigger_state
                .processing_time_timers
                .remove(&timestamp);
            let is_cleanup = accumulator.processing_time_cleanup_timer == Some(timestamp);
            if !trigger_is_registered && !is_cleanup {
                continue;
            }
            if trigger_is_registered {
                timer_context.processing_time_timer_index.delete(timestamp);
            }
            if is_cleanup {
                accumulator.processing_time_cleanup_timer = None;
                timer_context.processing_time_timer_index.delete(timestamp);
            }
            let result = {
                let mut trigger_context = TriggerContext {
                    window,
                    current_watermark: timer_context.current_watermark,
                    current_processing_time: timer_context.current_processing_time,
                    state: &mut accumulator.trigger_state,
                    merge_states: None,
                    processing_time_timer_index: timer_context.processing_time_timer_index,
                };
                timer_context
                    .trigger
                    .on_processing_time(timestamp, window, &mut trigger_context)
                    .map_err(|message| BatchError {
                        record_index: None,
                        message,
                    })?
            };
            apply_trigger_result(
                accumulator,
                result,
                window,
                timer_context.operation,
                None,
                output,
            )?;

            if is_cleanup {
                {
                    let mut trigger_context = TriggerContext {
                        window,
                        current_watermark: timer_context.current_watermark,
                        current_processing_time: timer_context.current_processing_time,
                        state: &mut accumulator.trigger_state,
                        merge_states: None,
                        processing_time_timer_index: timer_context.processing_time_timer_index,
                    };
                    timer_context
                        .trigger
                        .clear(window, &mut trigger_context)
                        .map_err(|message| BatchError {
                            record_index: None,
                            message,
                        })?;
                }
                accumulator.trigger_state.event_time_timers.clear();
                for timestamp in &accumulator.trigger_state.processing_time_timers {
                    timer_context.processing_time_timer_index.delete(*timestamp);
                }
                accumulator.trigger_state.processing_time_timers.clear();
                if let Some(timestamp) = accumulator.processing_time_cleanup_timer.take() {
                    timer_context.processing_time_timer_index.delete(timestamp);
                }
                accumulator.trigger_state.user_state.clear();
                state.remove(&(key.clone(), window));
                if let Some(windows_by_key) = windows_by_key.as_deref_mut() {
                    remove_window_from_index(windows_by_key, &key, window);
                }
            }

            let next_timer = timer_context.processing_time_timer_index.next_timestamp();
            let next_pending = due
                .peek()
                .map(|(timestamp, order, _, _)| (*timestamp, *order));
            let newly_registered_precedes_pending = match (next_timer, next_pending) {
                (Some(next), Some((pending, _))) if next < pending => true,
                (Some(next), Some((pending, pending_order))) if next == pending => state
                    .get(&(key.clone(), window))
                    .is_some_and(|accumulator| {
                        insertion_order < pending_order
                            && accumulator
                                .trigger_state
                                .processing_time_timers
                                .contains(&next)
                    }),
                (Some(next), None) => next <= timer_context.current_processing_time,
                _ => false,
            };
            if newly_registered_precedes_pending {
                break;
            }
        }
    }
    Ok(())
}

pub(super) fn enqueue_due_processing_time_timer<K>(
    due: &mut Vec<(i64, usize, K, TimeWindow)>,
    due_seen: &mut HashSet<(K, TimeWindow, i64)>,
    handled: &HashSet<(K, TimeWindow, i64)>,
    key: &K,
    window: TimeWindow,
    timestamp: i64,
    insertion_order: usize,
) where
    K: Clone + Eq + Hash,
{
    let timer_key = (key.clone(), window, timestamp);
    if handled.contains(&timer_key) {
        return;
    }
    if !due_seen.insert(timer_key) {
        return;
    }
    due.push((timestamp, insertion_order, key.clone(), window));
}

pub(super) fn merge_trigger_states<T: 'static>(
    trigger: &dyn WindowTrigger<T>,
    merged_window: TimeWindow,
    source_states: &mut [(TimeWindow, WindowTriggerState)],
    current_watermark: i64,
    current_processing_time: i64,
    processing_time_timer_index: &mut ProcessingTimeTimerIndex,
    record_index: usize,
) -> Result<WindowTriggerState, BatchError> {
    let mut merged_state = WindowTriggerState::default();

    if !source_states.is_empty() {
        let result = {
            let mut context = TriggerContext {
                window: merged_window,
                current_watermark,
                current_processing_time,
                state: &mut merged_state,
                merge_states: Some(&mut *source_states),
                processing_time_timer_index,
            };
            trigger.on_merge(merged_window, &mut context)
        };
        result.map_err(|message| BatchError {
            record_index: Some(record_index),
            message,
        })?;
    }

    for (source_window, source_state) in source_states {
        let source_window = *source_window;
        let result = {
            let mut context = TriggerContext {
                window: source_window,
                current_watermark,
                current_processing_time,
                state: source_state,
                merge_states: None,
                processing_time_timer_index,
            };
            trigger.clear(source_window, &mut context)
        };
        result.map_err(|message| BatchError {
            record_index: Some(record_index),
            message,
        })?;
        for timestamp in &source_state.processing_time_timers {
            processing_time_timer_index.delete(*timestamp);
        }
    }

    Ok(merged_state)
}

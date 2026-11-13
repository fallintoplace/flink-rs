// SPDX-License-Identifier: MIT OR Apache-2.0
//! Dispatch due window timers and merge trigger state.

use super::*;

#[cfg(test)]
pub(super) fn fire_due_window_timers<StateKey, K, T, ACC, OUT, W: Window>(
    state: &mut WindowNamespaces<StateKey, W, ACC>,
    timer_context: &mut WindowTimerContext<'_, T, ACC, OUT, W, K>,
    cleanup: WindowCleanupConfig,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    StateKey: Clone + Eq + Hash,
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    fire_due_window_timers_with_index(state, None, timer_context, cleanup, output)
}

pub(super) fn fire_due_window_timers_with_index<StateKey, K, T, ACC, OUT, W: Window>(
    state: &mut WindowNamespaces<StateKey, W, ACC>,
    mut windows_by_key: Option<&mut WindowsByKey<StateKey, W>>,
    timer_context: &mut WindowTimerContext<'_, T, ACC, OUT, W, K>,
    cleanup: WindowCleanupConfig,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    StateKey: Clone + Eq + Hash,
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    let mut due_timers = DueEventTimeTimers::default();
    for ((key, window), accumulator) in state.iter() {
        for timestamp in accumulator.trigger_state.event_time_timers.iter() {
            if *timestamp <= timer_context.current_watermark {
                due_timers.enqueue(key, window.clone(), *timestamp, accumulator.insertion_order);
            }
        }
    }

    while let Some(timer) = due_timers.pop() {
        let timestamp = timer.timestamp;
        let key = timer.key;
        let window = timer.window;
        let Some((accumulator, is_active)) = state.get_mut(&(key.clone(), window.clone())) else {
            continue;
        };
        if !accumulator
            .trigger_state
            .event_time_timers
            .remove(&timestamp)
        {
            continue;
        }
        if timer_context.is_merging && !is_active {
            let is_empty = accumulator.is_empty();
            state.finish_timer((key, window), false, false, is_empty);
            continue;
        }
        let is_cleanup = cleanup.time_domain == WindowTimeDomain::EventTime
            && timestamp
                == window_cleanup_time(&window, cleanup.allowed_lateness, cleanup.time_domain);
        let result = {
            let mut trigger_context = TriggerContext {
                window: &window,
                current_watermark: timer_context.current_watermark,
                current_processing_time: timer_context.current_processing_time,
                state: &mut accumulator.trigger_state,
                merge_states: None,
                processing_time_timer_index: timer_context.processing_time_timer_index,
            };
            timer_context
                .trigger
                .on_event_time(timestamp, window.clone(), &mut trigger_context)
                .map_err(|message| BatchError {
                    record_index: None,
                    message,
                })?
        };
        apply_trigger_result(
            accumulator,
            result,
            WindowProcessContext {
                window: &window,
                current_watermark: timer_context.current_watermark,
                current_processing_time: timer_context.current_processing_time,
                side_outputs: None,
            },
            timer_context.operation,
            None,
            output,
        )?;

        if is_cleanup {
            accumulator.value = None;
            {
                let mut trigger_context = TriggerContext {
                    window: &window,
                    current_watermark: timer_context.current_watermark,
                    current_processing_time: timer_context.current_processing_time,
                    state: &mut accumulator.trigger_state,
                    merge_states: None,
                    processing_time_timer_index: timer_context.processing_time_timer_index,
                };
                timer_context
                    .trigger
                    .clear(window.clone(), &mut trigger_context)
                    .map_err(|message| BatchError {
                        record_index: None,
                        message,
                    })?;
            }
            timer_context
                .operation
                .clear(WindowProcessContext {
                    window: &window,
                    current_watermark: timer_context.current_watermark,
                    current_processing_time: timer_context.current_processing_time,
                    side_outputs: None,
                })
                .map_err(|message| BatchError {
                    record_index: None,
                    message,
                })?;
            if let Some(windows_by_key) = windows_by_key.as_deref_mut() {
                remove_window_from_index(windows_by_key, &key, &window);
            }
        }
        for timestamp in accumulator.trigger_state.event_time_timers.iter() {
            if *timestamp <= timer_context.current_watermark {
                due_timers.enqueue(
                    &key,
                    window.clone(),
                    *timestamp,
                    accumulator.insertion_order,
                );
            }
        }
        let is_empty = accumulator.is_empty();
        state.finish_timer((key, window), is_active, is_cleanup, is_empty);
    }
    Ok(())
}

pub(super) fn remove_window_from_index<K: Eq + Hash, W: Window>(
    windows_by_key: &mut WindowsByKey<K, W>,
    key: &K,
    window: &W,
) {
    let remove_key = windows_by_key.get_mut(key).is_some_and(|windows| {
        windows.remove(window);
        windows.is_empty()
    });
    if remove_key {
        windows_by_key.remove(key);
    }
}

pub(super) fn fire_due_processing_time_timers_with_index<StateKey, K, T, ACC, OUT, W: Window>(
    state: &mut WindowNamespaces<StateKey, W, ACC>,
    mut windows_by_key: Option<&mut WindowsByKey<StateKey, W>>,
    timer_context: &mut WindowTimerContext<'_, T, ACC, OUT, W, K>,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    StateKey: Clone + Eq + Hash,
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    loop {
        if timer_context
            .processing_time_timer_index
            .next_timestamp()
            .is_none_or(|timestamp| timestamp > timer_context.current_processing_time)
        {
            break;
        }

        let mut due = Vec::new();
        for ((key, window), accumulator) in state.iter() {
            for timestamp in accumulator.trigger_state.processing_time_timers.iter() {
                if *timestamp <= timer_context.current_processing_time {
                    due.push((
                        *timestamp,
                        accumulator.insertion_order,
                        key.clone(),
                        window.clone(),
                    ));
                }
            }
        }
        due.sort_by_key(|(timestamp, order, _, _)| (*timestamp, *order));
        if due.is_empty() {
            break;
        }

        let mut due = due.into_iter().peekable();
        while let Some((timestamp, insertion_order, key, window)) = due.next() {
            let Some((accumulator, is_active)) = state.get_mut(&(key.clone(), window.clone()))
            else {
                continue;
            };
            if !accumulator
                .trigger_state
                .processing_time_timers
                .remove(&timestamp)
            {
                continue;
            }
            timer_context.processing_time_timer_index.delete(timestamp);
            if timer_context.is_merging && !is_active {
                let is_empty = accumulator.is_empty();
                state.finish_timer((key, window), false, false, is_empty);
                continue;
            }
            let is_cleanup = timer_context.time_domain != WindowTimeDomain::EventTime
                && timestamp == window.max_timestamp();
            let result = {
                let mut trigger_context = TriggerContext {
                    window: &window,
                    current_watermark: timer_context.current_watermark,
                    current_processing_time: timer_context.current_processing_time,
                    state: &mut accumulator.trigger_state,
                    merge_states: None,
                    processing_time_timer_index: timer_context.processing_time_timer_index,
                };
                timer_context
                    .trigger
                    .on_processing_time(timestamp, window.clone(), &mut trigger_context)
                    .map_err(|message| BatchError {
                        record_index: None,
                        message,
                    })?
            };
            apply_trigger_result(
                accumulator,
                result,
                WindowProcessContext {
                    window: &window,
                    current_watermark: timer_context.current_watermark,
                    current_processing_time: timer_context.current_processing_time,
                    side_outputs: None,
                },
                timer_context.operation,
                None,
                output,
            )?;

            if is_cleanup {
                accumulator.value = None;
                {
                    let mut trigger_context = TriggerContext {
                        window: &window,
                        current_watermark: timer_context.current_watermark,
                        current_processing_time: timer_context.current_processing_time,
                        state: &mut accumulator.trigger_state,
                        merge_states: None,
                        processing_time_timer_index: timer_context.processing_time_timer_index,
                    };
                    timer_context
                        .trigger
                        .clear(window.clone(), &mut trigger_context)
                        .map_err(|message| BatchError {
                            record_index: None,
                            message,
                        })?;
                }
                timer_context
                    .operation
                    .clear(WindowProcessContext {
                        window: &window,
                        current_watermark: timer_context.current_watermark,
                        current_processing_time: timer_context.current_processing_time,
                        side_outputs: None,
                    })
                    .map_err(|message| BatchError {
                        record_index: None,
                        message,
                    })?;
                if let Some(windows_by_key) = windows_by_key.as_deref_mut() {
                    remove_window_from_index(windows_by_key, &key, &window);
                }
            }
            let is_empty = accumulator.is_empty();
            if (is_active && is_cleanup) || (!is_active && is_empty) {
                state.finish_timer(
                    (key.clone(), window.clone()),
                    is_active,
                    is_cleanup,
                    is_empty,
                );
            }

            let next_timer = timer_context.processing_time_timer_index.next_timestamp();
            let next_pending = due
                .peek()
                .map(|(timestamp, order, _, _)| (*timestamp, *order));
            let newly_registered_precedes_pending = match (next_timer, next_pending) {
                (Some(next), Some((pending, _))) if next < pending => true,
                (Some(next), Some((pending, pending_order))) if next == pending => state
                    .get(&(key.clone(), window.clone()))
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

pub(super) fn merge_trigger_states<T: 'static, W: Window>(
    trigger: &dyn WindowTrigger<T, W>,
    merged_window: &W,
    mut merged_state: WindowTriggerState,
    source_states: &mut [(W, WindowTriggerState, usize)],
    context: &mut WindowMergeContext<'_>,
) -> Result<WindowTriggerState, BatchError> {
    if !source_states.is_empty() {
        let result = {
            let mut context = TriggerContext {
                window: merged_window,
                current_watermark: context.current_watermark,
                current_processing_time: context.current_processing_time,
                state: &mut merged_state,
                merge_states: Some(&mut *source_states),
                processing_time_timer_index: context.processing_time_timer_index,
            };
            trigger.on_merge(merged_window.clone(), &mut context)
        };
        result.map_err(|message| BatchError {
            record_index: Some(context.record_index),
            message,
        })?;
    }

    let mut clear_target = context.clear_target;
    for (source_window, source_state, _) in source_states {
        if clear_target && merged_window < source_window {
            clear_merged_trigger_namespace(trigger, merged_window, &mut merged_state, context)?;
            clear_target = false;
        }
        clear_merged_trigger_namespace(trigger, source_window, source_state, context)?;
    }
    if clear_target {
        clear_merged_trigger_namespace(trigger, merged_window, &mut merged_state, context)?;
    }

    Ok(merged_state)
}

pub(super) fn clear_merged_trigger_namespace<T: 'static, W: Window>(
    trigger: &dyn WindowTrigger<T, W>,
    window: &W,
    state: &mut WindowTriggerState,
    context: &mut WindowMergeContext<'_>,
) -> Result<(), BatchError> {
    let result = {
        let mut trigger_context = TriggerContext {
            window,
            current_watermark: context.current_watermark,
            current_processing_time: context.current_processing_time,
            state,
            merge_states: None,
            processing_time_timer_index: context.processing_time_timer_index,
        };
        trigger.clear(window.clone(), &mut trigger_context)
    };
    result.map_err(|message| BatchError {
        record_index: Some(context.record_index),
        message,
    })?;
    delete_window_cleanup_timer(
        state,
        window,
        context.cleanup,
        context.processing_time_timer_index,
    );
    Ok(())
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep trigger state and timer mutation logic separate from stream API declarations.

use super::*;

impl<W: Window> TriggerContext<'_, W> {
    /// Returns a clone of the window currently being evaluated.
    pub fn window(&self) -> W {
        self.window.clone()
    }

    /// Borrows the window currently being evaluated.
    pub const fn window_ref(&self) -> &W {
        self.window
    }

    /// Returns the latest watermark observed by this operator.
    pub const fn current_watermark(&self) -> i64 {
        self.current_watermark
    }

    /// Returns the latest processing-time timestamp observed by this operator.
    pub const fn current_processing_time(&self) -> i64 {
        self.current_processing_time
    }

    /// Registers a callback when a watermark at or beyond `timestamp` is processed.
    ///
    /// Pending registrations at the same timestamp are deduplicated. A timer
    /// is removed before its callback, so registering it again from a callback
    /// can fire it again during the same watermark advance.
    pub fn register_event_time_timer(&mut self, timestamp: i64) {
        self.state.event_time_timers.insert(timestamp);
    }

    /// Removes a previously registered event-time timer.
    pub fn delete_event_time_timer(&mut self, timestamp: i64) {
        self.state.event_time_timers.remove(&timestamp);
    }

    /// Registers a callback when processing time reaches or passes `timestamp`
    /// at an input checkpoint or during a polling-source wait.
    ///
    /// Pending registrations at the same timestamp are deduplicated. A timer
    /// is removed before its callback, so registering it again from a callback
    /// can fire it again during the same processing-time advance.
    pub fn register_processing_time_timer(&mut self, timestamp: i64) {
        if self.state.processing_time_timers.insert(timestamp) {
            self.processing_time_timer_index.register(timestamp);
        }
    }

    /// Removes a previously registered processing-time timer.
    pub fn delete_processing_time_timer(&mut self, timestamp: i64) {
        if self.state.processing_time_timers.remove(&timestamp) {
            self.processing_time_timer_index.delete(timestamp);
        }
    }

    /// Returns a typed state value for this window, inserting its default value
    /// on first access.
    pub fn state<T>(&mut self, name: &str) -> Result<&mut T, TriggerStateError>
    where
        T: Any + Default + Send + Sync + 'static,
    {
        let value = self
            .state
            .user_state
            .entry(name.to_owned())
            .or_insert_with(|| Box::<T>::default());
        value
            .downcast_mut::<T>()
            .ok_or_else(|| TriggerStateError::StateTypeMismatch {
                name: name.to_owned(),
            })
    }

    /// Removes and returns a typed state value for this window.
    pub fn remove_state<T>(&mut self, name: &str) -> Option<T>
    where
        T: Any + Send + Sync + 'static,
    {
        if !self.state.user_state.get(name)?.is::<T>() {
            return None;
        }
        self.state
            .user_state
            .remove(name)?
            .downcast::<T>()
            .ok()
            .map(|value| *value)
    }

    /// Merges a named state value from the windows being combined into this window.
    ///
    /// Call this from [`WindowTrigger::on_merge`]. Values are folded in window
    /// order after any value already stored for the resulting window. If no
    /// target value exists, the first source value seeds the result. Merged
    /// values are removed from their source namespaces. Other named state
    /// stays in its source namespace unless [`WindowTrigger::clear`] removes it.
    pub fn merge_state<T, F>(&mut self, name: &str, mut merge: F) -> Result<(), TriggerStateError>
    where
        T: Any + Default + Send + Sync + 'static,
        F: FnMut(T, T) -> T,
    {
        let Some(merge_states) = self.merge_states.as_deref_mut() else {
            return Err(TriggerStateError::MergeStateOutsideWindowMerge);
        };

        let mut value = self
            .state
            .user_state
            .remove(name)
            .map(|value| {
                value.downcast::<T>().map(|value| *value).map_err(|_| {
                    TriggerStateError::StateTypeMismatch {
                        name: name.to_owned(),
                    }
                })
            })
            .transpose()?;

        for (_, merge_state, _) in merge_states {
            let Some(next) = merge_state.user_state.remove(name) else {
                continue;
            };
            let next = next
                .downcast::<T>()
                .map_err(|_| TriggerStateError::StateTypeMismatch {
                    name: name.to_owned(),
                })?;
            value = Some(match value {
                Some(previous) => merge(previous, *next),
                None => *next,
            });
        }

        if let Some(value) = value {
            self.state
                .user_state
                .insert(name.to_owned(), Box::new(value));
        }
        Ok(())
    }
}

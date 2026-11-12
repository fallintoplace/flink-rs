// SPDX-License-Identifier: MIT OR Apache-2.0
//! Add execution-local keyed value state to process functions.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::graph::{
    BatchError, IncrementalOperator, IncrementalOutput, RuntimeEvent, RuntimeRecord,
};

use super::{KeyedValue, rich_input, rich_output};

/// Names one typed value held for each key by a [`KeyedProcessFunction`].
///
/// State names must be unique within one operator. A default value is returned
/// when the key has no stored value or after the state is cleared.
pub struct ValueStateDescriptor<T> {
    name: String,
    default_value: Option<T>,
}

impl<T> ValueStateDescriptor<T> {
    /// Creates a value state descriptor without a default value.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            default_value: None,
        }
    }

    /// Sets the value returned before an update and after a clear.
    pub fn with_default_value(mut self, value: T) -> Self {
        self.default_value = Some(value);
        self
    }

    /// Returns this state's operator-local name.
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// A mutable handle to one key's value state.
pub struct ValueState<'a, T> {
    stored: &'a mut Option<T>,
    default_value: Option<&'a T>,
}

impl<T> ValueState<'_, T> {
    /// Reads the stored value, or the descriptor default when no value is stored.
    pub fn value(&self) -> Option<&T> {
        self.stored.as_ref().or(self.default_value)
    }

    /// Stores a new value for the current key.
    pub fn update(&mut self, value: T) {
        *self.stored = Some(value);
    }

    /// Removes the stored value for the current key.
    pub fn clear(&mut self) {
        *self.stored = None;
    }
}

/// An error returned when one state name is used with multiple value types.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KeyedStateError {
    /// The named state was already created with another value type.
    TypeMismatch {
        /// The state name that was reused with another type.
        name: String,
    },
}

impl fmt::Display for KeyedStateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TypeMismatch { name } => write!(
                formatter,
                "keyed state {name:?} was accessed with a different value type"
            ),
        }
    }
}

impl std::error::Error for KeyedStateError {}

#[derive(Default)]
struct KeyedStateStore {
    values: HashMap<String, Box<dyn Any + Send + Sync>>,
}

#[derive(Default)]
struct KeyedStateSchema {
    types: HashMap<String, TypeId>,
}

impl KeyedStateSchema {
    fn register<T: 'static>(
        &mut self,
        descriptor: &ValueStateDescriptor<T>,
    ) -> Result<(), KeyedStateError> {
        match self.types.entry(descriptor.name.clone()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(TypeId::of::<T>());
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(entry)
                if *entry.get() == TypeId::of::<T>() =>
            {
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(_) => Err(KeyedStateError::TypeMismatch {
                name: descriptor.name.clone(),
            }),
        }
    }
}

impl KeyedStateStore {
    fn value_state<'a, T>(
        &'a mut self,
        descriptor: &'a ValueStateDescriptor<T>,
    ) -> Result<ValueState<'a, T>, KeyedStateError>
    where
        T: Send + Sync + 'static,
    {
        let stored = self
            .values
            .entry(descriptor.name.clone())
            .or_insert_with(|| Box::new(None::<T>))
            .downcast_mut::<Option<T>>()
            .ok_or_else(|| KeyedStateError::TypeMismatch {
                name: descriptor.name.clone(),
            })?;

        Ok(ValueState {
            stored,
            default_value: descriptor.default_value.as_ref(),
        })
    }
}

/// Context provided while a keyed process function handles one record.
pub struct KeyedProcessContext<'a, K> {
    key: &'a K,
    timestamp: Option<i64>,
    state: &'a mut KeyedStateStore,
    schema: &'a mut KeyedStateSchema,
}

impl<K> KeyedProcessContext<'_, K> {
    /// Returns the key for the record being processed.
    pub fn current_key(&self) -> &K {
        self.key
    }

    /// Returns the record's optional event-time timestamp in milliseconds.
    pub fn timestamp(&self) -> Option<i64> {
        self.timestamp
    }

    /// Returns a handle to the current key's named value state.
    pub fn get_state<'a, T>(
        &'a mut self,
        descriptor: &'a ValueStateDescriptor<T>,
    ) -> Result<ValueState<'a, T>, KeyedStateError>
    where
        T: Send + Sync + 'static,
    {
        self.schema.register(descriptor)?;
        self.state.value_state(descriptor)
    }
}

/// Processes keyed records with zero or more outputs and per-key value state.
///
/// A fresh function and state store are created for each local execution.
/// State is held in memory and is not serialized or included in checkpoints.
/// Timer callbacks and side-output collection are not part of this first API.
pub trait KeyedProcessFunction<K, T, U>: Send + 'static {
    /// Prepares this function before it receives records in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Processes one keyed value and returns zero or more output values.
    fn process_element(
        &mut self,
        value: &T,
        context: &mut KeyedProcessContext<'_, K>,
    ) -> Result<Vec<U>, String>;

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

pub(super) struct KeyedProcessOperator<K, T, U, F> {
    function: F,
    states: HashMap<(usize, Option<usize>, K), KeyedStateStore>,
    state_schema: KeyedStateSchema,
    record_index: usize,
    _types: PhantomData<fn(&T) -> U>,
}

impl<K, T, U, F> KeyedProcessOperator<K, T, U, F> {
    pub(super) fn new(function: F) -> Self {
        Self {
            function,
            states: HashMap::new(),
            state_schema: KeyedStateSchema::default(),
            record_index: 0,
            _types: PhantomData,
        }
    }
}

impl<K, T, U, F> IncrementalOperator for KeyedProcessOperator<K, T, U, F>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: KeyedProcessFunction<K, T, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        let output = match event {
            RuntimeEvent::Record(record) => {
                let keyed = rich_input::<KeyedValue<K, T>>(record, self.record_index)?;
                let state_key = (keyed.subtask, keyed.key_group, keyed.key.clone());
                let states = self.states.entry(state_key).or_default();
                let state_schema = &mut self.state_schema;
                let mut context = KeyedProcessContext {
                    key: &keyed.key,
                    timestamp: record.timestamp,
                    state: states,
                    schema: state_schema,
                };
                let values = self
                    .function
                    .process_element(keyed.value.as_ref(), &mut context)
                    .map_err(|message| BatchError {
                        record_index: Some(self.record_index),
                        message,
                    })?;
                self.record_index += 1;
                values
                    .into_iter()
                    .map(|value| {
                        RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), record.timestamp))
                    })
                    .collect()
            }
            event => vec![event.clone()],
        };
        Ok(rich_output(output))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }

    fn current_processing_time(&self) -> i64 {
        i64::MIN
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        None
    }
}

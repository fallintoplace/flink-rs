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

/// Names one ordered list held for each key by a [`KeyedProcessFunction`].
pub struct ListStateDescriptor<T> {
    name: String,
    _element_type: PhantomData<fn() -> T>,
}

/// Names one map held for each key by a [`KeyedProcessFunction`].
pub struct MapStateDescriptor<K, V> {
    name: String,
    _types: PhantomData<fn() -> (K, V)>,
}

impl<T> ListStateDescriptor<T> {
    /// Creates a list state descriptor without an initial value.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            _element_type: PhantomData,
        }
    }

    /// Returns this state's operator-local name.
    pub fn name(&self) -> &str {
        &self.name
    }
}

impl<K, V> MapStateDescriptor<K, V> {
    /// Creates a map state descriptor without initial entries.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            _types: PhantomData,
        }
    }

    /// Returns this state's operator-local name.
    pub fn name(&self) -> &str {
        &self.name
    }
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

/// A mutable handle to one key's ordered list state.
pub struct ListState<'a, T> {
    values: &'a mut Vec<T>,
}

impl<T> ListState<'_, T> {
    /// Returns the current elements, or `None` when the list is empty.
    pub fn get(&self) -> Option<&[T]> {
        (!self.values.is_empty()).then_some(self.values.as_slice())
    }

    /// Appends one element to this key's list.
    pub fn add(&mut self, value: T) {
        self.values.push(value);
    }

    /// Appends elements to this key's list. An empty input leaves it unchanged.
    pub fn add_all(&mut self, values: impl IntoIterator<Item = T>) {
        self.values.extend(values);
    }

    /// Replaces this key's list. An empty input clears it.
    pub fn update(&mut self, values: impl IntoIterator<Item = T>) {
        self.values.clear();
        self.values.extend(values);
    }

    /// Removes all elements for the current key.
    pub fn clear(&mut self) {
        self.values.clear();
    }
}

/// A mutable handle to one key's map state.
pub struct MapState<'a, K, V> {
    entries: &'a mut HashMap<K, V>,
}

impl<K: Eq + Hash, V> MapState<'_, K, V> {
    /// Returns the value associated with `key`, if present.
    pub fn get(&self, key: &K) -> Option<&V> {
        self.entries.get(key)
    }

    /// Associates `value` with `key`, replacing any existing value.
    pub fn put(&mut self, key: K, value: V) {
        self.entries.insert(key, value);
    }

    /// Inserts or replaces all entries from the iterator.
    pub fn put_all(&mut self, entries: impl IntoIterator<Item = (K, V)>) {
        self.entries.extend(entries);
    }

    /// Removes the entry for `key` if it exists.
    pub fn remove(&mut self, key: &K) {
        self.entries.remove(key);
    }

    /// Returns whether `key` has an entry.
    pub fn contains(&self, key: &K) -> bool {
        self.entries.contains_key(key)
    }

    /// Iterates over all key/value entries.
    pub fn entries(&self) -> impl Iterator<Item = (&K, &V)> {
        self.entries.iter()
    }

    /// Iterates over all keys.
    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.entries.keys()
    }

    /// Iterates over all values.
    pub fn values(&self) -> impl Iterator<Item = &V> {
        self.entries.values()
    }

    /// Returns whether this map has no entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Removes all entries for the current key.
    pub fn clear(&mut self) {
        self.entries.clear();
    }
}

/// An error returned when one state name is used with multiple value types.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum KeyedStateError {
    /// The named state was already created with another state type.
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
                "keyed state {name:?} was accessed with a different state type"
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

struct ValueStateType<T>(PhantomData<fn() -> T>);
struct ListStateType<T>(PhantomData<fn() -> T>);
struct MapStateType<K, V>(PhantomData<fn() -> (K, V)>);

impl KeyedStateSchema {
    fn register_value<T: 'static>(
        &mut self,
        descriptor: &ValueStateDescriptor<T>,
    ) -> Result<(), KeyedStateError> {
        self.register::<ValueStateType<T>>(&descriptor.name)
    }

    fn register_list<T: 'static>(
        &mut self,
        descriptor: &ListStateDescriptor<T>,
    ) -> Result<(), KeyedStateError> {
        self.register::<ListStateType<T>>(&descriptor.name)
    }

    fn register_map<K: 'static, V: 'static>(
        &mut self,
        descriptor: &MapStateDescriptor<K, V>,
    ) -> Result<(), KeyedStateError> {
        self.register::<MapStateType<K, V>>(&descriptor.name)
    }

    fn register<StateType: 'static>(&mut self, name: &str) -> Result<(), KeyedStateError> {
        match self.types.entry(name.to_owned()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(TypeId::of::<StateType>());
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(entry)
                if *entry.get() == TypeId::of::<StateType>() =>
            {
                Ok(())
            }
            std::collections::hash_map::Entry::Occupied(_) => Err(KeyedStateError::TypeMismatch {
                name: name.to_owned(),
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

    fn list_state<'a, T>(
        &'a mut self,
        descriptor: &'a ListStateDescriptor<T>,
    ) -> Result<ListState<'a, T>, KeyedStateError>
    where
        T: Send + Sync + 'static,
    {
        let values = self
            .values
            .entry(descriptor.name.clone())
            .or_insert_with(|| Box::new(Vec::<T>::new()))
            .downcast_mut::<Vec<T>>()
            .ok_or_else(|| KeyedStateError::TypeMismatch {
                name: descriptor.name.clone(),
            })?;

        Ok(ListState { values })
    }

    fn map_state<'a, K, V>(
        &'a mut self,
        descriptor: &'a MapStateDescriptor<K, V>,
    ) -> Result<MapState<'a, K, V>, KeyedStateError>
    where
        K: Eq + Hash + Send + Sync + 'static,
        V: Send + Sync + 'static,
    {
        let entries = self
            .values
            .entry(descriptor.name.clone())
            .or_insert_with(|| Box::new(HashMap::<K, V>::new()))
            .downcast_mut::<HashMap<K, V>>()
            .ok_or_else(|| KeyedStateError::TypeMismatch {
                name: descriptor.name.clone(),
            })?;

        Ok(MapState { entries })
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
        self.schema.register_value(descriptor)?;
        self.state.value_state(descriptor)
    }

    /// Returns a handle to the current key's named list state.
    pub fn get_list_state<'a, T>(
        &'a mut self,
        descriptor: &'a ListStateDescriptor<T>,
    ) -> Result<ListState<'a, T>, KeyedStateError>
    where
        T: Send + Sync + 'static,
    {
        self.schema.register_list(descriptor)?;
        self.state.list_state(descriptor)
    }

    /// Returns a handle to the current key's named map state.
    pub fn get_map_state<'a, Key, Value>(
        &'a mut self,
        descriptor: &'a MapStateDescriptor<Key, Value>,
    ) -> Result<MapState<'a, Key, Value>, KeyedStateError>
    where
        Key: Eq + Hash + Send + Sync + 'static,
        Value: Send + Sync + 'static,
    {
        self.schema.register_map(descriptor)?;
        self.state.map_state(descriptor)
    }
}

/// Processes keyed records with zero or more outputs and per-key value, list, or map state.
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

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Provide execution-local state, timers, and side outputs to process functions.

use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::hash::Hash;
use std::marker::PhantomData;
use std::sync::Arc;

use crate::graph::{
    BatchError, IncrementalOperator, IncrementalOutput, RuntimeEvent, RuntimeRecord,
};

use super::{KeyedValue, OutputTag, rich_input};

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

/// Identifies the clock that caused a keyed process timer to fire.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum KeyedTimeDomain {
    /// A timer fired after the current watermark reached its timestamp.
    EventTime,
    /// A timer fired after the processing-time clock reached its timestamp.
    ProcessingTime,
}

type KeyedTimerOwner<K> = (usize, Option<usize>, K);
type KeyedTimerOwners<K> = hashbrown::HashMap<KeyedTimerOwner<K>, (), ahash::RandomState>;

struct KeyedTimerQueue<K> {
    timers_by_timestamp: BTreeMap<i64, KeyedTimerOwners<K>>,
}

impl<K> Default for KeyedTimerQueue<K> {
    fn default() -> Self {
        Self {
            timers_by_timestamp: BTreeMap::new(),
        }
    }
}

impl<K> KeyedTimerQueue<K>
where
    K: Clone + Eq + Hash,
{
    fn register(
        &mut self,
        timestamp: i64,
        subtask: usize,
        key_group: Option<usize>,
        key: &K,
        key_hash: u64,
        owner_hasher: &ahash::RandomState,
    ) {
        let owners = self
            .timers_by_timestamp
            .entry(timestamp)
            .or_insert_with(|| KeyedTimerOwners::with_hasher(owner_hasher.clone()));
        // Check the borrowed key first so duplicate timers do not clone it.
        match owners.raw_entry_mut().from_hash(
            key_hash,
            |(owner_subtask, owner_key_group, owner_key)| {
                *owner_subtask == subtask && *owner_key_group == key_group && owner_key == key
            },
        ) {
            hashbrown::hash_map::RawEntryMut::Occupied(_) => {}
            hashbrown::hash_map::RawEntryMut::Vacant(entry) => {
                entry.insert_hashed_nocheck(key_hash, (subtask, key_group, key.clone()), ());
            }
        }
    }

    fn delete(
        &mut self,
        timestamp: i64,
        subtask: usize,
        key_group: Option<usize>,
        key: &K,
        key_hash: u64,
    ) {
        let remove_timestamp = self
            .timers_by_timestamp
            .get_mut(&timestamp)
            .is_some_and(|owners| {
                if let hashbrown::hash_map::RawEntryMut::Occupied(entry) = owners
                    .raw_entry_mut()
                    .from_hash(key_hash, |(owner_subtask, owner_key_group, owner_key)| {
                        *owner_subtask == subtask
                            && *owner_key_group == key_group
                            && owner_key == key
                    })
                {
                    entry.remove_entry();
                }
                owners.is_empty()
            });
        if remove_timestamp {
            self.timers_by_timestamp.remove(&timestamp);
        }
    }

    fn pop_due(&mut self, due_through: i64) -> Option<(i64, KeyedTimerOwners<K>)> {
        if self
            .timers_by_timestamp
            .first_key_value()
            .is_none_or(|(timestamp, _)| *timestamp > due_through)
        {
            return None;
        }

        self.timers_by_timestamp.pop_first()
    }

    fn next_timestamp(&self) -> Option<i64> {
        self.timers_by_timestamp
            .first_key_value()
            .map(|(timestamp, _)| *timestamp)
    }
}

struct KeyedProcessTimers<K> {
    // Timestamp buckets clone this builder so one key hash can serve every deadline.
    owner_hasher: ahash::RandomState,
    event_time: KeyedTimerQueue<K>,
    processing_time: KeyedTimerQueue<K>,
}

impl<K> Default for KeyedProcessTimers<K> {
    fn default() -> Self {
        let owner_hasher = ahash::RandomState::new();
        Self {
            owner_hasher,
            event_time: KeyedTimerQueue::default(),
            processing_time: KeyedTimerQueue::default(),
        }
    }
}

impl<K> KeyedProcessTimers<K> {
    fn owner_hash(&self, subtask: usize, key_group: Option<usize>, key: &K) -> u64
    where
        K: Hash,
    {
        self.owner_hasher.hash_one((subtask, key_group, key))
    }

    fn queue_mut(&mut self, time_domain: KeyedTimeDomain) -> &mut KeyedTimerQueue<K> {
        match time_domain {
            KeyedTimeDomain::EventTime => &mut self.event_time,
            KeyedTimeDomain::ProcessingTime => &mut self.processing_time,
        }
    }
}

/// Registers and cancels timers for the key currently being processed.
pub struct KeyedTimerService<'a, K> {
    key: &'a K,
    subtask: usize,
    key_group: Option<usize>,
    cached_key_hash: Option<u64>,
    current_processing_time: i64,
    current_watermark: i64,
    timers: &'a mut KeyedProcessTimers<K>,
}

impl<K> KeyedTimerService<'_, K>
where
    K: Clone + Eq + Hash,
{
    fn key_hash(&mut self) -> u64 {
        if let Some(hash) = self.cached_key_hash {
            return hash;
        }

        let hash = self
            .timers
            .owner_hash(self.subtask, self.key_group, self.key);
        self.cached_key_hash = Some(hash);
        hash
    }

    /// Returns the processing-time clock in milliseconds.
    pub fn current_processing_time(&self) -> i64 {
        self.current_processing_time
    }

    /// Returns the latest event-time watermark in milliseconds.
    pub fn current_watermark(&self) -> i64 {
        self.current_watermark
    }

    /// Registers one event-time timer for the current key.
    ///
    /// Registration is deduplicated for the same key and timestamp.
    pub fn register_event_time_timer(&mut self, timestamp: i64) {
        let key_hash = self.key_hash();
        self.timers.event_time.register(
            timestamp,
            self.subtask,
            self.key_group,
            self.key,
            key_hash,
            &self.timers.owner_hasher,
        );
    }

    /// Deletes the event-time timer for the current key and timestamp.
    pub fn delete_event_time_timer(&mut self, timestamp: i64) {
        let key_hash = self.key_hash();
        self.timers
            .event_time
            .delete(timestamp, self.subtask, self.key_group, self.key, key_hash);
    }

    /// Registers one processing-time timer for the current key.
    ///
    /// Registration is deduplicated for the same key and timestamp.
    pub fn register_processing_time_timer(&mut self, timestamp: i64) {
        let key_hash = self.key_hash();
        self.timers.processing_time.register(
            timestamp,
            self.subtask,
            self.key_group,
            self.key,
            key_hash,
            &self.timers.owner_hasher,
        );
    }

    /// Deletes the processing-time timer for the current key and timestamp.
    pub fn delete_processing_time_timer(&mut self, timestamp: i64) {
        let key_hash = self.key_hash();
        self.timers.processing_time.delete(
            timestamp,
            self.subtask,
            self.key_group,
            self.key,
            key_hash,
        );
    }
}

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

type KeyedProcessStateMap<K> =
    hashbrown::HashMap<(usize, Option<usize>, K), KeyedStateStore, ahash::RandomState>;

fn new_keyed_process_state_map<K>() -> KeyedProcessStateMap<K> {
    hashbrown::HashMap::with_hasher(ahash::RandomState::new())
}

fn keyed_process_state_get_or_insert_with<'a, K>(
    states: &'a mut KeyedProcessStateMap<K>,
    subtask: usize,
    key_group: Option<usize>,
    key: &K,
) -> &'a mut KeyedStateStore
where
    K: Clone + Eq + Hash,
{
    let hash = states.hasher().hash_one((&subtask, &key_group, key));
    match states.raw_entry_mut().from_hash(
        hash,
        |(candidate_subtask, candidate_group, candidate_key)| {
            candidate_subtask == &subtask && candidate_group == &key_group && candidate_key == key
        },
    ) {
        hashbrown::hash_map::RawEntryMut::Occupied(entry) => entry.into_mut(),
        hashbrown::hash_map::RawEntryMut::Vacant(entry) => {
            // State owns the key, so clone it only when this namespace is new.
            entry
                .insert_hashed_nocheck(
                    hash,
                    (subtask, key_group, key.clone()),
                    KeyedStateStore::default(),
                )
                .1
        }
    }
}

/// Context provided while a keyed process function handles a record or timer.
pub struct KeyedProcessContext<'a, K> {
    key: &'a K,
    timestamp: Option<i64>,
    time_domain: Option<KeyedTimeDomain>,
    state: &'a mut KeyedStateStore,
    schema: &'a mut KeyedStateSchema,
    timer_service: KeyedTimerService<'a, K>,
    side_outputs: &'a mut HashMap<String, Vec<RuntimeEvent>>,
}

impl<'ctx, K> KeyedProcessContext<'ctx, K> {
    /// Returns the key for the record or timer currently being processed.
    pub fn current_key(&self) -> &K {
        self.key
    }

    /// Returns the record timestamp, or the firing timer timestamp.
    pub fn timestamp(&self) -> Option<i64> {
        self.timestamp
    }

    /// Returns the timer's clock domain from `on_timer`, or `None` for records.
    pub fn time_domain(&self) -> Option<KeyedTimeDomain> {
        self.time_domain
    }

    /// Returns the timer service for the current key.
    pub fn timer_service(&mut self) -> &mut KeyedTimerService<'ctx, K> {
        &mut self.timer_service
    }

    /// Emits `value` to the stream identified by `output_tag`.
    ///
    /// The side output keeps the optional record timestamp, or the firing
    /// timer timestamp when called from `on_timer`.
    pub fn output<T>(&mut self, output_tag: &OutputTag<T>, value: T)
    where
        T: Send + Sync + 'static,
    {
        self.side_outputs
            .entry(output_tag.id().to_owned())
            .or_default()
            .push(RuntimeEvent::Record(RuntimeRecord::new(
                Arc::new(value),
                self.timestamp,
            )));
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

/// Processes keyed records with per-key state, event-time and processing-time
/// timers, and typed side outputs.
///
/// A fresh function and state store are created for each local execution.
/// State is held in memory and is not serialized or included in checkpoints.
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

    /// Handles a registered timer and returns zero or more output values.
    ///
    /// The default implementation ignores timers. Event-time outputs receive
    /// the timer timestamp; processing-time outputs have no event timestamp.
    /// The context identifies the key and time domain in either case.
    fn on_timer(
        &mut self,
        _timestamp: i64,
        _context: &mut KeyedProcessContext<'_, K>,
    ) -> Result<Vec<U>, String> {
        Ok(Vec::new())
    }

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

pub(super) struct KeyedProcessOperator<K, T, U, F> {
    function: F,
    states: KeyedProcessStateMap<K>,
    state_schema: KeyedStateSchema,
    timers: KeyedProcessTimers<K>,
    processing_time: Arc<dyn Fn() -> i64 + Send + Sync>,
    current_processing_time: i64,
    current_watermark: i64,
    record_index: usize,
    _types: PhantomData<fn(&T) -> U>,
}

impl<K, T, U, F> KeyedProcessOperator<K, T, U, F> {
    pub(super) fn new(function: F, processing_time: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        Self {
            function,
            states: new_keyed_process_state_map(),
            state_schema: KeyedStateSchema::default(),
            timers: KeyedProcessTimers::default(),
            processing_time,
            current_processing_time: i64::MIN,
            current_watermark: i64::MIN,
            record_index: 0,
            _types: PhantomData,
        }
    }
}

impl<K, T, U, F> KeyedProcessOperator<K, T, U, F>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: KeyedProcessFunction<K, T, U>,
{
    fn incremental_output(
        &self,
        events: Vec<RuntimeEvent>,
        side_outputs: HashMap<String, Vec<RuntimeEvent>>,
    ) -> IncrementalOutput {
        IncrementalOutput {
            output: crate::graph::OperatorOutput {
                main: events,
                side_outputs,
                late_records_dropped: 0,
            },
            current_processing_time: self.current_processing_time,
            next_processing_time_timer: self.timers.processing_time.next_timestamp(),
        }
    }

    fn advance_processing_time(&mut self) {
        self.current_processing_time = self.current_processing_time.max((self.processing_time)());
    }

    fn fire_due_timers(
        &mut self,
        time_domain: KeyedTimeDomain,
        due_through: i64,
        output: &mut Vec<RuntimeEvent>,
        side_outputs: &mut HashMap<String, Vec<RuntimeEvent>>,
    ) -> Result<(), BatchError> {
        loop {
            let due = self.timers.queue_mut(time_domain).pop_due(due_through);
            let Some((timestamp, owners)) = due else {
                break;
            };

            for ((subtask, key_group, key), ()) in owners {
                let state = keyed_process_state_get_or_insert_with(
                    &mut self.states,
                    subtask,
                    key_group,
                    &key,
                );
                let mut context = KeyedProcessContext {
                    key: &key,
                    timestamp: Some(timestamp),
                    time_domain: Some(time_domain),
                    state,
                    schema: &mut self.state_schema,
                    timer_service: KeyedTimerService {
                        key: &key,
                        subtask,
                        key_group,
                        cached_key_hash: None,
                        current_processing_time: self.current_processing_time,
                        current_watermark: self.current_watermark,
                        timers: &mut self.timers,
                    },
                    side_outputs,
                };
                let values =
                    self.function
                        .on_timer(timestamp, &mut context)
                        .map_err(|message| BatchError {
                            record_index: None,
                            message,
                        })?;
                let output_timestamp = match time_domain {
                    KeyedTimeDomain::EventTime => Some(timestamp),
                    KeyedTimeDomain::ProcessingTime => None,
                };
                output.extend(values.into_iter().map(|value| {
                    RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), output_timestamp))
                }));
            }
        }

        Ok(())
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
        self.advance_processing_time();
        let mut output = Vec::new();
        let mut side_outputs = HashMap::new();
        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;

        match event {
            RuntimeEvent::Record(record) => {
                let keyed = rich_input::<KeyedValue<K, T>>(record, self.record_index)?;
                let subtask = keyed.subtask;
                let key_group = keyed.key_group;
                let states = keyed_process_state_get_or_insert_with(
                    &mut self.states,
                    subtask,
                    key_group,
                    &keyed.key,
                );
                let state_schema = &mut self.state_schema;
                let mut context = KeyedProcessContext {
                    key: &keyed.key,
                    timestamp: record.timestamp,
                    time_domain: None,
                    state: states,
                    schema: state_schema,
                    timer_service: KeyedTimerService {
                        key: &keyed.key,
                        subtask,
                        key_group,
                        cached_key_hash: None,
                        current_processing_time: self.current_processing_time,
                        current_watermark: self.current_watermark,
                        timers: &mut self.timers,
                    },
                    side_outputs: &mut side_outputs,
                };
                let values = self
                    .function
                    .process_element(keyed.value.as_ref(), &mut context)
                    .map_err(|message| BatchError {
                        record_index: Some(self.record_index),
                        message,
                    })?;
                self.record_index += 1;
                output.extend(values.into_iter().map(|value| {
                    RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), record.timestamp))
                }));

                self.fire_due_timers(
                    KeyedTimeDomain::ProcessingTime,
                    self.current_processing_time,
                    &mut output,
                    &mut side_outputs,
                )?;
                self.fire_due_timers(
                    KeyedTimeDomain::EventTime,
                    self.current_watermark,
                    &mut output,
                    &mut side_outputs,
                )?;
            }
            RuntimeEvent::Watermark(watermark) => {
                self.current_watermark = self.current_watermark.max(watermark.timestamp());
                self.fire_due_timers(
                    KeyedTimeDomain::EventTime,
                    self.current_watermark,
                    &mut output,
                    &mut side_outputs,
                )?;
                output.push(event.clone());
            }
            event => output.push(event.clone()),
        }

        Ok(self.incremental_output(output, side_outputs))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.advance_processing_time();
        let mut output = Vec::new();
        let mut side_outputs = HashMap::new();
        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;
        Ok(self.incremental_output(output, side_outputs))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.on_processing_time()
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }

    fn current_processing_time(&self) -> i64 {
        self.current_processing_time
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        self.timers.processing_time.next_timestamp()
    }
}

/// Timer service for an unkeyed connected process function.
///
/// Timers are scoped to the operator instance and deduplicated per timestamp
/// within each time domain.
pub struct CoProcessTimerService<'a> {
    current_processing_time: i64,
    current_watermark: i64,
    timers: &'a mut KeyedProcessTimers<()>,
}

impl CoProcessTimerService<'_> {
    fn owner() -> KeyedTimerOwner<()> {
        (0, None, ())
    }

    /// Returns the processing-time clock in milliseconds.
    pub fn current_processing_time(&self) -> i64 {
        self.current_processing_time
    }

    /// Returns the latest combined event-time watermark in milliseconds.
    pub fn current_watermark(&self) -> i64 {
        self.current_watermark
    }

    /// Registers an event-time timer for this connected operator.
    pub fn register_event_time_timer(&mut self, timestamp: i64) {
        let (subtask, key_group, key) = Self::owner();
        let key_hash = self.timers.owner_hash(subtask, key_group, &key);
        self.timers.event_time.register(
            timestamp,
            subtask,
            key_group,
            &key,
            key_hash,
            &self.timers.owner_hasher,
        );
    }

    /// Deletes an event-time timer for this connected operator.
    pub fn delete_event_time_timer(&mut self, timestamp: i64) {
        let (subtask, key_group, key) = Self::owner();
        let key_hash = self.timers.owner_hash(subtask, key_group, &key);
        self.timers
            .event_time
            .delete(timestamp, subtask, key_group, &key, key_hash);
    }

    /// Registers a processing-time timer for this connected operator.
    pub fn register_processing_time_timer(&mut self, timestamp: i64) {
        let (subtask, key_group, key) = Self::owner();
        let key_hash = self.timers.owner_hash(subtask, key_group, &key);
        self.timers.processing_time.register(
            timestamp,
            subtask,
            key_group,
            &key,
            key_hash,
            &self.timers.owner_hasher,
        );
    }

    /// Deletes a processing-time timer for this connected operator.
    pub fn delete_processing_time_timer(&mut self, timestamp: i64) {
        let (subtask, key_group, key) = Self::owner();
        let key_hash = self.timers.owner_hash(subtask, key_group, &key);
        self.timers
            .processing_time
            .delete(timestamp, subtask, key_group, &key, key_hash);
    }
}

/// Context provided while an unkeyed connected process function handles a
/// record or timer.
pub struct CoProcessContext<'a> {
    timestamp: Option<i64>,
    time_domain: Option<KeyedTimeDomain>,
    timer_service: CoProcessTimerService<'a>,
    side_outputs: &'a mut HashMap<String, Vec<RuntimeEvent>>,
}

impl<'a> CoProcessContext<'a> {
    /// Returns the record timestamp, or the firing timer timestamp.
    pub fn timestamp(&self) -> Option<i64> {
        self.timestamp
    }

    /// Returns the timer clock domain, or `None` when handling a record.
    pub fn time_domain(&self) -> Option<KeyedTimeDomain> {
        self.time_domain
    }

    /// Returns the operator-scoped timer service.
    pub fn timer_service(&mut self) -> &mut CoProcessTimerService<'a> {
        &mut self.timer_service
    }

    /// Emits `value` to the stream identified by `output_tag`.
    ///
    /// The side output keeps the optional record timestamp, or the firing
    /// timer timestamp when called from `on_timer`.
    pub fn output<T>(&mut self, output_tag: &OutputTag<T>, value: T)
    where
        T: Send + Sync + 'static,
    {
        self.side_outputs
            .entry(output_tag.id().to_owned())
            .or_default()
            .push(RuntimeEvent::Record(RuntimeRecord::new(
                Arc::new(value),
                self.timestamp,
            )));
    }
}

/// Processes records from two connected streams and can register timers.
///
/// The function receives separate callbacks for each input. Timers are scoped
/// to the local operator instance; keyed state is available through
/// [`KeyedCoProcessFunction`] after calling `key_by` instead.
pub trait CoProcessFunction<T1, T2, U>: Send + 'static {
    /// Prepares this function before it receives records in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Processes a value from the first connected stream.
    fn process_element1(
        &mut self,
        value: &T1,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<U>, String>;

    /// Processes a value from the second connected stream.
    fn process_element2(
        &mut self,
        value: &T2,
        context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<U>, String>;

    /// Handles a registered timer and returns zero or more output values.
    ///
    /// The default implementation ignores timers. Outputs receive the timer's
    /// timestamp, and the context identifies the timer's clock domain.
    fn on_timer(
        &mut self,
        _timestamp: i64,
        _context: &mut CoProcessContext<'_>,
    ) -> Result<Vec<U>, String> {
        Ok(Vec::new())
    }

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

pub(super) struct CoProcessOperator<T1, T2, U, F> {
    function: F,
    timers: KeyedProcessTimers<()>,
    processing_time: Arc<dyn Fn() -> i64 + Send + Sync>,
    current_processing_time: i64,
    current_watermark: i64,
    record_index: usize,
    _types: PhantomData<fn(&T1, &T2) -> U>,
}

impl<T1, T2, U, F> CoProcessOperator<T1, T2, U, F> {
    pub(super) fn new(function: F, processing_time: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        Self {
            function,
            timers: KeyedProcessTimers::default(),
            processing_time,
            current_processing_time: i64::MIN,
            current_watermark: i64::MIN,
            record_index: 0,
            _types: PhantomData,
        }
    }
}

impl<T1, T2, U, F> CoProcessOperator<T1, T2, U, F>
where
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: CoProcessFunction<T1, T2, U>,
{
    fn incremental_output(
        &self,
        events: Vec<RuntimeEvent>,
        side_outputs: HashMap<String, Vec<RuntimeEvent>>,
    ) -> IncrementalOutput {
        IncrementalOutput {
            output: crate::graph::OperatorOutput {
                main: events,
                side_outputs,
                late_records_dropped: 0,
            },
            current_processing_time: self.current_processing_time,
            next_processing_time_timer: self.timers.processing_time.next_timestamp(),
        }
    }

    fn advance_processing_time(&mut self) {
        self.current_processing_time = self.current_processing_time.max((self.processing_time)());
    }

    fn process_value<V, Process>(
        &mut self,
        value: &V,
        timestamp: Option<i64>,
        side_outputs: &mut HashMap<String, Vec<RuntimeEvent>>,
        process: Process,
    ) -> Result<Vec<U>, BatchError>
    where
        V: Send + Sync + 'static,
        Process: FnOnce(&mut F, &V, &mut CoProcessContext<'_>) -> Result<Vec<U>, String>,
    {
        let record_index = self.record_index;
        let values = {
            let mut context = CoProcessContext {
                timestamp,
                time_domain: None,
                timer_service: CoProcessTimerService {
                    current_processing_time: self.current_processing_time,
                    current_watermark: self.current_watermark,
                    timers: &mut self.timers,
                },
                side_outputs,
            };
            process(&mut self.function, value, &mut context).map_err(|message| BatchError {
                record_index: Some(record_index),
                message,
            })?
        };
        self.record_index += 1;
        Ok(values)
    }

    fn fire_due_timers(
        &mut self,
        time_domain: KeyedTimeDomain,
        due_through: i64,
        output: &mut Vec<RuntimeEvent>,
        side_outputs: &mut HashMap<String, Vec<RuntimeEvent>>,
    ) -> Result<(), BatchError> {
        loop {
            let due = self.timers.queue_mut(time_domain).pop_due(due_through);
            let Some((timestamp, owners)) = due else {
                break;
            };

            // An unkeyed connected operator has one timer owner.
            for _ in owners {
                let mut context = CoProcessContext {
                    timestamp: Some(timestamp),
                    time_domain: Some(time_domain),
                    timer_service: CoProcessTimerService {
                        current_processing_time: self.current_processing_time,
                        current_watermark: self.current_watermark,
                        timers: &mut self.timers,
                    },
                    side_outputs,
                };
                let values =
                    self.function
                        .on_timer(timestamp, &mut context)
                        .map_err(|message| BatchError {
                            record_index: None,
                            message,
                        })?;
                output.extend(values.into_iter().map(|value| {
                    RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), Some(timestamp)))
                }));
            }
        }

        Ok(())
    }

    fn process_control_event(
        &mut self,
        event: &RuntimeEvent,
    ) -> Result<IncrementalOutput, BatchError> {
        self.advance_processing_time();
        let mut output = Vec::new();
        let mut side_outputs = HashMap::new();
        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;

        match event {
            RuntimeEvent::Watermark(watermark) => {
                self.current_watermark = self.current_watermark.max(watermark.timestamp());
                self.fire_due_timers(
                    KeyedTimeDomain::EventTime,
                    self.current_watermark,
                    &mut output,
                    &mut side_outputs,
                )?;
                output.push(event.clone());
            }
            event => output.push(event.clone()),
        }

        Ok(self.incremental_output(output, side_outputs))
    }
}

impl<T1, T2, U, F> IncrementalOperator for CoProcessOperator<T1, T2, U, F>
where
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: CoProcessFunction<T1, T2, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        if matches!(event, RuntimeEvent::Record(_)) {
            return self.process_input(0, event);
        }
        self.process_control_event(event)
    }

    fn process_input(
        &mut self,
        input_index: usize,
        event: &RuntimeEvent,
    ) -> Result<IncrementalOutput, BatchError> {
        let RuntimeEvent::Record(record) = event else {
            return self.process_event(event);
        };
        self.advance_processing_time();
        let mut output = Vec::new();
        let mut side_outputs = HashMap::new();
        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;

        let values = match input_index {
            0 => {
                let value = rich_input::<T1>(record, self.record_index)?;
                self.process_value(
                    value,
                    record.timestamp,
                    &mut side_outputs,
                    |function, value, context| function.process_element1(value, context),
                )?
            }
            1 => {
                let value = rich_input::<T2>(record, self.record_index)?;
                self.process_value(
                    value,
                    record.timestamp,
                    &mut side_outputs,
                    |function, value, context| function.process_element2(value, context),
                )?
            }
            _ => {
                return Err(BatchError {
                    record_index: Some(self.record_index),
                    message: format!("co-process input index {input_index} is out of range"),
                });
            }
        };
        output.extend(values.into_iter().map(|value| {
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), record.timestamp))
        }));

        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;
        self.fire_due_timers(
            KeyedTimeDomain::EventTime,
            self.current_watermark,
            &mut output,
            &mut side_outputs,
        )?;
        Ok(self.incremental_output(output, side_outputs))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.advance_processing_time();
        let mut output = Vec::new();
        let mut side_outputs = HashMap::new();
        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;
        Ok(self.incremental_output(output, side_outputs))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.on_processing_time()
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }

    fn current_processing_time(&self) -> i64 {
        self.current_processing_time
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        self.timers.processing_time.next_timestamp()
    }
}

/// Processes two connected keyed streams with shared per-key state and timers.
///
/// A fresh function and state store are created for each local execution.
/// State is held in memory and is not serialized or included in checkpoints.
pub trait KeyedCoProcessFunction<K, T1, T2, U>: Send + 'static {
    /// Prepares this function before it receives records in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Processes a value from the first connected stream.
    fn process_element1(
        &mut self,
        value: &T1,
        context: &mut KeyedProcessContext<'_, K>,
    ) -> Result<Vec<U>, String>;

    /// Processes a value from the second connected stream.
    fn process_element2(
        &mut self,
        value: &T2,
        context: &mut KeyedProcessContext<'_, K>,
    ) -> Result<Vec<U>, String>;

    /// Handles a registered timer and returns zero or more output values.
    ///
    /// The default implementation ignores timers. Outputs receive the timer's
    /// timestamp, and the context identifies the key and time domain.
    fn on_timer(
        &mut self,
        _timestamp: i64,
        _context: &mut KeyedProcessContext<'_, K>,
    ) -> Result<Vec<U>, String> {
        Ok(Vec::new())
    }

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

pub(super) struct KeyedCoProcessOperator<K, T1, T2, U, F> {
    function: F,
    states: HashMap<(usize, Option<usize>, K), KeyedStateStore>,
    state_schema: KeyedStateSchema,
    timers: KeyedProcessTimers<K>,
    processing_time: Arc<dyn Fn() -> i64 + Send + Sync>,
    current_processing_time: i64,
    current_watermark: i64,
    record_index: usize,
    _types: PhantomData<fn(&T1, &T2) -> U>,
}

impl<K, T1, T2, U, F> KeyedCoProcessOperator<K, T1, T2, U, F> {
    pub(super) fn new(function: F, processing_time: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        Self {
            function,
            states: HashMap::new(),
            state_schema: KeyedStateSchema::default(),
            timers: KeyedProcessTimers::default(),
            processing_time,
            current_processing_time: i64::MIN,
            current_watermark: i64::MIN,
            record_index: 0,
            _types: PhantomData,
        }
    }
}

impl<K, T1, T2, U, F> KeyedCoProcessOperator<K, T1, T2, U, F>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: KeyedCoProcessFunction<K, T1, T2, U>,
{
    fn incremental_output(
        &self,
        events: Vec<RuntimeEvent>,
        side_outputs: HashMap<String, Vec<RuntimeEvent>>,
    ) -> IncrementalOutput {
        IncrementalOutput {
            output: crate::graph::OperatorOutput {
                main: events,
                side_outputs,
                late_records_dropped: 0,
            },
            current_processing_time: self.current_processing_time,
            next_processing_time_timer: self.timers.processing_time.next_timestamp(),
        }
    }

    fn advance_processing_time(&mut self) {
        self.current_processing_time = self.current_processing_time.max((self.processing_time)());
    }

    fn process_value<V, Process>(
        &mut self,
        keyed: &KeyedValue<K, V>,
        timestamp: Option<i64>,
        side_outputs: &mut HashMap<String, Vec<RuntimeEvent>>,
        process: Process,
    ) -> Result<Vec<U>, BatchError>
    where
        V: Send + Sync + 'static,
        Process: FnOnce(&mut F, &V, &mut KeyedProcessContext<'_, K>) -> Result<Vec<U>, String>,
    {
        let record_index = self.record_index;
        let values = {
            let state_key = (keyed.subtask, keyed.key_group, keyed.key.clone());
            let state = self.states.entry(state_key).or_default();
            let mut context = KeyedProcessContext {
                key: &keyed.key,
                timestamp,
                time_domain: None,
                state,
                schema: &mut self.state_schema,
                timer_service: KeyedTimerService {
                    key: &keyed.key,
                    subtask: keyed.subtask,
                    key_group: keyed.key_group,
                    cached_key_hash: None,
                    current_processing_time: self.current_processing_time,
                    current_watermark: self.current_watermark,
                    timers: &mut self.timers,
                },
                side_outputs,
            };
            process(&mut self.function, keyed.value.as_ref(), &mut context).map_err(|message| {
                BatchError {
                    record_index: Some(record_index),
                    message,
                }
            })?
        };
        self.record_index += 1;
        Ok(values)
    }

    fn fire_due_timers(
        &mut self,
        time_domain: KeyedTimeDomain,
        due_through: i64,
        output: &mut Vec<RuntimeEvent>,
        side_outputs: &mut HashMap<String, Vec<RuntimeEvent>>,
    ) -> Result<(), BatchError> {
        loop {
            let due = self.timers.queue_mut(time_domain).pop_due(due_through);
            let Some((timestamp, owners)) = due else {
                break;
            };

            for ((subtask, key_group, key), ()) in owners {
                let state_key = (subtask, key_group, key.clone());
                let state = self.states.entry(state_key).or_default();
                let mut context = KeyedProcessContext {
                    key: &key,
                    timestamp: Some(timestamp),
                    time_domain: Some(time_domain),
                    state,
                    schema: &mut self.state_schema,
                    timer_service: KeyedTimerService {
                        key: &key,
                        subtask,
                        key_group,
                        cached_key_hash: None,
                        current_processing_time: self.current_processing_time,
                        current_watermark: self.current_watermark,
                        timers: &mut self.timers,
                    },
                    side_outputs,
                };
                let values =
                    self.function
                        .on_timer(timestamp, &mut context)
                        .map_err(|message| BatchError {
                            record_index: None,
                            message,
                        })?;
                output.extend(values.into_iter().map(|value| {
                    RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), Some(timestamp)))
                }));
            }
        }

        Ok(())
    }

    fn process_control_event(
        &mut self,
        event: &RuntimeEvent,
    ) -> Result<IncrementalOutput, BatchError> {
        self.advance_processing_time();
        let mut output = Vec::new();
        let mut side_outputs = HashMap::new();
        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;

        match event {
            RuntimeEvent::Watermark(watermark) => {
                self.current_watermark = self.current_watermark.max(watermark.timestamp());
                self.fire_due_timers(
                    KeyedTimeDomain::EventTime,
                    self.current_watermark,
                    &mut output,
                    &mut side_outputs,
                )?;
                output.push(event.clone());
            }
            event => output.push(event.clone()),
        }

        Ok(self.incremental_output(output, side_outputs))
    }
}

impl<K, T1, T2, U, F> IncrementalOperator for KeyedCoProcessOperator<K, T1, T2, U, F>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: KeyedCoProcessFunction<K, T1, T2, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        if matches!(event, RuntimeEvent::Record(_)) {
            return self.process_input(0, event);
        }
        self.process_control_event(event)
    }

    fn process_input(
        &mut self,
        input_index: usize,
        event: &RuntimeEvent,
    ) -> Result<IncrementalOutput, BatchError> {
        let RuntimeEvent::Record(record) = event else {
            return self.process_event(event);
        };
        self.advance_processing_time();
        let mut output = Vec::new();
        let mut side_outputs = HashMap::new();
        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;

        let values = match input_index {
            0 => {
                let keyed = rich_input::<KeyedValue<K, T1>>(record, self.record_index)?;
                self.process_value(
                    keyed,
                    record.timestamp,
                    &mut side_outputs,
                    |function, value, context| function.process_element1(value, context),
                )?
            }
            1 => {
                let keyed = rich_input::<KeyedValue<K, T2>>(record, self.record_index)?;
                self.process_value(
                    keyed,
                    record.timestamp,
                    &mut side_outputs,
                    |function, value, context| function.process_element2(value, context),
                )?
            }
            _ => {
                return Err(BatchError {
                    record_index: Some(self.record_index),
                    message: format!("keyed co-process input index {input_index} is out of range"),
                });
            }
        };
        output.extend(values.into_iter().map(|value| {
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), record.timestamp))
        }));

        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;
        self.fire_due_timers(
            KeyedTimeDomain::EventTime,
            self.current_watermark,
            &mut output,
            &mut side_outputs,
        )?;
        Ok(self.incremental_output(output, side_outputs))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.advance_processing_time();
        let mut output = Vec::new();
        let mut side_outputs = HashMap::new();
        self.fire_due_timers(
            KeyedTimeDomain::ProcessingTime,
            self.current_processing_time,
            &mut output,
            &mut side_outputs,
        )?;
        Ok(self.incremental_output(output, side_outputs))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.on_processing_time()
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }

    fn current_processing_time(&self) -> i64 {
        self.current_processing_time
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        self.timers.processing_time.next_timestamp()
    }
}

/// Context available while processing one pair in a keyed interval join.
pub struct IntervalJoinContext<'a> {
    left_timestamp: i64,
    right_timestamp: i64,
    side_outputs: &'a mut HashMap<String, Vec<RuntimeEvent>>,
}

impl IntervalJoinContext<'_> {
    /// Returns the timestamp of the matched left record.
    pub fn left_timestamp(&self) -> i64 {
        self.left_timestamp
    }

    /// Returns the timestamp of the matched right record.
    pub fn right_timestamp(&self) -> i64 {
        self.right_timestamp
    }

    /// Returns the larger timestamp of the matched records.
    pub fn timestamp(&self) -> i64 {
        self.left_timestamp.max(self.right_timestamp)
    }

    /// Emits `value` to the stream identified by `output_tag`.
    ///
    /// The side output receives the same maximum timestamp as the joined pair.
    pub fn output<T>(&mut self, output_tag: &OutputTag<T>, value: T)
    where
        T: Send + Sync + 'static,
    {
        let timestamp = self.timestamp();
        self.side_outputs
            .entry(output_tag.id().to_owned())
            .or_default()
            .push(RuntimeEvent::Record(RuntimeRecord::new(
                Arc::new(value),
                Some(timestamp),
            )));
    }
}

/// Processes each matching pair emitted by a keyed interval join.
pub trait IntervalJoinFunction<T1, T2, U>: Send + 'static {
    /// Prepares this function before it receives pairs in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Processes one pair of left and right values.
    fn process_element(
        &mut self,
        left: &T1,
        right: &T2,
        context: &mut IntervalJoinContext<'_>,
    ) -> Result<Vec<U>, String>;

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

struct IntervalJoinBuffers<T1, T2> {
    left: BTreeMap<i64, Vec<Arc<T1>>>,
    right: BTreeMap<i64, Vec<Arc<T2>>>,
}

impl<T1, T2> Default for IntervalJoinBuffers<T1, T2> {
    fn default() -> Self {
        Self {
            left: BTreeMap::new(),
            right: BTreeMap::new(),
        }
    }
}

struct IntervalJoinPair<T1, T2> {
    left: Arc<T1>,
    right: Arc<T2>,
    left_timestamp: i64,
    right_timestamp: i64,
}

pub(super) struct IntervalJoinOperator<K, T1, T2, U, F> {
    function: F,
    buffers: HashMap<KeyedTimerOwner<K>, IntervalJoinBuffers<T1, T2>>,
    timers: KeyedProcessTimers<K>,
    lower_bound: i128,
    upper_bound: i128,
    left_cleanup_offset: i128,
    right_cleanup_offset: i128,
    left_late_data_tag: Option<String>,
    right_late_data_tag: Option<String>,
    current_watermark: i64,
    has_watermark: bool,
    record_index: usize,
    _output_type: PhantomData<fn() -> U>,
}

impl<K, T1, T2, U, F> IntervalJoinOperator<K, T1, T2, U, F> {
    pub(super) fn new(
        function: F,
        lower_bound_ms: i64,
        upper_bound_ms: i64,
        lower_bound_inclusive: bool,
        upper_bound_inclusive: bool,
        left_late_data_tag: Option<String>,
        right_late_data_tag: Option<String>,
    ) -> Self {
        let lower_bound = i128::from(lower_bound_ms) + if lower_bound_inclusive { 0 } else { 1 };
        let upper_bound = i128::from(upper_bound_ms) - if upper_bound_inclusive { 0 } else { 1 };
        Self {
            function,
            buffers: HashMap::new(),
            timers: KeyedProcessTimers::default(),
            lower_bound,
            upper_bound,
            left_cleanup_offset: upper_bound.max(0),
            right_cleanup_offset: (-lower_bound).max(0),
            left_late_data_tag,
            right_late_data_tag,
            current_watermark: i64::MIN,
            has_watermark: false,
            record_index: 0,
            _output_type: PhantomData,
        }
    }
}

impl<K, T1, T2, U, F> IntervalJoinOperator<K, T1, T2, U, F>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: IntervalJoinFunction<T1, T2, U>,
{
    fn incremental_output(
        &self,
        events: Vec<RuntimeEvent>,
        side_outputs: HashMap<String, Vec<RuntimeEvent>>,
        late_records_dropped: usize,
    ) -> IncrementalOutput {
        IncrementalOutput {
            output: crate::graph::OperatorOutput {
                main: events,
                side_outputs,
                late_records_dropped,
            },
            current_processing_time: i64::MIN,
            next_processing_time_timer: None,
        }
    }

    fn cleanup_timer(timestamp: i64, offset: i128) -> i64 {
        (i128::from(timestamp) + offset).min(i128::from(i64::MAX)) as i64
    }

    fn timestamp_range(lower: i128, upper: i128) -> Option<(i64, i64)> {
        if lower > upper || upper < i128::from(i64::MIN) || lower > i128::from(i64::MAX) {
            return None;
        }
        Some((
            lower.max(i128::from(i64::MIN)) as i64,
            upper.min(i128::from(i64::MAX)) as i64,
        ))
    }

    fn expire_owner(&mut self, owner: &KeyedTimerOwner<K>) {
        let remove_owner = if let Some(buffers) = self.buffers.get_mut(owner) {
            buffers.left.retain(|timestamp, _| {
                i128::from(*timestamp) + self.left_cleanup_offset
                    > i128::from(self.current_watermark)
            });
            buffers.right.retain(|timestamp, _| {
                i128::from(*timestamp) + self.right_cleanup_offset
                    > i128::from(self.current_watermark)
            });
            buffers.left.is_empty() && buffers.right.is_empty()
        } else {
            false
        };
        if remove_owner {
            self.buffers.remove(owner);
        }
    }

    fn fire_due_timers(&mut self, due_through: i64) {
        while let Some((_timestamp, owners)) = self.timers.event_time.pop_due(due_through) {
            for (owner, ()) in owners {
                self.expire_owner(&owner);
            }
        }
    }

    fn process_left(
        &mut self,
        record: &RuntimeRecord,
        output: &mut Vec<RuntimeEvent>,
        side_outputs: &mut HashMap<String, Vec<RuntimeEvent>>,
        late_records_dropped: &mut usize,
    ) -> Result<(), BatchError> {
        let Some(timestamp) = record.timestamp else {
            return Err(BatchError {
                record_index: Some(self.record_index),
                message: "interval join requires timestamps on all records".to_owned(),
            });
        };
        let keyed = rich_input::<KeyedValue<K, T1>>(record, self.record_index)?;
        if timestamp < self.current_watermark {
            if let Some(tag_id) = &self.left_late_data_tag {
                side_outputs
                    .entry(tag_id.clone())
                    .or_default()
                    .push(RuntimeEvent::Record(RuntimeRecord::new(
                        Arc::clone(&keyed.value) as crate::graph::SharedValue,
                        Some(timestamp),
                    )));
            } else {
                *late_records_dropped += 1;
            }
            self.record_index += 1;
            return Ok(());
        }

        let owner = (keyed.subtask, keyed.key_group, keyed.key.clone());
        let mut pairs = Vec::new();
        if let Some((lower, upper)) = Self::timestamp_range(
            i128::from(timestamp) + self.lower_bound,
            i128::from(timestamp) + self.upper_bound,
        ) {
            let buffers = self.buffers.entry(owner.clone()).or_default();
            for (right_timestamp, values) in buffers.right.range(lower..=upper) {
                pairs.extend(values.iter().map(|right| IntervalJoinPair {
                    left: Arc::clone(&keyed.value),
                    right: Arc::clone(right),
                    left_timestamp: timestamp,
                    right_timestamp: *right_timestamp,
                }));
            }
        }
        self.buffers
            .entry(owner.clone())
            .or_default()
            .left
            .entry(timestamp)
            .or_default()
            .push(Arc::clone(&keyed.value));
        let cleanup_timestamp = Self::cleanup_timer(timestamp, self.left_cleanup_offset);
        let key_hash = self.timers.owner_hash(owner.0, owner.1, &owner.2);
        self.timers.event_time.register(
            cleanup_timestamp,
            owner.0,
            owner.1,
            &owner.2,
            key_hash,
            &self.timers.owner_hasher,
        );
        self.process_pairs(pairs, output, side_outputs)?;
        self.record_index += 1;
        Ok(())
    }

    fn process_right(
        &mut self,
        record: &RuntimeRecord,
        output: &mut Vec<RuntimeEvent>,
        side_outputs: &mut HashMap<String, Vec<RuntimeEvent>>,
        late_records_dropped: &mut usize,
    ) -> Result<(), BatchError> {
        let Some(timestamp) = record.timestamp else {
            return Err(BatchError {
                record_index: Some(self.record_index),
                message: "interval join requires timestamps on all records".to_owned(),
            });
        };
        let keyed = rich_input::<KeyedValue<K, T2>>(record, self.record_index)?;
        if timestamp < self.current_watermark {
            if let Some(tag_id) = &self.right_late_data_tag {
                side_outputs
                    .entry(tag_id.clone())
                    .or_default()
                    .push(RuntimeEvent::Record(RuntimeRecord::new(
                        Arc::clone(&keyed.value) as crate::graph::SharedValue,
                        Some(timestamp),
                    )));
            } else {
                *late_records_dropped += 1;
            }
            self.record_index += 1;
            return Ok(());
        }

        let owner = (keyed.subtask, keyed.key_group, keyed.key.clone());
        let mut pairs = Vec::new();
        if let Some((lower, upper)) = Self::timestamp_range(
            i128::from(timestamp) - self.upper_bound,
            i128::from(timestamp) - self.lower_bound,
        ) {
            let buffers = self.buffers.entry(owner.clone()).or_default();
            for (left_timestamp, values) in buffers.left.range(lower..=upper) {
                pairs.extend(values.iter().map(|left| IntervalJoinPair {
                    left: Arc::clone(left),
                    right: Arc::clone(&keyed.value),
                    left_timestamp: *left_timestamp,
                    right_timestamp: timestamp,
                }));
            }
        }
        self.buffers
            .entry(owner.clone())
            .or_default()
            .right
            .entry(timestamp)
            .or_default()
            .push(Arc::clone(&keyed.value));
        let cleanup_timestamp = Self::cleanup_timer(timestamp, self.right_cleanup_offset);
        let key_hash = self.timers.owner_hash(owner.0, owner.1, &owner.2);
        self.timers.event_time.register(
            cleanup_timestamp,
            owner.0,
            owner.1,
            &owner.2,
            key_hash,
            &self.timers.owner_hasher,
        );
        self.process_pairs(pairs, output, side_outputs)?;
        self.record_index += 1;
        Ok(())
    }

    fn process_pairs(
        &mut self,
        pairs: Vec<IntervalJoinPair<T1, T2>>,
        output: &mut Vec<RuntimeEvent>,
        side_outputs: &mut HashMap<String, Vec<RuntimeEvent>>,
    ) -> Result<(), BatchError> {
        for pair in pairs {
            let mut context = IntervalJoinContext {
                left_timestamp: pair.left_timestamp,
                right_timestamp: pair.right_timestamp,
                side_outputs,
            };
            let values = self
                .function
                .process_element(pair.left.as_ref(), pair.right.as_ref(), &mut context)
                .map_err(|message| BatchError {
                    record_index: Some(self.record_index),
                    message,
                })?;
            let timestamp = context.timestamp();
            output.extend(values.into_iter().map(|value| {
                RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), Some(timestamp)))
            }));
        }
        Ok(())
    }
}

impl<K, T1, T2, U, F> IncrementalOperator for IntervalJoinOperator<K, T1, T2, U, F>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: IntervalJoinFunction<T1, T2, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        let mut output = Vec::new();
        match event {
            RuntimeEvent::Watermark(watermark) => {
                self.current_watermark = self.current_watermark.max(watermark.timestamp());
                self.has_watermark = true;
                self.fire_due_timers(self.current_watermark);
                output.push(event.clone());
            }
            event => output.push(event.clone()),
        }
        Ok(self.incremental_output(output, HashMap::new(), 0))
    }

    fn process_input(
        &mut self,
        input_index: usize,
        event: &RuntimeEvent,
    ) -> Result<IncrementalOutput, BatchError> {
        let RuntimeEvent::Record(record) = event else {
            return self.process_event(event);
        };
        let mut output = Vec::new();
        let mut side_outputs = HashMap::new();
        let mut late_records_dropped = 0;
        match input_index {
            0 => self.process_left(
                record,
                &mut output,
                &mut side_outputs,
                &mut late_records_dropped,
            )?,
            1 => self.process_right(
                record,
                &mut output,
                &mut side_outputs,
                &mut late_records_dropped,
            )?,
            _ => {
                return Err(BatchError {
                    record_index: Some(self.record_index),
                    message: format!("interval join input index {input_index} is out of range"),
                });
            }
        }
        if self.has_watermark {
            self.fire_due_timers(self.current_watermark);
        }
        Ok(self.incremental_output(output, side_outputs, late_records_dropped))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(self.incremental_output(Vec::new(), HashMap::new(), 0))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(self.incremental_output(Vec::new(), HashMap::new(), 0))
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

// SPDX-License-Identifier: MIT OR Apache-2.0
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, KeyedProcessContext, KeyedProcessFunction,
    KeyedStateError, KeyedTimeDomain, ListStateDescriptor, MapStateDescriptor, OperatorStage,
    OutputTag, PollingSource, PollingSourcePoll, StreamElement, StreamNodeKind, StreamRecord,
    TumblingEventTimeWindows, ValueStateDescriptor, Watermark,
};

struct RunningCount {
    count: ValueStateDescriptor<i32>,
}

impl KeyedProcessFunction<char, (char, i32), (char, i32)> for RunningCount {
    fn process_element(
        &mut self,
        value: &(char, i32),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i32)>, String> {
        let key = *context.current_key();
        let previous = context
            .get_state(&self.count)
            .map_err(|error| error.to_string())?
            .value()
            .copied()
            .unwrap_or_default();
        let next = previous + value.1;
        context
            .get_state(&self.count)
            .map_err(|error| error.to_string())?
            .update(next);
        Ok(vec![(key, next)])
    }
}

fn running_count() -> RunningCount {
    RunningCount {
        count: ValueStateDescriptor::new("count").with_default_value(0),
    }
}

#[test]
fn value_state_is_independent_for_interleaved_keys() {
    let environment = ExecutionEnvironment::new();
    let keyed = environment
        .from_records([
            StreamRecord::with_timestamp(('a', 1), 10),
            StreamRecord::with_timestamp(('b', 3), 20),
            StreamRecord::with_timestamp(('a', 4), 30),
            StreamRecord::with_timestamp(('b', 2), 40),
            StreamRecord::with_timestamp(('a', 2), 50),
        ])
        .key_by(|(key, _)| *key);
    let processed_stream = keyed.process(running_count);
    let process_node = processed_stream.node_id();
    let processed = processed_stream.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(
        processed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('a', 1), 10),
            StreamRecord::with_timestamp(('b', 3), 20),
            StreamRecord::with_timestamp(('a', 5), 30),
            StreamRecord::with_timestamp(('b', 5), 40),
            StreamRecord::with_timestamp(('a', 7), 50),
        ]
    );
    assert_eq!(
        report.plan().graph().nodes()[2].kind(),
        StreamNodeKind::KeyedProcess
    );
    assert_eq!(report.metrics_for(process_node).unwrap().records_out(), 5);
}

struct ClearableState {
    count: ValueStateDescriptor<i32>,
}

impl KeyedProcessFunction<char, (char, i32), (char, i32)> for ClearableState {
    fn process_element(
        &mut self,
        value: &(char, i32),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i32)>, String> {
        let key = *context.current_key();
        let mut state = context
            .get_state(&self.count)
            .map_err(|error| error.to_string())?;
        if value.1 == 0 {
            state.clear();
        } else {
            let next = state.value().copied().unwrap_or_default() + value.1;
            state.update(next);
        }
        let current = state.value().copied().unwrap_or_default();
        Ok(vec![(key, current)])
    }
}

#[test]
fn clearing_value_state_restores_its_default_for_only_the_current_key() {
    let environment = ExecutionEnvironment::new();
    let processed = environment
        .from_collection([('a', 2), ('a', 3), ('b', 1), ('a', 0), ('a', 1), ('b', 2)])
        .key_by(|(key, _)| *key)
        .process(|| ClearableState {
            count: ValueStateDescriptor::new("count").with_default_value(10),
        })
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        processed.values().unwrap(),
        vec![
            ('a', 12),
            ('a', 15),
            ('b', 11),
            ('a', 10),
            ('a', 11),
            ('b', 13)
        ]
    );
}

enum ListChange {
    Read,
    Append(i32),
    AppendAll(Vec<i32>),
    Update(Vec<i32>),
    Clear,
}

struct ListHistory {
    state: ListStateDescriptor<i32>,
}

impl KeyedProcessFunction<char, (char, ListChange), (char, Option<Vec<i32>>)> for ListHistory {
    fn process_element(
        &mut self,
        value: &(char, ListChange),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, Option<Vec<i32>>)>, String> {
        let key = *context.current_key();
        let mut state = context
            .get_list_state(&self.state)
            .map_err(|error| error.to_string())?;
        match &value.1 {
            ListChange::Read => {}
            ListChange::Append(item) => state.add(*item),
            ListChange::AppendAll(items) => state.add_all(items.iter().copied()),
            ListChange::Update(items) => state.update(items.iter().copied()),
            ListChange::Clear => state.clear(),
        }
        Ok(vec![(key, state.get().map(<[i32]>::to_vec))])
    }
}

#[test]
fn list_state_is_per_key_and_matches_append_update_and_clear_semantics() {
    let environment = ExecutionEnvironment::new();
    let observed = environment
        .from_collection([
            ('a', ListChange::Read),
            ('a', ListChange::Append(1)),
            ('b', ListChange::Append(4)),
            ('a', ListChange::AppendAll(vec![2, 3])),
            ('a', ListChange::AppendAll(Vec::new())),
            ('a', ListChange::Update(vec![8, 9])),
            ('a', ListChange::Update(Vec::new())),
            ('b', ListChange::Clear),
        ])
        .key_by(|(key, _)| *key)
        .process(|| ListHistory {
            state: ListStateDescriptor::new("history"),
        })
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            ('a', None),
            ('a', Some(vec![1])),
            ('b', Some(vec![4])),
            ('a', Some(vec![1, 2, 3])),
            ('a', Some(vec![1, 2, 3])),
            ('a', Some(vec![8, 9])),
            ('a', None),
            ('b', None),
        ]
    );
}

enum MapChange {
    Read,
    Put(i32, i32),
    PutAll(Vec<(i32, i32)>),
    Remove(i32),
    Clear,
}

#[derive(Clone, Debug, PartialEq)]
struct MapSnapshot {
    value_for_one: Option<i32>,
    contains_one: bool,
    is_empty: bool,
    keys: Vec<i32>,
    values: Vec<i32>,
    entries: Vec<(i32, i32)>,
}

struct MapHistory {
    state: MapStateDescriptor<i32, i32>,
}

impl KeyedProcessFunction<char, (char, MapChange), (char, MapSnapshot)> for MapHistory {
    fn process_element(
        &mut self,
        value: &(char, MapChange),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, MapSnapshot)>, String> {
        let key = *context.current_key();
        let mut state = context
            .get_map_state(&self.state)
            .map_err(|error| error.to_string())?;
        match &value.1 {
            MapChange::Read => {}
            MapChange::Put(map_key, map_value) => state.put(*map_key, *map_value),
            MapChange::PutAll(entries) => state.put_all(entries.iter().copied()),
            MapChange::Remove(map_key) => state.remove(map_key),
            MapChange::Clear => state.clear(),
        }

        let value_for_one = state.get(&1).copied();
        let contains_one = state.contains(&1);
        let is_empty = state.is_empty();
        let mut keys = state.keys().copied().collect::<Vec<_>>();
        keys.sort_unstable();
        let mut values = state.values().copied().collect::<Vec<_>>();
        values.sort_unstable();
        let mut entries = state
            .entries()
            .map(|(key, value)| (*key, *value))
            .collect::<Vec<_>>();
        entries.sort_unstable();

        Ok(vec![(
            key,
            MapSnapshot {
                value_for_one,
                contains_one,
                is_empty,
                keys,
                values,
                entries,
            },
        )])
    }
}

fn map_snapshot(entries: &[(i32, i32)]) -> MapSnapshot {
    let mut keys = entries.iter().map(|(key, _)| *key).collect::<Vec<_>>();
    keys.sort_unstable();
    let mut values = entries.iter().map(|(_, value)| *value).collect::<Vec<_>>();
    values.sort_unstable();
    let mut entries = entries.to_vec();
    entries.sort_unstable();
    let value_for_one = entries
        .iter()
        .find_map(|(key, value)| (*key == 1).then_some(*value));
    MapSnapshot {
        value_for_one,
        contains_one: value_for_one.is_some(),
        is_empty: entries.is_empty(),
        keys,
        values,
        entries,
    }
}

#[test]
fn map_state_is_per_key_and_supports_flink_map_operations() {
    let environment = ExecutionEnvironment::new();
    let observed = environment
        .from_collection([
            ('a', MapChange::Read),
            ('a', MapChange::Put(1, 10)),
            ('b', MapChange::Put(1, 99)),
            ('a', MapChange::PutAll(vec![(2, 20), (1, 11)])),
            ('a', MapChange::Remove(1)),
            ('a', MapChange::PutAll(Vec::new())),
            ('a', MapChange::Remove(99)),
            ('a', MapChange::Clear),
            ('b', MapChange::Read),
        ])
        .key_by(|(key, _)| *key)
        .process(|| MapHistory {
            state: MapStateDescriptor::new("history"),
        })
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            ('a', map_snapshot(&[])),
            ('a', map_snapshot(&[(1, 10)])),
            ('b', map_snapshot(&[(1, 99)])),
            ('a', map_snapshot(&[(1, 11), (2, 20)])),
            ('a', map_snapshot(&[(2, 20)])),
            ('a', map_snapshot(&[(2, 20)])),
            ('a', map_snapshot(&[(2, 20)])),
            ('a', map_snapshot(&[])),
            ('b', map_snapshot(&[(1, 99)])),
        ]
    );
}

struct ExpandValues;

impl KeyedProcessFunction<char, (char, Vec<i32>), (Option<i64>, char, i32)> for ExpandValues {
    fn process_element(
        &mut self,
        value: &(char, Vec<i32>),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(Option<i64>, char, i32)>, String> {
        let timestamp = context.timestamp();
        let key = *context.current_key();
        Ok(value.1.iter().map(|item| (timestamp, key, *item)).collect())
    }
}

#[test]
fn keyed_process_can_emit_zero_or_many_values_and_preserves_timestamps() {
    let environment = ExecutionEnvironment::new();
    let processed = environment
        .from_records([
            StreamRecord::with_timestamp(('a', vec![1, 2]), 30),
            StreamRecord::new(('b', Vec::new())),
            StreamRecord::new(('c', vec![3])),
        ])
        .key_by(|(key, _)| *key)
        .process(|| ExpandValues)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        processed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((Some(30), 'a', 1), 30),
            StreamRecord::with_timestamp((Some(30), 'a', 2), 30),
            StreamRecord::new((None, 'c', 3)),
        ]
    );
}

struct PassThrough;

impl KeyedProcessFunction<char, (char, i32), (char, i32)> for PassThrough {
    fn process_element(
        &mut self,
        value: &(char, i32),
        _context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i32)>, String> {
        Ok(vec![*value])
    }
}

#[test]
fn keyed_process_forwards_watermarks_to_later_operators() {
    let environment = ExecutionEnvironment::new();
    let processed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('x', 1), 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(('x', 2), 2)),
        ])
        .key_by(|(key, _)| *key)
        .process(|| PassThrough)
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        processed.values().unwrap(),
        vec![StreamRecord::with_timestamp(('x', 1), 9)]
    );
}

struct MismatchedStateTypes {
    number: ValueStateDescriptor<i32>,
    text: ValueStateDescriptor<String>,
}

impl KeyedProcessFunction<char, (char, bool), ()> for MismatchedStateTypes {
    fn process_element(
        &mut self,
        value: &(char, bool),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<()>, String> {
        if value.1 {
            context
                .get_state(&self.number)
                .map_err(|error| error.to_string())?
                .update(1);
            Ok(Vec::new())
        } else {
            context
                .get_state(&self.text)
                .map_err(|error| error.to_string())?;
            Ok(Vec::new())
        }
    }
}

#[test]
fn reusing_a_state_name_with_another_type_fails_at_the_current_record() {
    let environment = ExecutionEnvironment::new();
    let processed = environment
        .from_collection([('x', true), ('y', false)])
        .key_by(|(key, _)| *key)
        .process(|| MismatchedStateTypes {
            number: ValueStateDescriptor::new("shared"),
            text: ValueStateDescriptor::new("shared"),
        });
    let node_id = processed.node_id();
    processed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if failed_node == node_id && message.contains("shared") && message.contains("different state type")
    ));
}

struct MismatchedStateFamilies {
    value: ValueStateDescriptor<i32>,
    list: ListStateDescriptor<i32>,
    map: MapStateDescriptor<i32, i32>,
}

impl KeyedProcessFunction<char, (char, u8), ()> for MismatchedStateFamilies {
    fn process_element(
        &mut self,
        value: &(char, u8),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<()>, String> {
        match value.1 {
            0 => context
                .get_state(&self.value)
                .map_err(|error| error.to_string())?
                .update(1),
            1 => context
                .get_list_state(&self.list)
                .map_err(|error| error.to_string())?
                .add(1),
            _ => context
                .get_map_state(&self.map)
                .map_err(|error| error.to_string())?
                .put(1, 1),
        }
        Ok(Vec::new())
    }
}

#[test]
fn a_state_name_cannot_change_state_family_between_keys() {
    for records in [
        [('x', 0), ('y', 1)],
        [('x', 0), ('y', 2)],
        [('x', 1), ('y', 2)],
    ] {
        let environment = ExecutionEnvironment::new();
        let processed = environment
            .from_collection(records)
            .key_by(|(key, _)| *key)
            .process(|| MismatchedStateFamilies {
                value: ValueStateDescriptor::new("shared"),
                list: ListStateDescriptor::new("shared"),
                map: MapStateDescriptor::new("shared"),
            });
        let node_id = processed.node_id();
        processed.collect();

        assert!(matches!(
            environment.execute(),
            Err(ExecutionError::OperatorFailed {
                node_id: failed_node,
                stage: OperatorStage::Process,
                record_index: Some(1),
                message,
                ..
            }) if failed_node == node_id && message.contains("shared")
        ));
    }
}

struct MismatchedMapTypes {
    integer_key: MapStateDescriptor<i32, i32>,
    text_key: MapStateDescriptor<String, i32>,
}

impl KeyedProcessFunction<char, (char, bool), ()> for MismatchedMapTypes {
    fn process_element(
        &mut self,
        value: &(char, bool),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<()>, String> {
        if value.1 {
            context
                .get_map_state(&self.integer_key)
                .map_err(|error| error.to_string())?
                .put(1, 1);
        } else {
            context
                .get_map_state(&self.text_key)
                .map_err(|error| error.to_string())?
                .put(String::from("one"), 1);
        }
        Ok(Vec::new())
    }
}

#[test]
fn a_map_state_name_cannot_change_inner_key_type_between_keys() {
    let environment = ExecutionEnvironment::new();
    let processed = environment
        .from_collection([('x', true), ('y', false)])
        .key_by(|(key, _)| *key)
        .process(|| MismatchedMapTypes {
            integer_key: MapStateDescriptor::new("shared"),
            text_key: MapStateDescriptor::new("shared"),
        });
    let node_id = processed.node_id();
    processed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if failed_node == node_id && message.contains("shared")
    ));
}

#[test]
fn keyed_process_state_starts_fresh_for_each_execution() {
    let environment = ExecutionEnvironment::new();
    let processed = environment
        .from_collection([('x', 2), ('x', 3)])
        .key_by(|(key, _)| *key)
        .process(running_count)
        .collect();

    environment.execute().unwrap();
    assert_eq!(processed.values().unwrap(), vec![('x', 2), ('x', 5)]);
    environment.execute().unwrap();
    assert_eq!(processed.values().unwrap(), vec![('x', 2), ('x', 5)]);
}

struct TwoRecordPollingSource {
    next: usize,
}

impl PollingSource<(char, i32)> for TwoRecordPollingSource {
    fn poll_next(
        &mut self,
        _max_wait: Option<Duration>,
    ) -> Result<PollingSourcePoll<(char, i32)>, String> {
        let event = match self.next {
            0 => Some(('x', 2)),
            1 => Some(('x', 3)),
            _ => None,
        };
        self.next += usize::from(event.is_some());
        Ok(event.map_or(PollingSourcePoll::Finished, |value| {
            PollingSourcePoll::Event(StreamElement::Record(StreamRecord::new(value)))
        }))
    }
}

#[test]
fn keyed_process_runs_with_a_polling_source() {
    let environment = ExecutionEnvironment::new();
    let processed = environment
        .from_polling_source(|| TwoRecordPollingSource { next: 0 })
        .key_by(|(key, _)| *key)
        .process(running_count)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        processed.values().unwrap(),
        vec![StreamRecord::new(('x', 2)), StreamRecord::new(('x', 5))]
    );
}

struct LifecycleProcess {
    lifecycle: Arc<Mutex<Vec<&'static str>>>,
}

impl KeyedProcessFunction<char, (char, i32), (char, i32)> for LifecycleProcess {
    fn open(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("open");
        Ok(())
    }

    fn process_element(
        &mut self,
        value: &(char, i32),
        _context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i32)>, String> {
        self.lifecycle.lock().unwrap().push("process");
        if value.1 == 2 {
            Err("process failed".to_owned())
        } else {
            Ok(vec![*value])
        }
    }

    fn close(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("close");
        Ok(())
    }
}

#[test]
fn keyed_process_closes_after_a_record_callback_fails() {
    let environment = ExecutionEnvironment::new();
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let function_lifecycle = Arc::clone(&lifecycle);
    environment
        .from_collection([('x', 1), ('x', 2)])
        .key_by(|(key, _)| *key)
        .process(move || LifecycleProcess {
            lifecycle: Arc::clone(&function_lifecycle),
        })
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message == "process failed"
    ));
    assert_eq!(
        *lifecycle.lock().unwrap(),
        vec!["open", "process", "process", "close"]
    );
}

struct NoDefaultState;

impl KeyedProcessFunction<char, (char, i32), bool> for NoDefaultState {
    fn process_element(
        &mut self,
        value: &(char, i32),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<bool>, String> {
        let descriptor = ValueStateDescriptor::<i32>::new("optional");
        let mut state = context
            .get_state(&descriptor)
            .map_err(|error| error.to_string())?;
        let was_empty = state.value().is_none();
        state.update(value.1);
        Ok(vec![was_empty])
    }
}

#[test]
fn value_state_without_a_default_starts_empty_for_each_key() {
    let environment = ExecutionEnvironment::new();
    let observed = environment
        .from_collection([('a', 1), ('a', 2), ('b', 3)])
        .key_by(|(key, _)| *key)
        .process(|| NoDefaultState)
        .collect();

    environment.execute().unwrap();

    assert_eq!(observed.values().unwrap(), vec![true, false, true]);
}

#[test]
fn state_type_errors_are_specific_and_have_a_stable_message() {
    assert_eq!(
        KeyedStateError::TypeMismatch {
            name: "counter".to_owned(),
        }
        .to_string(),
        "keyed state \"counter\" was accessed with a different state type"
    );
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct TimerObservation {
    key: char,
    timestamp: i64,
    domain: KeyedTimeDomain,
    current_watermark: i64,
    current_processing_time: i64,
    state_count: i32,
}

struct EventTimerProbe {
    count: ValueStateDescriptor<i32>,
}

impl KeyedProcessFunction<char, (char, i64), TimerObservation> for EventTimerProbe {
    fn process_element(
        &mut self,
        value: &(char, i64),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<TimerObservation>, String> {
        {
            let mut state = context
                .get_state(&self.count)
                .map_err(|error| error.to_string())?;
            state.update(state.value().copied().unwrap_or_default() + 1);
        }

        let timers = context.timer_service();
        timers.register_event_time_timer(value.1);
        timers.register_event_time_timer(value.1);
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<TimerObservation>, String> {
        let state_count = context
            .get_state(&self.count)
            .map_err(|error| error.to_string())?
            .value()
            .copied()
            .unwrap_or_default();
        let key = *context.current_key();
        let domain = context.time_domain().expect("timer callback has a domain");
        let (current_watermark, current_processing_time) = {
            let timers = context.timer_service();
            (timers.current_watermark(), timers.current_processing_time())
        };
        assert_eq!(context.timestamp(), Some(timestamp));

        Ok(vec![TimerObservation {
            key,
            timestamp,
            domain,
            current_watermark,
            current_processing_time,
            state_count,
        }])
    }
}

struct CloneCountingKey {
    value: String,
    clone_count: Arc<AtomicUsize>,
}

impl CloneCountingKey {
    fn new(value: &str, clone_count: Arc<AtomicUsize>) -> Self {
        Self {
            value: value.to_owned(),
            clone_count,
        }
    }
}

impl Clone for CloneCountingKey {
    fn clone(&self) -> Self {
        self.clone_count.fetch_add(1, Ordering::SeqCst);
        Self {
            value: self.value.clone(),
            clone_count: Arc::clone(&self.clone_count),
        }
    }
}

impl PartialEq for CloneCountingKey {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl Eq for CloneCountingKey {}

impl Hash for CloneCountingKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        0_u8.hash(state);
    }
}

#[derive(Clone)]
struct HashCountingKey {
    value: u8,
    hash_count: Arc<AtomicUsize>,
}

impl PartialEq for HashCountingKey {
    fn eq(&self, other: &Self) -> bool {
        self.value == other.value
    }
}

impl Eq for HashCountingKey {}

impl Hash for HashCountingKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.hash_count.fetch_add(1, Ordering::SeqCst);
        self.value.hash(state);
    }
}

struct RepeatedTimerHashProbe;

impl KeyedProcessFunction<HashCountingKey, (HashCountingKey, usize), ()>
    for RepeatedTimerHashProbe
{
    fn process_element(
        &mut self,
        value: &(HashCountingKey, usize),
        context: &mut KeyedProcessContext<'_, HashCountingKey>,
    ) -> Result<Vec<()>, String> {
        value.0.hash_count.store(0, Ordering::SeqCst);
        for timestamp in 0..value.1 {
            context
                .timer_service()
                .register_event_time_timer(timestamp as i64);
        }
        assert_eq!(value.0.hash_count.load(Ordering::SeqCst), 1);
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        _timestamp: i64,
        _context: &mut KeyedProcessContext<'_, HashCountingKey>,
    ) -> Result<Vec<()>, String> {
        Ok(Vec::new())
    }
}

#[test]
fn keyed_timer_service_hashes_the_key_once_for_many_registrations() {
    let hash_count = Arc::new(AtomicUsize::new(0));
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([(
            HashCountingKey {
                value: 1,
                hash_count: Arc::clone(&hash_count),
            },
            64,
        )])
        .key_by(|(key, _)| HashCountingKey {
            value: key.value,
            hash_count: Arc::clone(&key.hash_count),
        })
        .process(|| RepeatedTimerHashProbe)
        .collect();

    environment.execute().unwrap();
}

struct DuplicateTimersInBothDomains;

impl KeyedProcessFunction<CloneCountingKey, (CloneCountingKey, i64), KeyedTimeDomain>
    for DuplicateTimersInBothDomains
{
    fn process_element(
        &mut self,
        value: &(CloneCountingKey, i64),
        context: &mut KeyedProcessContext<'_, CloneCountingKey>,
    ) -> Result<Vec<KeyedTimeDomain>, String> {
        for _ in 0..2 {
            context.timer_service().register_event_time_timer(value.1);
            context
                .timer_service()
                .register_processing_time_timer(value.1);
        }
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, CloneCountingKey>,
    ) -> Result<Vec<KeyedTimeDomain>, String> {
        assert_eq!(context.timestamp(), Some(timestamp));
        Ok(vec![
            context.time_domain().expect("timer callback has a domain"),
        ])
    }
}

#[test]
fn duplicate_keyed_timers_clone_the_key_only_when_first_registered_per_domain() {
    let clone_count = Arc::new(AtomicUsize::new(0));
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 10);
    let observed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::new((
                CloneCountingKey::new("same-key", Arc::clone(&clone_count)),
                10,
            ))),
            StreamElement::Record(StreamRecord::new((
                CloneCountingKey::new("other-key", Arc::clone(&clone_count)),
                10,
            ))),
            StreamElement::Watermark(Watermark::new(10)),
        ])
        .key_by(|(key, _)| key.clone())
        .process(|| DuplicateTimersInBothDomains)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::new(KeyedTimeDomain::ProcessingTime),
            StreamRecord::new(KeyedTimeDomain::ProcessingTime),
            StreamRecord::with_timestamp(KeyedTimeDomain::EventTime, 10),
            StreamRecord::with_timestamp(KeyedTimeDomain::EventTime, 10),
        ]
    );
    assert_eq!(clone_count.load(Ordering::SeqCst), 8);
}

struct KeyedProcessStateCloneProbe;

impl KeyedProcessFunction<CloneCountingKey, (CloneCountingKey, usize), ()>
    for KeyedProcessStateCloneProbe
{
    fn process_element(
        &mut self,
        _value: &(CloneCountingKey, usize),
        _context: &mut KeyedProcessContext<'_, CloneCountingKey>,
    ) -> Result<Vec<()>, String> {
        Ok(Vec::new())
    }
}

#[test]
fn keyed_process_clones_a_state_key_only_when_the_key_is_first_seen() {
    let clone_count = Arc::new(AtomicUsize::new(0));
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection((0..8).map(|index| {
            (
                CloneCountingKey::new("repeated-key", Arc::clone(&clone_count)),
                index,
            )
        }))
        .key_by(|(key, _)| key.clone())
        .process(|| KeyedProcessStateCloneProbe)
        .collect();

    environment.execute().unwrap();

    // Each key_by call clones once; the process state map clones only its first key.
    assert_eq!(clone_count.load(Ordering::SeqCst), 9);
}

#[test]
fn event_time_timers_are_deduplicated_per_key_and_fire_at_the_watermark() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 100);
    let observed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 10), 1)),
            StreamElement::Record(StreamRecord::with_timestamp(('a', 10), 2)),
            StreamElement::Record(StreamRecord::with_timestamp(('b', 10), 3)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Watermark(Watermark::new(10)),
            // Registering a timer behind the current watermark fires it after
            // this record's callback completes.
            StreamElement::Record(StreamRecord::new(('c', 5))),
        ])
        .key_by(|(key, _)| *key)
        .process(|| EventTimerProbe {
            count: ValueStateDescriptor::new("count").with_default_value(0),
        })
        .collect_records();

    environment.execute().unwrap();

    let mut records = observed
        .values()
        .unwrap()
        .into_iter()
        .map(|record| (record.timestamp(), record.into_value()))
        .collect::<Vec<_>>();
    records.sort_by_key(|(_, observation)| observation.key);
    assert_eq!(
        records,
        vec![
            (
                Some(10),
                TimerObservation {
                    key: 'a',
                    timestamp: 10,
                    domain: KeyedTimeDomain::EventTime,
                    current_watermark: 10,
                    current_processing_time: 100,
                    state_count: 2,
                },
            ),
            (
                Some(10),
                TimerObservation {
                    key: 'b',
                    timestamp: 10,
                    domain: KeyedTimeDomain::EventTime,
                    current_watermark: 10,
                    current_processing_time: 100,
                    state_count: 1,
                },
            ),
            (
                Some(5),
                TimerObservation {
                    key: 'c',
                    timestamp: 5,
                    domain: KeyedTimeDomain::EventTime,
                    current_watermark: 10,
                    current_processing_time: 100,
                    state_count: 1,
                },
            ),
        ]
    );
}

#[test]
fn event_time_timers_with_distinct_deadlines_fire_in_timestamp_order() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 100);
    let observed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::new(('a', 30))),
            StreamElement::Record(StreamRecord::new(('a', 10))),
            StreamElement::Record(StreamRecord::new(('a', 20))),
            StreamElement::Watermark(Watermark::new(30)),
        ])
        .key_by(|(key, _)| *key)
        .process(|| EventTimerProbe {
            count: ValueStateDescriptor::new("count").with_default_value(0),
        })
        .collect_records();

    environment.execute().unwrap();

    let timestamps = observed
        .values()
        .unwrap()
        .into_iter()
        .map(|record| record.timestamp())
        .collect::<Vec<_>>();
    assert_eq!(timestamps, vec![Some(10), Some(20), Some(30)]);
}

struct EventTimerDelete;

impl KeyedProcessFunction<char, (char, bool), (char, i64)> for EventTimerDelete {
    fn process_element(
        &mut self,
        value: &(char, bool),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i64)>, String> {
        let timers = context.timer_service();
        if value.1 {
            timers.register_event_time_timer(10);
            timers.register_event_time_timer(10);
        } else {
            timers.delete_event_time_timer(10);
        }
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i64)>, String> {
        Ok(vec![(*context.current_key(), timestamp)])
    }
}

#[test]
fn deleting_an_event_time_timer_only_cancels_the_current_keys_timer() {
    let environment = ExecutionEnvironment::new();
    let observed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::new(('a', true))),
            StreamElement::Record(StreamRecord::new(('b', true))),
            StreamElement::Record(StreamRecord::new(('a', false))),
            // Registering the remaining owner again must stay deduplicated after deletion.
            StreamElement::Record(StreamRecord::new(('b', true))),
            StreamElement::Watermark(Watermark::new(10)),
        ])
        .key_by(|(key, _)| *key)
        .process(|| EventTimerDelete)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![StreamRecord::with_timestamp(('b', 10), 10)]
    );
}

#[test]
fn deleting_a_single_owner_event_time_timer_removes_its_deadline() {
    let environment = ExecutionEnvironment::new();
    let observed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::new(('a', true))),
            StreamElement::Record(StreamRecord::new(('a', false))),
            StreamElement::Watermark(Watermark::new(10)),
        ])
        .key_by(|(key, _)| *key)
        .process(|| EventTimerDelete)
        .collect_records();

    environment.execute().unwrap();

    assert!(observed.values().unwrap().is_empty());
}

struct ProcessingTimerProbe {
    rearm_once: bool,
}

impl KeyedProcessFunction<char, (char, i64), TimerObservation> for ProcessingTimerProbe {
    fn process_element(
        &mut self,
        value: &(char, i64),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<TimerObservation>, String> {
        let timestamp = context.timer_service().current_processing_time() + value.1;
        context
            .timer_service()
            .register_processing_time_timer(timestamp);
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<TimerObservation>, String> {
        let key = *context.current_key();
        let domain = context.time_domain().expect("timer callback has a domain");
        let (current_watermark, current_processing_time) = {
            let timers = context.timer_service();
            (timers.current_watermark(), timers.current_processing_time())
        };
        if self.rearm_once && timestamp == 10 {
            context
                .timer_service()
                .register_processing_time_timer(timestamp + 10);
        }
        Ok(vec![TimerObservation {
            key,
            timestamp,
            domain,
            current_watermark,
            current_processing_time,
            state_count: 0,
        }])
    }
}

#[test]
fn processing_time_timers_rearm_and_leave_output_timestamps_unset() {
    let clock = Arc::new(AtomicI64::new(0));
    let clock_calls = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock_calls.fetch_add(10, Ordering::SeqCst)
    });
    let observed = environment
        .from_collection([('x', 10)])
        .key_by(|(key, _)| *key)
        .process(|| ProcessingTimerProbe { rearm_once: true })
        .collect_records();

    environment.execute().unwrap();

    let records = observed.values().unwrap();
    assert_eq!(
        records,
        vec![
            StreamRecord::new(TimerObservation {
                key: 'x',
                timestamp: 10,
                domain: KeyedTimeDomain::ProcessingTime,
                current_watermark: i64::MIN,
                current_processing_time: 10,
                state_count: 0,
            },),
            StreamRecord::new(TimerObservation {
                key: 'x',
                timestamp: 20,
                domain: KeyedTimeDomain::ProcessingTime,
                current_watermark: i64::MAX,
                current_processing_time: 20,
                state_count: 0,
            },),
        ]
    );
}

#[test]
fn processing_time_timers_registered_at_the_current_time_fire_after_the_record() {
    let environment = ExecutionEnvironment::with_processing_time_provider(|| 0);
    let observed = environment
        .from_collection([('x', 0)])
        .key_by(|(key, _)| *key)
        .process(|| ProcessingTimerProbe { rearm_once: false })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![StreamRecord::new(TimerObservation {
            key: 'x',
            timestamp: 0,
            domain: KeyedTimeDomain::ProcessingTime,
            current_watermark: i64::MIN,
            current_processing_time: 0,
            state_count: 0,
        },)]
    );
}

#[derive(Clone, Copy)]
enum ProcessingTimerAction {
    Register,
    Delete,
    AdvanceClock,
}

struct ProcessingTimerDelete {
    clock: Arc<AtomicI64>,
}

impl KeyedProcessFunction<char, (char, ProcessingTimerAction), (char, i64)>
    for ProcessingTimerDelete
{
    fn process_element(
        &mut self,
        value: &(char, ProcessingTimerAction),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i64)>, String> {
        match value.1 {
            ProcessingTimerAction::Register => {
                context.timer_service().register_processing_time_timer(5)
            }
            ProcessingTimerAction::Delete => {
                context.timer_service().delete_processing_time_timer(5)
            }
            ProcessingTimerAction::AdvanceClock => self.clock.store(5, Ordering::SeqCst),
        }
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i64)>, String> {
        Ok(vec![(*context.current_key(), timestamp)])
    }
}

#[test]
fn deleting_a_processing_time_timer_only_cancels_the_current_keys_timer() {
    let clock = Arc::new(AtomicI64::new(0));
    let clock_now = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock_now.load(Ordering::SeqCst)
    });
    let function_clock = Arc::clone(&clock);
    let observed = environment
        .from_collection([
            ('a', ProcessingTimerAction::Register),
            ('b', ProcessingTimerAction::Register),
            ('a', ProcessingTimerAction::Delete),
            ('b', ProcessingTimerAction::AdvanceClock),
        ])
        .key_by(|(key, _)| *key)
        .process(move || ProcessingTimerDelete {
            clock: Arc::clone(&function_clock),
        })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![StreamRecord::new(('b', 5))]
    );
}

struct TimerPollingSource {
    clock: Arc<AtomicI64>,
    next: usize,
}

impl PollingSource<(char, i64)> for TimerPollingSource {
    fn poll_next(
        &mut self,
        _max_wait: Option<Duration>,
    ) -> Result<PollingSourcePoll<(char, i64)>, String> {
        let poll = match self.next {
            0 => PollingSourcePoll::Event(StreamElement::Record(StreamRecord::new(('x', 10)))),
            1 => {
                self.clock.store(10, Ordering::SeqCst);
                PollingSourcePoll::Pending
            }
            _ => PollingSourcePoll::Finished,
        };
        self.next += 1;
        Ok(poll)
    }
}

#[test]
fn processing_time_timers_fire_during_polling_source_waits() {
    let clock = Arc::new(AtomicI64::new(0));
    let clock_now = Arc::clone(&clock);
    let environment = ExecutionEnvironment::with_processing_time_provider(move || {
        clock_now.load(Ordering::SeqCst)
    });
    let source_clock = Arc::clone(&clock);
    let observed = environment
        .from_polling_source(move || TimerPollingSource {
            clock: Arc::clone(&source_clock),
            next: 0,
        })
        .key_by(|(key, _)| *key)
        .process(|| ProcessingTimerProbe { rearm_once: false })
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        observed.values().unwrap(),
        vec![StreamRecord::new(TimerObservation {
            key: 'x',
            timestamp: 10,
            domain: KeyedTimeDomain::ProcessingTime,
            current_watermark: i64::MIN,
            current_processing_time: 10,
            state_count: 0,
        },)]
    );
}

struct ReRegisterEventTimer {
    remaining_rearms: usize,
}

impl KeyedProcessFunction<char, (char, i64), (char, i64)> for ReRegisterEventTimer {
    fn process_element(
        &mut self,
        value: &(char, i64),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i64)>, String> {
        context.timer_service().register_event_time_timer(value.1);
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i64)>, String> {
        if self.remaining_rearms > 0 {
            self.remaining_rearms -= 1;
            context.timer_service().register_event_time_timer(timestamp);
        }
        Ok(vec![(*context.current_key(), timestamp)])
    }
}

#[test]
fn event_time_timers_can_rearm_the_same_deadline_a_finite_number_of_times() {
    let environment = ExecutionEnvironment::new();
    let processed = environment
        .from_collection([('x', 0)])
        .key_by(|(key, _)| *key)
        .process(|| ReRegisterEventTimer {
            remaining_rearms: 2,
        });
    let node_id = processed.node_id();
    let observed = processed.collect_records();

    let report = environment.execute().unwrap();

    assert_eq!(report.metrics_for(node_id).unwrap().records_out(), 3);
    assert_eq!(
        observed.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(('x', 0), 0),
            StreamRecord::with_timestamp(('x', 0), 0),
            StreamRecord::with_timestamp(('x', 0), 0),
        ]
    );
}

struct TimerFailureLifecycle {
    lifecycle: Arc<Mutex<Vec<&'static str>>>,
}

impl KeyedProcessFunction<char, (char, i64), ()> for TimerFailureLifecycle {
    fn open(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("open");
        Ok(())
    }

    fn process_element(
        &mut self,
        value: &(char, i64),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<()>, String> {
        self.lifecycle.lock().unwrap().push("process");
        context.timer_service().register_event_time_timer(value.1);
        Ok(Vec::new())
    }

    fn on_timer(
        &mut self,
        _timestamp: i64,
        _context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<()>, String> {
        self.lifecycle.lock().unwrap().push("timer");
        Err("timer failed".to_owned())
    }

    fn close(&mut self) -> Result<(), String> {
        self.lifecycle.lock().unwrap().push("close");
        Ok(())
    }
}

#[test]
fn keyed_process_closes_after_a_timer_callback_fails() {
    let environment = ExecutionEnvironment::new();
    let lifecycle = Arc::new(Mutex::new(Vec::new()));
    let function_lifecycle = Arc::clone(&lifecycle);
    let processed = environment
        .from_collection([('x', 0)])
        .key_by(|(key, _)| *key)
        .process(move || TimerFailureLifecycle {
            lifecycle: Arc::clone(&function_lifecycle),
        });
    let node_id = processed.node_id();
    processed.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Process,
            record_index: None,
            message,
            ..
        }) if failed_node == node_id && message == "timer failed"
    ));
    assert_eq!(
        *lifecycle.lock().unwrap(),
        vec!["open", "process", "timer", "close"]
    );
}

struct ProcessSideOutputs {
    record_tag: OutputTag<String>,
    timer_tag: OutputTag<i64>,
}

impl KeyedProcessFunction<char, (char, i64), (char, i64)> for ProcessSideOutputs {
    fn process_element(
        &mut self,
        value: &(char, i64),
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i64)>, String> {
        context.output(&self.record_tag, format!("{}:{}", value.0, value.1));
        context.timer_service().register_event_time_timer(value.1);
        Ok(if value.1 == 10 {
            vec![*value]
        } else {
            Vec::new()
        })
    }

    fn on_timer(
        &mut self,
        timestamp: i64,
        context: &mut KeyedProcessContext<'_, char>,
    ) -> Result<Vec<(char, i64)>, String> {
        context.output(&self.timer_tag, timestamp + 100);
        Ok(Vec::new())
    }
}

#[test]
fn keyed_process_emits_typed_side_outputs_from_records_and_timers() {
    let environment = ExecutionEnvironment::new();
    let record_tag = OutputTag::<String>::new("record-side");
    let timer_tag = OutputTag::<i64>::new("timer-side");
    let function_record_tag = record_tag.clone();
    let function_timer_tag = timer_tag.clone();
    let processed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(('a', 10), 7)),
            StreamElement::Record(StreamRecord::with_timestamp(('b', 5), 8)),
            StreamElement::Watermark(Watermark::new(10)),
        ])
        .key_by(|(key, _)| *key)
        .process(move || ProcessSideOutputs {
            record_tag: function_record_tag.clone(),
            timer_tag: function_timer_tag.clone(),
        });
    let records = processed.get_side_output(&record_tag).collect_records();
    let timers = processed.get_side_output(&timer_tag).collect_records();
    let main = processed.collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main.values().unwrap(),
        vec![StreamRecord::with_timestamp(('a', 10), 7)]
    );
    assert_eq!(
        records.values().unwrap(),
        vec![
            StreamRecord::with_timestamp("a:10".to_owned(), 7),
            StreamRecord::with_timestamp("b:5".to_owned(), 8),
        ]
    );
    assert_eq!(
        timers.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(105, 5),
            StreamRecord::with_timestamp(110, 10),
        ]
    );
}

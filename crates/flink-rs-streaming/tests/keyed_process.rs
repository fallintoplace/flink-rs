// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, KeyedProcessContext, KeyedProcessFunction,
    KeyedStateError, ListStateDescriptor, MapStateDescriptor, OperatorStage, PollingSource,
    PollingSourcePoll, StreamElement, StreamNodeKind, StreamRecord, TumblingEventTimeWindows,
    ValueStateDescriptor, Watermark,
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

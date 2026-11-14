// SPDX-License-Identifier: MIT OR Apache-2.0
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use flink_rs_core::{StreamElement, Watermark};
use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, KeyGroupPartitioning, OperatorStage, OutputTag,
    RichFilterFunction, RichFlatMapFunction, RichMapFunction, RichReduceFunction, StreamRecord,
    TaskEdgeConfigurationError, TumblingEventTimeWindows, ValueSerializer,
};

#[derive(Clone, Copy)]
struct I32Serializer;

impl ValueSerializer<i32> for I32Serializer {
    type Error = String;

    fn serialize(&self, value: &i32, output: &mut Vec<u8>) -> Result<(), Self::Error> {
        output.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn deserialize(&self, bytes: &[u8]) -> Result<i32, Self::Error> {
        let bytes: [u8; 4] = bytes
            .try_into()
            .map_err(|_| "expected four bytes".to_owned())?;
        Ok(i32::from_le_bytes(bytes))
    }
}

struct RejectSevenKeySerializer;

impl ValueSerializer<i32> for RejectSevenKeySerializer {
    type Error = &'static str;

    fn serialize(&self, value: &i32, output: &mut Vec<u8>) -> Result<(), Self::Error> {
        if *value == 7 {
            return Err("seven is not a serializable key");
        }
        output.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn deserialize(&self, bytes: &[u8]) -> Result<i32, Self::Error> {
        let bytes: [u8; 4] = bytes.try_into().map_err(|_| "expected four bytes")?;
        Ok(i32::from_le_bytes(bytes))
    }
}

#[derive(Clone, Copy)]
struct PairSerializer;

impl ValueSerializer<(i32, i32)> for PairSerializer {
    type Error = String;

    fn serialize(&self, value: &(i32, i32), output: &mut Vec<u8>) -> Result<(), Self::Error> {
        output.extend_from_slice(&value.0.to_le_bytes());
        output.extend_from_slice(&value.1.to_le_bytes());
        Ok(())
    }

    fn deserialize(&self, bytes: &[u8]) -> Result<(i32, i32), Self::Error> {
        let bytes: [u8; 8] = bytes
            .try_into()
            .map_err(|_| "expected eight bytes".to_owned())?;
        Ok((
            i32::from_le_bytes(bytes[0..4].try_into().expect("four byte slice")),
            i32::from_le_bytes(bytes[4..8].try_into().expect("four byte slice")),
        ))
    }
}

struct RejectSevenSerializer;

impl ValueSerializer<(i32, i32)> for RejectSevenSerializer {
    type Error = &'static str;

    fn serialize(&self, value: &(i32, i32), output: &mut Vec<u8>) -> Result<(), Self::Error> {
        if value.1 == 7 {
            return Err("seven is not serializable");
        }
        PairSerializer
            .serialize(value, output)
            .map_err(|_| "pair serialization failed")
    }

    fn deserialize(&self, bytes: &[u8]) -> Result<(i32, i32), Self::Error> {
        PairSerializer
            .deserialize(bytes)
            .map_err(|_| "pair deserialization failed")
    }
}

struct RejectDecodeSerializer;

impl ValueSerializer<(i32, i32)> for RejectDecodeSerializer {
    type Error = &'static str;

    fn serialize(&self, value: &(i32, i32), output: &mut Vec<u8>) -> Result<(), Self::Error> {
        PairSerializer
            .serialize(value, output)
            .map_err(|_| "pair serialization failed")
    }

    fn deserialize(&self, _bytes: &[u8]) -> Result<(i32, i32), Self::Error> {
        Err("decode rejected")
    }
}

fn key_for_subtask(partitioning: KeyGroupPartitioning, subtask: usize) -> i32 {
    (0..10_000)
        .find(|key| partitioning.subtask_for_hash(*key) == subtask)
        .unwrap()
}

struct TaskEdgeRichReducer {
    id: usize,
    reductions: usize,
    events: Arc<Mutex<Vec<String>>>,
    fail_open: bool,
    panic_open: bool,
    fail_close: bool,
    panic_close: bool,
}

impl RichReduceFunction<(i32, i32)> for TaskEdgeRichReducer {
    fn open(&mut self) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("open:{}", self.id));
        if self.panic_open {
            panic!("open panic {}", self.id);
        }
        if self.fail_open {
            return Err(format!("open error {}", self.id));
        }
        Ok(())
    }

    fn reduce(
        &mut self,
        previous: &(i32, i32),
        current: &(i32, i32),
    ) -> Result<(i32, i32), String> {
        self.reductions += 1;
        self.events
            .lock()
            .unwrap()
            .push(format!("reduce:{}", self.id));
        if current.1 == -1 {
            return Err("reduce error".to_owned());
        }
        Ok((previous.0, previous.1 + current.1 + self.reductions as i32))
    }

    fn close(&mut self) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("close:{}", self.id));
        if self.panic_close {
            panic!("close panic {}", self.id);
        }
        if self.fail_close {
            return Err(format!("close error {}", self.id));
        }
        Ok(())
    }
}

struct TaskEdgeRichMapper {
    id: usize,
    maps: usize,
    events: Arc<Mutex<Vec<String>>>,
    fail_open: bool,
}

impl RichMapFunction<(i32, i32), (i32, i32)> for TaskEdgeRichMapper {
    fn open(&mut self) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("open-map:{}", self.id));
        if self.fail_open {
            return Err(format!("open map error {}", self.id));
        }
        Ok(())
    }

    fn map(&mut self, value: &(i32, i32)) -> Result<(i32, i32), String> {
        self.maps += 1;
        self.events.lock().unwrap().push(format!("map:{}", self.id));
        if value.1 == -1 {
            return Err("map error".to_owned());
        }
        Ok((
            value.0,
            value.1 + (self.id % 3) as i32 * 100 + self.maps as i32,
        ))
    }

    fn close(&mut self) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("close-map:{}", self.id));
        Ok(())
    }
}

struct TaskEdgeRichFlatMapper {
    id: usize,
    maps: usize,
    events: Arc<Mutex<Vec<String>>>,
}

impl RichFlatMapFunction<(i32, i32), (i32, i32)> for TaskEdgeRichFlatMapper {
    fn open(&mut self) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("open-flat:{}", self.id));
        Ok(())
    }

    fn flat_map(&mut self, value: &(i32, i32)) -> Result<Vec<(i32, i32)>, String> {
        self.maps += 1;
        self.events
            .lock()
            .unwrap()
            .push(format!("flat:{}", self.id));
        if value.1 == 3 {
            return Ok(Vec::new());
        }
        let mapped = value.1 + (self.id % 3) as i32 * 100 + self.maps as i32;
        Ok(vec![(value.0, mapped), (value.0, mapped + 1_000)])
    }

    fn close(&mut self) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("close-flat:{}", self.id));
        Ok(())
    }
}

struct TaskEdgeRichFilter {
    id: usize,
    events: Arc<Mutex<Vec<String>>>,
}

impl RichFilterFunction<(i32, i32)> for TaskEdgeRichFilter {
    fn open(&mut self) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("open-filter:{}", self.id));
        Ok(())
    }

    fn filter(&mut self, value: &(i32, i32)) -> Result<bool, String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("filter:{}", self.id));
        Ok(value.1 == self.id as i32 + 1)
    }

    fn close(&mut self) -> Result<(), String> {
        self.events
            .lock()
            .unwrap()
            .push(format!("close-filter:{}", self.id));
        Ok(())
    }
}

#[test]
fn serialized_keyed_reduce_routes_records_and_preserves_timestamps() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
    let key_for_subtask = |subtask| {
        (0..1_000)
            .find(|key| partitioning.subtask_for_hash(*key) == subtask)
            .unwrap()
    };
    let key_a = key_for_subtask(0);
    let key_b = key_for_subtask(1);
    let key_c = key_for_subtask(2);
    let expected = vec![
        StreamRecord::with_timestamp((key_a, 1), 10),
        StreamRecord::with_timestamp((key_b, 10), 20),
        StreamRecord::with_timestamp((key_a, 3), 30),
        StreamRecord::with_timestamp((key_c, 5), 40),
        StreamRecord::with_timestamp((key_b, 13), 50),
        StreamRecord::with_timestamp((key_a, 6), 60),
    ];

    let collected = environment
        .from_records([
            StreamRecord::with_timestamp((key_a, 1), 10),
            StreamRecord::with_timestamp((key_b, 10), 20),
            StreamRecord::with_timestamp((key_a, 2), 30),
            StreamRecord::with_timestamp((key_c, 5), 40),
            StreamRecord::with_timestamp((key_b, 3), 50),
            StreamRecord::with_timestamp((key_a, 3), 60),
        ])
        .key_by(|(key, _)| *key)
        .reduce_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |previous, current| (previous.0, previous.1 + current.1),
        )
        .unwrap()
        .collect_records();

    environment.execute().unwrap();
    assert_eq!(collected.values().unwrap(), expected);
    environment.execute().unwrap();
    assert_eq!(collected.values().unwrap(), expected);
}

#[test]
fn serialized_keyed_extrema_route_keys_and_keep_first_or_last_ties() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
    let key_a = key_for_subtask(partitioning, 0);
    let key_b = key_for_subtask(partitioning, 2);
    let keyed = environment
        .from_records([
            StreamRecord::with_timestamp((key_a, 31), 10),
            StreamRecord::with_timestamp((key_b, 67), 11),
            StreamRecord::with_timestamp((key_a, 39), 20),
            StreamRecord::with_timestamp((key_b, 62), 21),
            StreamRecord::with_timestamp((key_a, 25), 30),
            StreamRecord::with_timestamp((key_b, 68), 31),
        ])
        .key_by(|(key, _)| *key);
    let maximum = keyed
        .max_by_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| value.1 / 10,
            true,
        )
        .unwrap()
        .collect_records();
    let minimum = keyed
        .min_by_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| value.1 / 10,
            false,
        )
        .unwrap()
        .collect_records();
    let maximum_latest = keyed
        .try_max_by_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| Ok::<_, String>(value.1 / 10),
            false,
        )
        .unwrap()
        .collect_records();
    let minimum_first = keyed
        .min_by_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| value.1 / 10,
            true,
        )
        .unwrap()
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        maximum.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((key_a, 31), 10),
            StreamRecord::with_timestamp((key_b, 67), 11),
            StreamRecord::with_timestamp((key_a, 31), 20),
            StreamRecord::with_timestamp((key_b, 67), 21),
            StreamRecord::with_timestamp((key_a, 31), 30),
            StreamRecord::with_timestamp((key_b, 67), 31),
        ]
    );
    assert_eq!(
        minimum.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((key_a, 31), 10),
            StreamRecord::with_timestamp((key_b, 67), 11),
            StreamRecord::with_timestamp((key_a, 39), 20),
            StreamRecord::with_timestamp((key_b, 62), 21),
            StreamRecord::with_timestamp((key_a, 25), 30),
            StreamRecord::with_timestamp((key_b, 68), 31),
        ]
    );
    assert_eq!(
        maximum_latest.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((key_a, 31), 10),
            StreamRecord::with_timestamp((key_b, 67), 11),
            StreamRecord::with_timestamp((key_a, 39), 20),
            StreamRecord::with_timestamp((key_b, 62), 21),
            StreamRecord::with_timestamp((key_a, 39), 30),
            StreamRecord::with_timestamp((key_b, 68), 31),
        ]
    );
    assert_eq!(
        minimum_first.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((key_a, 31), 10),
            StreamRecord::with_timestamp((key_b, 67), 11),
            StreamRecord::with_timestamp((key_a, 31), 20),
            StreamRecord::with_timestamp((key_b, 67), 21),
            StreamRecord::with_timestamp((key_a, 25), 30),
            StreamRecord::with_timestamp((key_b, 67), 31),
        ]
    );
}

#[test]
fn fallible_task_edge_extremum_reports_selector_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([(1, 3), (1, 7)])
        .key_by(|(key, _)| *key)
        .try_min_by_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| {
                if value.1 == 7 {
                    Err("selector rejected value")
                } else {
                    Ok(value.1)
                }
            },
            true,
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message.contains("selector rejected value")
    ));
}

#[test]
fn task_edge_extremum_rejects_zero_buffer_capacity_before_building() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([(1, 3)])
        .key_by(|(key, _)| *key)
        .max_by_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            0,
            I32Serializer,
            PairSerializer,
            |value| value.1,
            true,
        );

    assert!(matches!(
        result,
        Err(TaskEdgeConfigurationError::ZeroBufferCapacity)
    ));
}

#[test]
fn serialized_keyed_extremum_finishes_without_records() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection(Vec::<(i32, i32)>::new())
        .key_by(|(key, _)| *key)
        .max_by_with_task_edge(
            KeyGroupPartitioning::new(3, 12).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| value.1,
            true,
        )
        .unwrap()
        .collect_records();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
}

#[test]
fn windowed_stream_task_edge_routes_keys_before_window_state() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
    let key_a = key_for_subtask(partitioning, 0);
    let key_b = key_for_subtask(partitioning, 2);
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp((key_a, 1), 1),
            StreamRecord::with_timestamp((key_b, 3), 2),
            StreamRecord::with_timestamp((key_a, 2), 3),
            StreamRecord::with_timestamp((key_b, 4), 4),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .partition_by_key_groups_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
        )
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    let mut actual = collected
        .values()
        .unwrap()
        .into_iter()
        .map(|record| (record.timestamp(), record.into_value()))
        .collect::<Vec<_>>();
    let mut expected = vec![(Some(9), (key_a, 3)), (Some(9), (key_b, 7))];
    actual.sort_by_key(|(timestamp, (key, _))| (timestamp.unwrap(), *key));
    expected.sort_by_key(|(timestamp, (key, _))| (timestamp.unwrap(), *key));
    assert_eq!(actual, expected);
}

#[test]
fn keyed_stream_task_edge_routes_keys_before_keyed_state_and_preserves_timestamps() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
    let key_a = key_for_subtask(partitioning, 0);
    let key_b = key_for_subtask(partitioning, 2);
    let expected = vec![
        StreamRecord::with_timestamp((key_a, 1), 10),
        StreamRecord::with_timestamp((key_b, 10), 20),
        StreamRecord::with_timestamp((key_a, 3), 30),
        StreamRecord::with_timestamp((key_b, 13), 40),
    ];
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp((key_a, 1), 10),
            StreamRecord::with_timestamp((key_b, 10), 20),
            StreamRecord::with_timestamp((key_a, 2), 30),
            StreamRecord::with_timestamp((key_b, 3), 40),
        ])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
        )
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();
    assert_eq!(collected.values().unwrap(), expected);
    environment.execute().unwrap();
    assert_eq!(collected.values().unwrap(), expected);
}

#[test]
fn keyed_stream_task_edge_finishes_cleanly_without_records() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection(Vec::<(i32, i32)>::new())
        .key_by(|(key, _)| *key)
        .partition_by_key_groups_with_task_edge(
            KeyGroupPartitioning::new(3, 12).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
        )
        .unwrap()
        .map(|value| *value)
        .collect();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
}

#[test]
fn keyed_stream_task_edge_forwards_watermarks_to_downstream_windows() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp((1, 1), 1)),
            StreamElement::Record(StreamRecord::with_timestamp((1, 2), 2)),
            StreamElement::Watermark(Watermark::new(9)),
        ])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
        )
        .unwrap()
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        collected.values().unwrap(),
        vec![StreamRecord::with_timestamp((1, 3), 9)]
    );
}

#[test]
fn keyed_stream_task_edge_rejects_zero_buffer_capacity_before_building() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([(1, 2)])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            0,
            I32Serializer,
            PairSerializer,
        );

    assert!(matches!(
        result,
        Err(TaskEdgeConfigurationError::ZeroBufferCapacity)
    ));
}

#[test]
fn keyed_stream_task_edge_reports_key_serialization_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([(1, 2), (7, 3)])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            RejectSevenKeySerializer,
            PairSerializer,
        )
        .unwrap()
        .map(|value| *value)
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message.contains("seven is not a serializable key")
    ));
}

#[test]
fn keyed_stream_task_edge_reports_value_serialization_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([(1, 2), (1, 7)])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            RejectSevenSerializer,
        )
        .unwrap()
        .map(|value| *value)
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message.contains("seven is not serializable")
    ));
}

#[test]
fn keyed_stream_task_edge_reports_deserialization_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([(1, 7)])
        .key_by(|(key, _)| *key)
        .partition_by_key_groups_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            RejectDecodeSerializer,
        )
        .unwrap()
        .map(|value| *value)
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if message.contains("decode rejected")
    ));
}

#[test]
fn windowed_stream_task_edge_preserves_lateness_and_side_output_settings() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(2, 4).unwrap();
    let late_tag = OutputTag::<(i32, i32)>::new("late");
    let main = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp((1, 1), 1)),
            StreamElement::Watermark(Watermark::new(15)),
            StreamElement::Record(StreamRecord::with_timestamp((1, 7), 2)),
        ])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .allowed_lateness(Duration::from_millis(5))
        .unwrap()
        .side_output_late_data(&late_tag)
        .partition_by_key_groups_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
        )
        .unwrap()
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let main_output = main.collect_records();
    let late_output = main.get_side_output(&late_tag).collect_records();

    environment.execute().unwrap();

    assert_eq!(
        main_output.values().unwrap(),
        vec![StreamRecord::with_timestamp((1, 1), 9)]
    );
    assert_eq!(
        late_output.values().unwrap(),
        vec![StreamRecord::with_timestamp((1, 7), 2)]
    );
}

#[test]
fn windowed_stream_task_edge_rejects_zero_buffer_capacity_before_building() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([(1, 2)])
        .key_by(|(key, _)| *key)
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .partition_by_key_groups_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            0,
            I32Serializer,
            PairSerializer,
        );

    assert!(matches!(
        result,
        Err(TaskEdgeConfigurationError::ZeroBufferCapacity)
    ));
}

#[test]
fn task_edge_reduce_rejects_zero_buffer_capacity_before_building() {
    let environment = ExecutionEnvironment::new();
    let keyed = environment
        .from_collection([(1, 2)])
        .key_by(|(key, _)| *key);

    let result = keyed.reduce_with_task_edge(
        KeyGroupPartitioning::new(1, 1).unwrap(),
        |key| *key,
        0,
        I32Serializer,
        PairSerializer,
        |previous, current| (previous.0, previous.1 + current.1),
    );

    assert!(matches!(
        result,
        Err(TaskEdgeConfigurationError::ZeroBufferCapacity)
    ));
}

#[test]
fn task_edge_map_rejects_zero_buffer_capacity_before_building() {
    let environment = ExecutionEnvironment::new();
    let keyed = environment
        .from_collection([(1, 2)])
        .key_by(|(key, _)| *key);

    let result = keyed.map_with_task_edge(
        KeyGroupPartitioning::new(1, 1).unwrap(),
        |key| *key,
        0,
        I32Serializer,
        PairSerializer,
        |value| *value,
    );

    assert!(matches!(
        result,
        Err(TaskEdgeConfigurationError::ZeroBufferCapacity)
    ));
}

#[test]
fn serialized_keyed_reduce_finishes_cleanly_without_records() {
    let environment = ExecutionEnvironment::new();
    let collected = environment
        .from_collection(Vec::<(i32, i32)>::new())
        .key_by(|(key, _)| *key)
        .reduce_with_task_edge(
            KeyGroupPartitioning::new(3, 12).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |previous, current| (previous.0, previous.1 + current.1),
        )
        .unwrap()
        .collect_records();

    environment.execute().unwrap();

    assert!(collected.values().unwrap().is_empty());
}

#[test]
fn task_edge_reduce_reports_key_serialization_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([(7, 2)])
        .key_by(|(key, _)| *key)
        .reduce_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            RejectSevenKeySerializer,
            PairSerializer,
            |previous, current| (previous.0, previous.1 + current.1),
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if message.contains("seven is not a serializable key")
    ));
}

#[test]
fn task_edge_reduce_reports_value_serialization_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([(1, 7)])
        .key_by(|(key, _)| *key)
        .reduce_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            RejectSevenSerializer,
            |previous, current| (previous.0, previous.1 + current.1),
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if message.contains("seven is not serializable")
    ));
}

#[test]
fn task_edge_reduce_reports_deserialization_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([(1, 7)])
        .key_by(|(key, _)| *key)
        .reduce_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            RejectDecodeSerializer,
            |previous, current| (previous.0, previous.1 + current.1),
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if message.contains("decode rejected")
    ));
}

#[test]
fn task_edge_reduce_reports_fallible_reducer_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([(1, 2), (1, 3)])
        .key_by(|(key, _)| *key)
        .try_reduce_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |_previous, _current| Err::<(i32, i32), _>("reducer rejected record"),
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message.contains("reducer rejected record")
    ));
}

#[test]
fn rich_task_edge_reducer_has_independent_state_and_lifecycle_per_subtask() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
    let key_for_subtask = |subtask| {
        (0..1_000)
            .find(|key| partitioning.subtask_for_hash(*key) == subtask)
            .unwrap()
    };
    let key_a = key_for_subtask(0);
    let key_b = (0..1_000)
        .find(|key| *key != key_a && partitioning.subtask_for_hash(*key) == 0)
        .unwrap();
    let key_c = key_for_subtask(1);
    let key_d = key_for_subtask(2);
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let reducer_factory_calls = Arc::clone(&factory_calls);
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp((key_a, 1), 10),
            StreamRecord::with_timestamp((key_c, 2), 20),
            StreamRecord::with_timestamp((key_d, 3), 30),
            StreamRecord::with_timestamp((key_b, 10), 40),
            StreamRecord::with_timestamp((key_a, 4), 50),
            StreamRecord::with_timestamp((key_c, 5), 60),
            StreamRecord::with_timestamp((key_d, 6), 70),
            StreamRecord::with_timestamp((key_b, 20), 80),
        ])
        .key_by(|(key, _)| *key)
        .reduce_rich_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || TaskEdgeRichReducer {
                id: reducer_factory_calls.fetch_add(1, Ordering::SeqCst),
                reductions: 0,
                events: Arc::clone(&factory_events),
                fail_open: false,
                panic_open: false,
                fail_close: false,
                panic_close: false,
            },
        )
        .unwrap()
        .collect_records();
    let expected = vec![
        StreamRecord::with_timestamp((key_a, 1), 10),
        StreamRecord::with_timestamp((key_c, 2), 20),
        StreamRecord::with_timestamp((key_d, 3), 30),
        StreamRecord::with_timestamp((key_b, 10), 40),
        StreamRecord::with_timestamp((key_a, 6), 50),
        StreamRecord::with_timestamp((key_c, 8), 60),
        StreamRecord::with_timestamp((key_d, 10), 70),
        StreamRecord::with_timestamp((key_b, 32), 80),
    ];

    assert_eq!(factory_calls.load(Ordering::SeqCst), 0);
    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 3);
    assert_eq!(collected.values().unwrap(), expected);
    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 6);
    assert_eq!(collected.values().unwrap(), expected);

    let expected_lifecycle = [0, 3]
        .into_iter()
        .flat_map(|base| {
            [
                format!("open:{base}"),
                format!("open:{}", base + 1),
                format!("open:{}", base + 2),
                format!("reduce:{base}"),
                format!("reduce:{}", base + 1),
                format!("reduce:{}", base + 2),
                format!("reduce:{base}"),
                format!("close:{}", base + 2),
                format!("close:{}", base + 1),
                format!("close:{base}"),
            ]
        })
        .collect::<Vec<_>>();
    assert_eq!(*events.lock().unwrap(), expected_lifecycle);
}

#[test]
fn rich_task_edge_reducer_cleans_up_subtasks_when_open_fails() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let reducer_factory_calls = Arc::clone(&factory_calls);
    environment
        .from_collection([(1, 2)])
        .key_by(|(key, _)| *key)
        .reduce_rich_with_task_edge(
            KeyGroupPartitioning::new(3, 12).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || {
                let id = reducer_factory_calls.fetch_add(1, Ordering::SeqCst);
                TaskEdgeRichReducer {
                    id,
                    reductions: 0,
                    events: Arc::clone(&factory_events),
                    fail_open: id == 1,
                    panic_open: false,
                    fail_close: id == 1,
                    panic_close: false,
                }
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            message,
            ..
        }) if message.contains("open error 1") && message.contains("close error 1")
    ));
    assert_eq!(factory_calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        *events.lock().unwrap(),
        vec!["open:0", "open:1", "close:1", "close:0"]
    );
}

#[test]
fn rich_task_edge_reducer_closes_remaining_subtasks_after_a_close_error() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let reducer_factory_calls = Arc::clone(&factory_calls);
    environment
        .from_collection(Vec::<(i32, i32)>::new())
        .key_by(|(key, _)| *key)
        .reduce_rich_with_task_edge(
            KeyGroupPartitioning::new(3, 12).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || {
                let id = reducer_factory_calls.fetch_add(1, Ordering::SeqCst);
                TaskEdgeRichReducer {
                    id,
                    reductions: 0,
                    events: Arc::clone(&factory_events),
                    fail_open: false,
                    panic_open: false,
                    fail_close: id == 1,
                    panic_close: false,
                }
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Close,
            message,
            ..
        }) if message.contains("close error 1")
    ));
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "open:0", "open:1", "open:2", "close:2", "close:1", "close:0"
        ]
    );
}

#[test]
fn rich_task_edge_reducer_cleans_up_after_an_open_panic() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let reducer_factory_calls = Arc::clone(&factory_calls);
    environment
        .from_collection([(1, 2)])
        .key_by(|(key, _)| *key)
        .reduce_rich_with_task_edge(
            KeyGroupPartitioning::new(3, 12).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || {
                let id = reducer_factory_calls.fetch_add(1, Ordering::SeqCst);
                TaskEdgeRichReducer {
                    id,
                    reductions: 0,
                    events: Arc::clone(&factory_events),
                    fail_open: false,
                    panic_open: id == 1,
                    fail_close: false,
                    panic_close: false,
                }
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            message,
            ..
        }) if message.contains("open panicked") && message.contains("open panic 1")
    ));
    assert_eq!(
        *events.lock().unwrap(),
        vec!["open:0", "open:1", "close:1", "close:0"]
    );
}

#[test]
fn rich_task_edge_reducer_closes_remaining_subtasks_after_a_close_panic() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let reducer_factory_calls = Arc::clone(&factory_calls);
    environment
        .from_collection(Vec::<(i32, i32)>::new())
        .key_by(|(key, _)| *key)
        .reduce_rich_with_task_edge(
            KeyGroupPartitioning::new(3, 12).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || {
                let id = reducer_factory_calls.fetch_add(1, Ordering::SeqCst);
                TaskEdgeRichReducer {
                    id,
                    reductions: 0,
                    events: Arc::clone(&factory_events),
                    fail_open: false,
                    panic_open: false,
                    fail_close: false,
                    panic_close: id == 1,
                }
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Close,
            message,
            ..
        }) if message.contains("subtask 1 panicked") && message.contains("close panic 1")
    ));
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "open:0", "open:1", "open:2", "close:2", "close:1", "close:0"
        ]
    );
}

#[test]
fn rich_task_edge_reducer_closes_subtasks_after_a_reduce_error() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let reducer_factory_calls = Arc::clone(&factory_calls);
    let partitioning = KeyGroupPartitioning::new(2, 4).unwrap();
    let owner = partitioning.subtask_for_hash(1);
    environment
        .from_collection([(1, 2), (1, -1)])
        .key_by(|(key, _)| *key)
        .reduce_rich_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || {
                let id = reducer_factory_calls.fetch_add(1, Ordering::SeqCst);
                TaskEdgeRichReducer {
                    id,
                    reductions: 0,
                    events: Arc::clone(&factory_events),
                    fail_open: false,
                    panic_open: false,
                    fail_close: false,
                    panic_close: false,
                }
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message.contains("reduce error")
    ));
    let expected = vec![
        "open:0".to_owned(),
        "open:1".to_owned(),
        format!("reduce:{owner}"),
        "close:1".to_owned(),
        "close:0".to_owned(),
    ];
    assert_eq!(*events.lock().unwrap(), expected);
}

#[test]
fn stateless_task_edge_transforms_route_records_and_preserve_timestamps() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
    let key_a = key_for_subtask(partitioning, 0);
    let key_b = key_for_subtask(partitioning, 1);
    let key_c = key_for_subtask(partitioning, 2);
    let keyed = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp((key_a, 1), 10)),
            StreamElement::Record(StreamRecord::with_timestamp((key_b, 2), 20)),
            StreamElement::Watermark(Watermark::new(39)),
            StreamElement::Record(StreamRecord::with_timestamp((key_c, 3), 30)),
        ])
        .key_by(|(key, _)| *key);
    let mapped_stream = keyed
        .map_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| (value.0, value.1 * 10),
        )
        .unwrap();
    let mapped = mapped_stream.collect_records();
    let flat_mapped_stream = keyed
        .flat_map_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| {
                if value.1 == 2 {
                    Vec::new()
                } else {
                    vec![(value.0, value.1), (value.0, value.1 + 100)]
                }
            },
        )
        .unwrap();
    let flat_mapped = flat_mapped_stream.collect_records();
    let filtered_stream = keyed
        .filter_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| value.1 % 2 == 1,
        )
        .unwrap();
    let filtered = filtered_stream.collect_records();
    let mapped_late_tag = OutputTag::<(i32, i32)>::new("mapped-late");
    let mapped_late = mapped_stream
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&mapped_late_tag)
        .reduce(|_, current| *current)
        .get_side_output(&mapped_late_tag)
        .collect_records();
    let flat_mapped_late_tag = OutputTag::<(i32, i32)>::new("flat-mapped-late");
    let flat_mapped_late = flat_mapped_stream
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&flat_mapped_late_tag)
        .reduce(|_, current| *current)
        .get_side_output(&flat_mapped_late_tag)
        .collect_records();
    let filtered_late_tag = OutputTag::<(i32, i32)>::new("filtered-late");
    let filtered_late = filtered_stream
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&filtered_late_tag)
        .reduce(|_, current| *current)
        .get_side_output(&filtered_late_tag)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((key_a, 10), 10),
            StreamRecord::with_timestamp((key_b, 20), 20),
            StreamRecord::with_timestamp((key_c, 30), 30),
        ]
    );
    assert_eq!(
        flat_mapped.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((key_a, 1), 10),
            StreamRecord::with_timestamp((key_a, 101), 10),
            StreamRecord::with_timestamp((key_c, 3), 30),
            StreamRecord::with_timestamp((key_c, 103), 30),
        ]
    );
    assert_eq!(
        filtered.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((key_a, 1), 10),
            StreamRecord::with_timestamp((key_c, 3), 30),
        ]
    );
    assert_eq!(
        mapped_late.values().unwrap(),
        vec![StreamRecord::with_timestamp((key_c, 30), 30)]
    );
    assert_eq!(
        flat_mapped_late.values().unwrap(),
        vec![
            StreamRecord::with_timestamp((key_c, 3), 30),
            StreamRecord::with_timestamp((key_c, 103), 30),
        ]
    );
    assert_eq!(
        filtered_late.values().unwrap(),
        vec![StreamRecord::with_timestamp((key_c, 3), 30)]
    );
}

#[test]
fn try_map_with_task_edge_reports_callback_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    let key = key_for_subtask(KeyGroupPartitioning::new(2, 4).unwrap(), 0);
    environment
        .from_collection([(key, 1), (key, -1)])
        .key_by(|(key, _)| *key)
        .try_map_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| {
                if value.1 == -1 {
                    Err("map rejected value")
                } else {
                    Ok(value.1)
                }
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message.contains("map rejected value")
    ));
}

#[test]
fn try_flat_map_with_task_edge_reports_callback_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    let key = key_for_subtask(KeyGroupPartitioning::new(2, 4).unwrap(), 1);
    environment
        .from_collection([(key, 1), (key, -1)])
        .key_by(|(key, _)| *key)
        .try_flat_map_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| {
                if value.1 == -1 {
                    Err("flat-map rejected value")
                } else {
                    Ok(vec![value.1])
                }
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message.contains("flat-map rejected value")
    ));
}

#[test]
fn try_filter_with_task_edge_reports_callback_errors_at_the_record() {
    let environment = ExecutionEnvironment::new();
    let key = key_for_subtask(KeyGroupPartitioning::new(2, 4).unwrap(), 0);
    environment
        .from_collection([(key, 1), (key, -1)])
        .key_by(|(key, _)| *key)
        .try_filter_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            |value| {
                if value.1 == -1 {
                    Err("filter rejected value")
                } else {
                    Ok(true)
                }
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message.contains("filter rejected value")
    ));
}

#[test]
fn rich_task_edge_mapper_has_independent_state_and_lifecycle_per_subtask() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
    let key_for_subtask = |subtask| {
        (0..1_000)
            .find(|key| partitioning.subtask_for_hash(*key) == subtask)
            .unwrap()
    };
    let key_a = key_for_subtask(0);
    let key_b = (0..1_000)
        .find(|key| *key != key_a && partitioning.subtask_for_hash(*key) == 0)
        .unwrap();
    let key_c = key_for_subtask(1);
    let key_d = key_for_subtask(2);
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let mapper_factory_calls = Arc::clone(&factory_calls);
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp((key_a, 1), 10),
            StreamRecord::with_timestamp((key_c, 2), 20),
            StreamRecord::with_timestamp((key_d, 3), 30),
            StreamRecord::with_timestamp((key_b, 10), 40),
            StreamRecord::with_timestamp((key_a, 4), 50),
            StreamRecord::with_timestamp((key_c, 5), 60),
            StreamRecord::with_timestamp((key_d, 6), 70),
            StreamRecord::with_timestamp((key_b, 20), 80),
        ])
        .key_by(|(key, _)| *key)
        .map_rich_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || TaskEdgeRichMapper {
                id: mapper_factory_calls.fetch_add(1, Ordering::SeqCst),
                maps: 0,
                events: Arc::clone(&factory_events),
                fail_open: false,
            },
        )
        .unwrap()
        .collect_records();
    let expected = vec![
        StreamRecord::with_timestamp((key_a, 2), 10),
        StreamRecord::with_timestamp((key_c, 103), 20),
        StreamRecord::with_timestamp((key_d, 204), 30),
        StreamRecord::with_timestamp((key_b, 12), 40),
        StreamRecord::with_timestamp((key_a, 7), 50),
        StreamRecord::with_timestamp((key_c, 107), 60),
        StreamRecord::with_timestamp((key_d, 208), 70),
        StreamRecord::with_timestamp((key_b, 24), 80),
    ];

    assert_eq!(factory_calls.load(Ordering::SeqCst), 0);
    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 3);
    assert_eq!(collected.values().unwrap(), expected);
    environment.execute().unwrap();
    assert_eq!(factory_calls.load(Ordering::SeqCst), 6);
    assert_eq!(collected.values().unwrap(), expected);

    let expected_lifecycle = [0, 3]
        .into_iter()
        .flat_map(|base| {
            [
                format!("open-map:{base}"),
                format!("open-map:{}", base + 1),
                format!("open-map:{}", base + 2),
                format!("map:{base}"),
                format!("map:{}", base + 1),
                format!("map:{}", base + 2),
                format!("map:{base}"),
                format!("map:{base}"),
                format!("map:{}", base + 1),
                format!("map:{}", base + 2),
                format!("map:{base}"),
                format!("close-map:{}", base + 2),
                format!("close-map:{}", base + 1),
                format!("close-map:{base}"),
            ]
        })
        .collect::<Vec<_>>();
    assert_eq!(*events.lock().unwrap(), expected_lifecycle);
}

#[test]
fn rich_task_edge_flat_mapper_emits_timestamped_outputs_with_state_per_subtask() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
    let key_for_subtask = |subtask| {
        (0..1_000)
            .find(|key| partitioning.subtask_for_hash(*key) == subtask)
            .unwrap()
    };
    let key_a = key_for_subtask(0);
    let key_b = (0..1_000)
        .find(|key| *key != key_a && partitioning.subtask_for_hash(*key) == 0)
        .unwrap();
    let key_c = key_for_subtask(1);
    let key_d = key_for_subtask(2);
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let mapper_factory_calls = Arc::clone(&factory_calls);
    let collected = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp((key_a, 1), 10)),
            StreamElement::Record(StreamRecord::with_timestamp((key_c, 2), 20)),
            StreamElement::Record(StreamRecord::with_timestamp((key_d, 3), 30)),
            StreamElement::Watermark(Watermark::new(35)),
            StreamElement::Record(StreamRecord::with_timestamp((key_b, 10), 40)),
        ])
        .key_by(|(key, _)| *key)
        .flat_map_rich_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || TaskEdgeRichFlatMapper {
                id: mapper_factory_calls.fetch_add(1, Ordering::SeqCst),
                maps: 0,
                events: Arc::clone(&factory_events),
            },
        )
        .unwrap()
        .collect_records();

    let expected = vec![
        StreamRecord::with_timestamp((key_a, 2), 10),
        StreamRecord::with_timestamp((key_a, 1_002), 10),
        StreamRecord::with_timestamp((key_c, 103), 20),
        StreamRecord::with_timestamp((key_c, 1_103), 20),
        StreamRecord::with_timestamp((key_b, 12), 40),
        StreamRecord::with_timestamp((key_b, 1_012), 40),
    ];

    environment.execute().unwrap();

    assert_eq!(factory_calls.load(Ordering::SeqCst), 3);
    assert_eq!(collected.values().unwrap(), expected);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "open-flat:0",
            "open-flat:1",
            "open-flat:2",
            "flat:0",
            "flat:1",
            "flat:2",
            "flat:0",
            "close-flat:2",
            "close-flat:1",
            "close-flat:0",
        ]
    );
}

#[test]
fn rich_task_edge_filter_keeps_timestamped_values_with_state_per_subtask() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
    let key_for_subtask = |subtask| {
        (0..1_000)
            .find(|key| partitioning.subtask_for_hash(*key) == subtask)
            .unwrap()
    };
    let key_a = key_for_subtask(0);
    let key_b = (0..1_000)
        .find(|key| *key != key_a && partitioning.subtask_for_hash(*key) == 0)
        .unwrap();
    let key_c = key_for_subtask(1);
    let key_d = key_for_subtask(2);
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let filter_factory_calls = Arc::clone(&factory_calls);
    let collected = environment
        .from_records([
            StreamRecord::with_timestamp((key_a, 1), 10),
            StreamRecord::with_timestamp((key_c, 2), 20),
            StreamRecord::with_timestamp((key_d, 3), 30),
            StreamRecord::with_timestamp((key_b, 4), 40),
        ])
        .key_by(|(key, _)| *key)
        .filter_rich_with_task_edge(
            partitioning,
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || TaskEdgeRichFilter {
                id: filter_factory_calls.fetch_add(1, Ordering::SeqCst),
                events: Arc::clone(&factory_events),
            },
        )
        .unwrap()
        .collect_records();

    let expected = vec![
        StreamRecord::with_timestamp((key_a, 1), 10),
        StreamRecord::with_timestamp((key_c, 2), 20),
        StreamRecord::with_timestamp((key_d, 3), 30),
    ];

    environment.execute().unwrap();

    assert_eq!(factory_calls.load(Ordering::SeqCst), 3);
    assert_eq!(collected.values().unwrap(), expected);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "open-filter:0",
            "open-filter:1",
            "open-filter:2",
            "filter:0",
            "filter:1",
            "filter:2",
            "filter:0",
            "close-filter:2",
            "close-filter:1",
            "close-filter:0",
        ]
    );
}

#[test]
fn rich_task_edge_mapper_cleans_up_subtasks_when_open_fails() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let mapper_factory_calls = Arc::clone(&factory_calls);
    environment
        .from_collection([(1, 2)])
        .key_by(|(key, _)| *key)
        .map_rich_with_task_edge(
            KeyGroupPartitioning::new(3, 12).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || {
                let id = mapper_factory_calls.fetch_add(1, Ordering::SeqCst);
                TaskEdgeRichMapper {
                    id,
                    maps: 0,
                    events: Arc::clone(&factory_events),
                    fail_open: id == 1,
                }
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Open,
            message,
            ..
        }) if message.contains("open map error 1")
    ));
    assert_eq!(factory_calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        *events.lock().unwrap(),
        vec!["open-map:0", "open-map:1", "close-map:1", "close-map:0"]
    );
}

#[test]
fn rich_task_edge_mapper_closes_subtasks_after_a_map_error() {
    let environment = ExecutionEnvironment::new();
    let events = Arc::new(Mutex::new(Vec::new()));
    let factory_events = Arc::clone(&events);
    let factory_calls = Arc::new(AtomicUsize::new(0));
    let mapper_factory_calls = Arc::clone(&factory_calls);
    environment
        .from_collection([(1, 2), (1, -1)])
        .key_by(|(key, _)| *key)
        .map_rich_with_task_edge(
            KeyGroupPartitioning::new(2, 4).unwrap(),
            |key| *key,
            1,
            I32Serializer,
            PairSerializer,
            move || TaskEdgeRichMapper {
                id: mapper_factory_calls.fetch_add(1, Ordering::SeqCst),
                maps: 0,
                events: Arc::clone(&factory_events),
                fail_open: false,
            },
        )
        .unwrap()
        .collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if message.contains("map error")
    ));
    let owner = KeyGroupPartitioning::new(2, 4).unwrap().subtask_for_hash(1);
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            "open-map:0".to_owned(),
            "open-map:1".to_owned(),
            format!("map:{owner}"),
            format!("map:{owner}"),
            "close-map:1".to_owned(),
            "close-map:0".to_owned(),
        ]
    );
}

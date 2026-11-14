// SPDX-License-Identifier: MIT OR Apache-2.0
use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, KeyGroupPartitioning, OperatorStage, StreamRecord,
    TaskEdgeConfigurationError, ValueSerializer,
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

// SPDX-License-Identifier: MIT OR Apache-2.0
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use flink_rs_core::{StreamElement, Watermark};
use flink_rs_streaming::{
    ExecutionEnvironment, ExecutionError, KeyGroupPartitioning, OperatorStage, OutputTag,
    RichFilterFunction, RichFlatMapFunction, RichMapFunction, StreamRecord,
    TaskEdgeConfigurationError, TaskEdgeRoute, TumblingEventTimeWindows, ValueSerializer,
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

struct RejectSevenSerializer;

impl ValueSerializer<i32> for RejectSevenSerializer {
    type Error = &'static str;

    fn serialize(&self, value: &i32, output: &mut Vec<u8>) -> Result<(), Self::Error> {
        if *value == 7 {
            return Err("seven is not serializable");
        }
        output.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn deserialize(&self, bytes: &[u8]) -> Result<i32, Self::Error> {
        let bytes: [u8; 4] = bytes.try_into().map_err(|_| "expected four bytes")?;
        Ok(i32::from_le_bytes(bytes))
    }
}

struct RejectDecodeSerializer;

impl ValueSerializer<i32> for RejectDecodeSerializer {
    type Error = &'static str;

    fn serialize(&self, value: &i32, output: &mut Vec<u8>) -> Result<(), Self::Error> {
        output.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn deserialize(&self, _bytes: &[u8]) -> Result<i32, Self::Error> {
        Err("decode rejected")
    }
}

#[test]
fn data_stream_task_edge_map_routes_records_and_preserves_timestamps() {
    let environment = ExecutionEnvironment::new();
    let routes = Arc::new(Mutex::new(Vec::new()));
    let route_log = Arc::clone(&routes);
    let result = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(2, 20)),
            StreamElement::Record(StreamRecord::with_timestamp(1, 10)),
        ])
        .map_with_task_edge(
            2,
            1,
            I32Serializer,
            move |source_subtask, value, parallelism| {
                route_log
                    .lock()
                    .unwrap()
                    .push((source_subtask, *value, parallelism));
                Ok::<_, Infallible>(TaskEdgeRoute::single(*value as usize % parallelism))
            },
            |value| value * 10,
        )
        .unwrap()
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(20, 20),
            StreamRecord::with_timestamp(10, 10),
        ]
    );
    assert_eq!(routes.lock().unwrap().as_slice(), &[(0, 2, 2), (0, 1, 2)]);
}

#[test]
fn chained_task_edges_keep_destination_subtasks_through_standard_transforms() {
    let environment = ExecutionEnvironment::new();
    let routes = Arc::new(Mutex::new(Vec::new()));
    let route_log = Arc::clone(&routes);
    let result = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(3, 42)),
            StreamElement::Watermark(Watermark::new(50)),
        ])
        .map_with_task_edge(
            3,
            1,
            I32Serializer,
            |_, _, parallelism| Ok::<_, Infallible>(TaskEdgeRoute::all(parallelism)),
            |value| value * 10,
        )
        .unwrap()
        .map(|value| value + 1)
        .flat_map(|value| [*value, *value + 1])
        .map_with_task_edge(
            2,
            1,
            I32Serializer,
            move |source_subtask, value, parallelism| {
                route_log
                    .lock()
                    .unwrap()
                    .push((source_subtask, *value, parallelism));
                Ok::<_, Infallible>(TaskEdgeRoute::single(source_subtask % parallelism))
            },
            |value| value * 2,
        )
        .unwrap()
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(62, 42),
            StreamRecord::with_timestamp(64, 42),
            StreamRecord::with_timestamp(62, 42),
            StreamRecord::with_timestamp(64, 42),
            StreamRecord::with_timestamp(62, 42),
            StreamRecord::with_timestamp(64, 42),
        ]
    );
    assert_eq!(
        routes.lock().unwrap().as_slice(),
        &[
            (0, 31, 2),
            (0, 32, 2),
            (1, 31, 2),
            (1, 32, 2),
            (2, 31, 2),
            (2, 32, 2),
        ]
    );
}

#[test]
fn chained_task_edges_keep_destination_subtasks_through_rich_transforms() {
    struct Increment;

    impl RichMapFunction<i32, i32> for Increment {
        fn map(&mut self, value: &i32) -> Result<i32, String> {
            Ok(value + 1)
        }
    }

    struct Duplicate;

    impl RichFlatMapFunction<i32, i32> for Duplicate {
        fn flat_map(&mut self, value: &i32) -> Result<Vec<i32>, String> {
            Ok(vec![*value, *value + 1])
        }
    }

    struct KeepEven;

    impl RichFilterFunction<i32> for KeepEven {
        fn filter(&mut self, value: &i32) -> Result<bool, String> {
            Ok(value % 2 == 0)
        }
    }

    let environment = ExecutionEnvironment::new();
    let routes = Arc::new(Mutex::new(Vec::new()));
    let route_log = Arc::clone(&routes);
    let result = environment
        .from_collection([3_i32])
        .map_with_task_edge(
            3,
            1,
            I32Serializer,
            |_, _, parallelism| Ok::<_, Infallible>(TaskEdgeRoute::all(parallelism)),
            |value| *value,
        )
        .unwrap()
        .map_rich(|| Increment)
        .flat_map_rich(|| Duplicate)
        .filter_rich(|| KeepEven)
        .map_with_task_edge(
            2,
            1,
            I32Serializer,
            move |source_subtask, value, parallelism| {
                route_log.lock().unwrap().push((source_subtask, *value));
                Ok::<_, Infallible>(TaskEdgeRoute::single(source_subtask % parallelism))
            },
            |value| value * 10,
        )
        .unwrap()
        .collect();

    environment.execute().unwrap();

    assert_eq!(result.values().unwrap(), vec![40, 40, 40]);
    assert_eq!(routes.lock().unwrap().as_slice(), &[(0, 4), (1, 4), (2, 4)]);
}

#[test]
fn task_edge_uses_key_group_subtasks_as_its_sources() {
    let environment = ExecutionEnvironment::new();
    let partitioning = KeyGroupPartitioning::new(3, 9).unwrap();
    let routes = Arc::new(Mutex::new(Vec::new()));
    let route_log = Arc::clone(&routes);
    let result = environment
        .from_collection([1_i32, 2, 3])
        .key_by(|value| *value)
        .partition_by_key_groups(partitioning, |key| *key)
        .map(|value| *value)
        .map_with_task_edge(
            2,
            1,
            I32Serializer,
            move |source_subtask, value, parallelism| {
                route_log.lock().unwrap().push((source_subtask, *value));
                Ok::<_, Infallible>(TaskEdgeRoute::single(source_subtask % parallelism))
            },
            |value| *value,
        )
        .unwrap()
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::new(1),
            StreamRecord::new(2),
            StreamRecord::new(3)
        ]
    );
    assert_eq!(
        routes.lock().unwrap().as_slice(),
        &[
            (partitioning.subtask_for_hash(1), 1),
            (partitioning.subtask_for_hash(2), 2),
            (partitioning.subtask_for_hash(3), 3),
        ]
    );
}

#[test]
fn task_edge_filter_outputs_use_their_destination_subtasks() {
    let environment = ExecutionEnvironment::new();
    let routes = Arc::new(Mutex::new(Vec::new()));
    let route_log = Arc::clone(&routes);
    let result = environment
        .from_collection([1_i32])
        .map_with_task_edge(
            3,
            1,
            I32Serializer,
            |_, _, parallelism| Ok::<_, Infallible>(TaskEdgeRoute::all(parallelism)),
            |value| *value,
        )
        .unwrap()
        .filter_with_task_edge(
            2,
            1,
            I32Serializer,
            |source_subtask, _, parallelism| {
                Ok::<_, Infallible>(TaskEdgeRoute::single(source_subtask % parallelism))
            },
            |_| true,
        )
        .unwrap()
        .map_with_task_edge(
            4,
            1,
            I32Serializer,
            move |source_subtask, value, _| {
                route_log.lock().unwrap().push((source_subtask, *value));
                Ok::<_, Infallible>(TaskEdgeRoute::single(source_subtask))
            },
            |value| *value,
        )
        .unwrap()
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::new(1),
            StreamRecord::new(1),
            StreamRecord::new(1)
        ]
    );
    assert_eq!(routes.lock().unwrap().as_slice(), &[(0, 1), (1, 1), (0, 1)]);
}

#[test]
fn data_stream_task_edge_flat_map_broadcasts_outputs_in_target_order() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(1, 5)),
            StreamElement::Record(StreamRecord::with_timestamp(2, 6)),
        ])
        .flat_map_with_task_edge(
            2,
            1,
            I32Serializer,
            |_, _, parallelism| Ok::<_, Infallible>(TaskEdgeRoute::all(parallelism)),
            |value| {
                if *value == 2 {
                    Vec::new()
                } else {
                    vec![*value, *value + 10]
                }
            },
        )
        .unwrap()
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(1, 5),
            StreamRecord::with_timestamp(11, 5),
            StreamRecord::with_timestamp(1, 5),
            StreamRecord::with_timestamp(11, 5),
        ]
    );
}

#[test]
fn data_stream_task_edge_filters_values_without_cloning_inputs() {
    struct NonCloneValue(i32);
    struct NonCloneSerializer;

    impl ValueSerializer<NonCloneValue> for NonCloneSerializer {
        type Error = Infallible;

        fn serialize(
            &self,
            value: &NonCloneValue,
            output: &mut Vec<u8>,
        ) -> Result<(), Self::Error> {
            output.extend_from_slice(&value.0.to_le_bytes());
            Ok(())
        }

        fn deserialize(&self, bytes: &[u8]) -> Result<NonCloneValue, Self::Error> {
            let bytes: [u8; 4] = bytes.try_into().expect("four byte value");
            Ok(NonCloneValue(i32::from_le_bytes(bytes)))
        }
    }

    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection(vec![NonCloneValue(1), NonCloneValue(2), NonCloneValue(3)])
        .filter_with_task_edge(
            2,
            1,
            NonCloneSerializer,
            |_, value, parallelism| {
                Ok::<_, Infallible>(TaskEdgeRoute::single(value.0 as usize % parallelism))
            },
            |value| value.0 % 2 == 1,
        )
        .unwrap()
        .sink(|value| {
            assert!(value.0 % 2 == 1);
            Ok::<_, Infallible>(())
        });

    environment.execute().unwrap();
    assert!(result.node_id().index() > 0);
}

#[test]
fn data_stream_task_edge_rich_mapper_keeps_state_and_lifecycle_per_target() {
    struct StatefulMapper {
        id: usize,
        count: usize,
        opens: Arc<AtomicUsize>,
        closes: Arc<AtomicUsize>,
    }

    impl RichMapFunction<i32, (usize, usize, i32)> for StatefulMapper {
        fn open(&mut self) -> Result<(), String> {
            self.opens.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn map(&mut self, value: &i32) -> Result<(usize, usize, i32), String> {
            self.count += 1;
            Ok((self.id, self.count, *value))
        }

        fn close(&mut self) -> Result<(), String> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let opens = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let factory_opens = Arc::clone(&opens);
    let factory_closes = Arc::clone(&closes);
    let ids = Arc::new(AtomicUsize::new(0));
    let factory_ids = Arc::clone(&ids);
    let result = environment
        .from_collection([10, 11, 12])
        .map_rich_with_task_edge(
            2,
            1,
            I32Serializer,
            |_, value, parallelism| {
                Ok::<_, Infallible>(TaskEdgeRoute::single(*value as usize % parallelism))
            },
            move || StatefulMapper {
                id: factory_ids.fetch_add(1, Ordering::SeqCst),
                count: 0,
                opens: Arc::clone(&factory_opens),
                closes: Arc::clone(&factory_closes),
            },
        )
        .unwrap()
        .collect();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![(0, 1, 10), (1, 1, 11), (0, 2, 12)]
    );
    assert_eq!(ids.load(Ordering::SeqCst), 2);
    assert_eq!(opens.load(Ordering::SeqCst), 2);
    assert_eq!(closes.load(Ordering::SeqCst), 2);
}

#[test]
fn data_stream_task_edge_rich_flat_map_and_filter_run_once_per_target() {
    struct RichFlatMapper(Arc<AtomicUsize>);

    impl RichFlatMapFunction<i32, i32> for RichFlatMapper {
        fn open(&mut self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn flat_map(&mut self, value: &i32) -> Result<Vec<i32>, String> {
            Ok(vec![*value, -*value])
        }
    }

    struct RichPredicate(Arc<AtomicUsize>);

    impl RichFilterFunction<i32> for RichPredicate {
        fn open(&mut self) -> Result<(), String> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        fn filter(&mut self, value: &i32) -> Result<bool, String> {
            Ok(*value > 0)
        }
    }

    let environment = ExecutionEnvironment::new();
    let flat_opens = Arc::new(AtomicUsize::new(0));
    let filter_opens = Arc::new(AtomicUsize::new(0));
    let flat_factory_opens = Arc::clone(&flat_opens);
    let filter_factory_opens = Arc::clone(&filter_opens);
    let source = environment.from_collection([1, -2]);
    let flat = source
        .flat_map_rich_with_task_edge(
            2,
            1,
            I32Serializer,
            |_, _, parallelism| Ok::<_, Infallible>(TaskEdgeRoute::all(parallelism)),
            move || RichFlatMapper(Arc::clone(&flat_factory_opens)),
        )
        .unwrap()
        .collect();
    let filtered = source
        .filter_rich_with_task_edge(
            2,
            1,
            I32Serializer,
            |_, value, parallelism| {
                Ok::<_, Infallible>(TaskEdgeRoute::single(
                    value.unsigned_abs() as usize % parallelism,
                ))
            },
            move || RichPredicate(Arc::clone(&filter_factory_opens)),
        )
        .unwrap()
        .collect();

    environment.execute().unwrap();

    assert_eq!(flat.values().unwrap(), vec![1, -1, 1, -1, -2, 2, -2, 2]);
    assert_eq!(filtered.values().unwrap(), vec![1]);
    assert_eq!(flat_opens.load(Ordering::SeqCst), 2);
    assert_eq!(filter_opens.load(Ordering::SeqCst), 2);
}

#[test]
fn data_stream_task_edge_fallible_flat_map_and_filter_report_input_indices() {
    let environment = ExecutionEnvironment::new();
    let flat_stream = environment
        .from_collection([1, 2])
        .try_flat_map_with_task_edge(
            1,
            1,
            I32Serializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            |value| {
                if *value == 2 {
                    Err("flat-map rejected record")
                } else {
                    Ok(vec![*value, -*value])
                }
            },
        )
        .unwrap();
    let flat_node = flat_stream.node_id();
    let _flat_output = flat_stream.collect();
    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == flat_node && message.contains("flat-map rejected record")
    ));

    let environment = ExecutionEnvironment::new();
    let filter_stream = environment
        .from_collection([1, 2, 3])
        .try_filter_with_task_edge(
            1,
            1,
            I32Serializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            |value| {
                if *value == 3 {
                    Err("filter rejected record")
                } else {
                    Ok(*value == 2)
                }
            },
        )
        .unwrap();
    let filter_node = filter_stream.node_id();
    let _filter_output = filter_stream.collect();
    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(2),
            message,
            ..
        }) if node_id == filter_node && message.contains("filter rejected record")
    ));
}

#[test]
fn data_stream_task_edge_cleans_opened_rich_instances_when_open_fails() {
    struct FailingOpenMapper {
        id: usize,
        closes: Arc<AtomicUsize>,
    }

    impl RichMapFunction<i32, i32> for FailingOpenMapper {
        fn open(&mut self) -> Result<(), String> {
            if self.id == 1 {
                Err("second subtask failed to open".to_owned())
            } else {
                Ok(())
            }
        }

        fn map(&mut self, value: &i32) -> Result<i32, String> {
            Ok(*value)
        }

        fn close(&mut self) -> Result<(), String> {
            self.closes.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    let environment = ExecutionEnvironment::new();
    let closes = Arc::new(AtomicUsize::new(0));
    let factory_closes = Arc::clone(&closes);
    let ids = Arc::new(AtomicUsize::new(0));
    let factory_ids = Arc::clone(&ids);
    let stream = environment
        .from_collection(Vec::<i32>::new())
        .map_rich_with_task_edge(
            2,
            1,
            I32Serializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            move || FailingOpenMapper {
                id: factory_ids.fetch_add(1, Ordering::SeqCst),
                closes: Arc::clone(&factory_closes),
            },
        )
        .unwrap();
    let node_id = stream.node_id();
    let _output = stream.collect();

    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id: failed_node,
            stage: OperatorStage::Open,
            message,
            ..
        }) if failed_node == node_id && message.contains("second subtask failed to open")
    ));
    assert_eq!(closes.load(Ordering::SeqCst), 2);
}

#[test]
fn data_stream_task_edge_reports_route_callback_and_key_group_errors() {
    let environment = ExecutionEnvironment::new();
    let stream = environment
        .from_collection([1])
        .map_with_task_edge(
            1,
            1,
            I32Serializer,
            |_, _, _| Err::<TaskEdgeRoute, _>("route rejected"),
            |value| *value,
        )
        .unwrap();
    let route_node = stream.node_id();
    let _route_output = stream.collect();
    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == route_node && message.contains("route rejected")
    ));

    let environment = ExecutionEnvironment::new();
    let stream = environment
        .from_collection([1])
        .map_with_task_edge(
            1,
            1,
            I32Serializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0).with_key_group(3)),
            |value| *value,
        )
        .unwrap();
    let key_group_node = stream.node_id();
    let _key_group_output = stream.collect();
    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == key_group_node && message.contains("cannot carry key-group metadata")
    ));
}

#[test]
fn data_stream_task_edge_errors_report_route_serializer_and_callback_failures() {
    let environment = ExecutionEnvironment::new();
    let route_stream = environment
        .from_collection([1])
        .map_with_task_edge(
            2,
            1,
            I32Serializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::new(vec![1, 1])),
            |value| *value,
        )
        .unwrap();
    let route_node = route_stream.node_id();
    let _route_result = route_stream.collect();
    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == route_node && message.contains("more than once")
    ));

    let environment = ExecutionEnvironment::new();
    let serialization_stream = environment
        .from_collection([1, 7])
        .map_with_task_edge(
            1,
            1,
            RejectSevenSerializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            |value| *value,
        )
        .unwrap();
    let serialization_node = serialization_stream.node_id();
    let _serialization_result = serialization_stream.collect();
    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == serialization_node && message.contains("seven is not serializable")
    ));

    let environment = ExecutionEnvironment::new();
    let decoding_stream = environment
        .from_collection([1])
        .map_with_task_edge(
            1,
            1,
            RejectDecodeSerializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            |value| *value,
        )
        .unwrap();
    let decoding_node = decoding_stream.node_id();
    let _decoding_result = decoding_stream.collect();
    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(0),
            message,
            ..
        }) if node_id == decoding_node && message.contains("decode rejected")
    ));

    let environment = ExecutionEnvironment::new();
    let callback_stream = environment
        .from_collection([1, 2])
        .try_map_with_task_edge(
            1,
            1,
            I32Serializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            |value| {
                if *value == 2 {
                    Err("second record rejected")
                } else {
                    Ok(*value)
                }
            },
        )
        .unwrap();
    let callback_node = callback_stream.node_id();
    let _callback_result = callback_stream.collect();
    assert!(matches!(
        environment.execute(),
        Err(ExecutionError::OperatorFailed {
            node_id,
            stage: OperatorStage::Process,
            record_index: Some(1),
            message,
            ..
        }) if node_id == callback_node && message.contains("second record rejected")
    ));
}

#[test]
fn data_stream_task_edge_rejects_zero_parallelism_and_capacity_at_build_time() {
    let environment = ExecutionEnvironment::new();
    let source = environment.from_collection([1]);
    assert!(matches!(
        source.map_with_task_edge(
            0,
            1,
            I32Serializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            |value| *value,
        ),
        Err(TaskEdgeConfigurationError::ZeroTargetParallelism)
    ));
    assert!(matches!(
        source.map_with_task_edge(
            1,
            0,
            I32Serializer,
            |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            |value| *value,
        ),
        Err(TaskEdgeConfigurationError::ZeroBufferCapacity)
    ));
}

#[test]
fn data_stream_task_edge_finishes_empty_routes_for_every_target() {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection(Vec::<i32>::new())
        .map_with_task_edge(
            3,
            1,
            I32Serializer,
            |_, _, parallelism| Ok::<_, Infallible>(TaskEdgeRoute::all(parallelism)),
            |value| *value,
        )
        .unwrap()
        .collect();

    environment.execute().unwrap();
    assert!(result.values().unwrap().is_empty());
}

#[test]
fn task_edge_transforms_work_on_side_outputs_and_forward_watermarks() {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<i32>::new("late");
    let main = environment
        .from_elements([
            StreamElement::Record(StreamRecord::with_timestamp(1, 1)),
            StreamElement::Watermark(Watermark::new(9)),
            StreamElement::Record(StreamRecord::with_timestamp(7, 2)),
        ])
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(10, 0).unwrap())
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| previous + current);
    let result = main
        .get_side_output(&late_tag)
        .map_with_task_edge(
            2,
            1,
            I32Serializer,
            |_, _, parallelism| Ok::<_, Infallible>(TaskEdgeRoute::all(parallelism)),
            |value| value * 2,
        )
        .unwrap()
        .key_by(|_| ())
        .window(TumblingEventTimeWindows::new(100, 0).unwrap())
        .reduce(|previous, current| previous + current)
        .collect_records();

    environment.execute().unwrap();

    assert_eq!(
        result.values().unwrap(),
        vec![
            StreamRecord::with_timestamp(14, 99),
            StreamRecord::with_timestamp(14, 99),
        ]
    );
}

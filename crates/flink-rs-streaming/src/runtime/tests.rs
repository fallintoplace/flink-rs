// SPDX-License-Identifier: MIT OR Apache-2.0
use super::{
    ExecutionError, NodeTable, NodeTableSlots, OperatorStage, RecordAttributesCombiner,
    execute_bounded, execute_incremental_graph_with_dispatch, incremental_graph_order,
    is_single_source_single_sink_chain, normalize_polling_source_event, run_map, run_union,
    side_output_events,
};
use crate::graph::{
    ExecutableGraph, GraphBuilder, Operator, OperatorOutput, RuntimeEvent, RuntimeRecord,
    SharedValue, StreamNodeId,
};
use flink_rs_core::{LatencyMarker, RecordAttributes, Watermark, WatermarkStatus};
use std::sync::{Arc, Mutex};

type CollectedRecords = Arc<Mutex<Vec<(i32, Option<i64>)>>>;

fn side_output_graph() -> (ExecutableGraph, StreamNodeId) {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let side = builder.add_side_output::<i32, String>(source, "side".to_owned());
    builder.add_sink::<String>(
        side,
        Arc::new(|| Ok(())),
        Arc::new(|_| Ok(())),
        Arc::new(|| Ok(())),
    );
    (builder.executable_graph().unwrap(), side)
}

#[test]
fn bounded_rescale_uses_planned_input_parallelism_when_subtasks_are_empty() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>(
        "source",
        Arc::new(|| {
            Ok(vec![
                RuntimeEvent::Record(RuntimeRecord::new(Arc::new(7_i32), Some(1))),
                RuntimeEvent::Record(RuntimeRecord::new(Arc::new(8_i32), Some(2))),
            ])
        }),
    );
    let partitioned = builder.add_key_group_partition::<i32, i32>(
        source,
        std::any::type_name::<i32>(),
        4,
        4,
        Arc::new(|record| Ok((Arc::clone(&record.value), 0))),
    );
    let rescale = builder.add_rescale::<i32>(partitioned, 3);
    let received = Arc::new(Mutex::new(Vec::new()));
    let sink_received = Arc::clone(&received);
    builder.add_sink::<i32>(
        rescale,
        Arc::new(|| Ok(())),
        Arc::new(move |record| {
            sink_received
                .lock()
                .unwrap()
                .push((*record.value.downcast_ref::<i32>().unwrap(), record.subtask));
            Ok(())
        }),
        Arc::new(|| Ok(())),
    );
    let graph = builder.executable_graph().unwrap();

    execute_bounded(graph).unwrap();

    assert_eq!(*received.lock().unwrap(), vec![(7, 0), (8, 0)]);
}

#[test]
fn side_output_projection_rejects_a_mismatched_runtime_payload() {
    let (graph, side) = side_output_graph();
    let mut input = OperatorOutput::default();
    input.side_outputs.insert(
        "side".to_owned(),
        vec![RuntimeEvent::Record(RuntimeRecord::new(
            Arc::new(7_i32),
            Some(2),
        ))],
    );
    let error = side_output_events(&graph.nodes[&side], &input, "side")
        .err()
        .expect("projection should reject the wrong type");
    assert!(matches!(error, ExecutionError::OperatorFailed {
        node_id, stage: OperatorStage::Process, record_index: None, message, ..
    } if node_id == side && message.contains("side") && message.contains("String")));
}

#[test]
fn side_output_projection_checks_the_selected_port_and_keeps_control_events() {
    let (graph, side) = side_output_graph();
    let node = &graph.nodes[&side];
    let mut input = OperatorOutput::main(vec![
        RuntimeEvent::Record(RuntimeRecord::new(Arc::new(42_i32), Some(1))),
        RuntimeEvent::Watermark(Watermark::new(5)),
    ]);
    input.side_outputs.insert(
        "side".to_owned(),
        vec![
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new("selected".to_owned()), Some(2))),
            RuntimeEvent::Watermark(Watermark::new(5)),
        ],
    );
    let selected = side_output_events(node, &input, "side").unwrap();
    assert_eq!(selected.len(), 2);
    let RuntimeEvent::Record(record) = &selected[0] else {
        panic!("expected selected record");
    };
    assert_eq!(record.value.downcast_ref::<String>().unwrap(), "selected");
    assert_eq!(record.timestamp, Some(2));
    assert!(
        matches!(selected[1], RuntimeEvent::Watermark(watermark) if watermark == Watermark::new(5))
    );
    let absent = side_output_events(node, &input, "absent").unwrap();
    assert_eq!(absent.len(), 1);
    assert!(
        matches!(absent[0], RuntimeEvent::Watermark(watermark) if watermark == Watermark::new(5))
    );
}

fn linear_map_graph(collected: CollectedRecords) -> ExecutableGraph {
    let mut builder = GraphBuilder::new();
    let events = vec![
        RuntimeEvent::Record(RuntimeRecord::new(Arc::new(3), Some(10))),
        RuntimeEvent::Watermark(Watermark::new(10)),
        RuntimeEvent::Record(RuntimeRecord::new(Arc::new(8), Some(20))),
        RuntimeEvent::Watermark(Watermark::MAX),
    ];
    let source = builder.add_source::<i32>("source", Arc::new(move || Ok(events.clone())));
    let mapped = builder.add_map::<i32, i32>(
        source,
        Arc::new(|record| {
            let value = record.value.downcast_ref::<i32>().unwrap();
            Ok(Arc::new(value + 1) as SharedValue)
        }),
    );
    builder.add_sink::<i32>(
        mapped,
        Arc::new(|| Ok(())),
        Arc::new(move |record| {
            let value = *record.value.downcast_ref::<i32>().unwrap();
            collected.lock().unwrap().push((value, record.timestamp));
            Ok(())
        }),
        Arc::new(|| Ok(())),
    );
    builder.executable_graph().unwrap()
}

#[test]
fn linear_dispatch_matches_general_dispatch_for_records_and_control_events() {
    let general_records = Arc::new(Mutex::new(Vec::new()));
    let general_graph = linear_map_graph(Arc::clone(&general_records));
    let order = incremental_graph_order(&general_graph).unwrap();
    assert!(is_single_source_single_sink_chain(
        &order,
        &general_graph.nodes
    ));
    let general_report = execute_incremental_graph_with_dispatch(general_graph, false).unwrap();

    let linear_records = Arc::new(Mutex::new(Vec::new()));
    let linear_graph = linear_map_graph(Arc::clone(&linear_records));
    let linear_report = execute_incremental_graph_with_dispatch(linear_graph, true).unwrap();

    assert_eq!(linear_report, general_report);
    assert_eq!(
        *linear_records.lock().unwrap(),
        *general_records.lock().unwrap()
    );
    assert_eq!(
        *linear_records.lock().unwrap(),
        vec![(4, Some(10)), (9, Some(20))]
    );
}

#[test]
fn linear_dispatch_rejects_fanout_graphs() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let mapped =
        builder.add_map::<i32, i32>(source, Arc::new(|record| Ok(Arc::clone(&record.value))));
    builder.add_sink::<i32>(
        mapped,
        Arc::new(|| Ok(())),
        Arc::new(|_| Ok(())),
        Arc::new(|| Ok(())),
    );
    builder.add_sink::<i32>(
        mapped,
        Arc::new(|| Ok(())),
        Arc::new(|_| Ok(())),
        Arc::new(|| Ok(())),
    );
    let graph = builder.executable_graph().unwrap();
    let order = incremental_graph_order(&graph).unwrap();

    assert!(!is_single_source_single_sink_chain(&order, &graph.nodes));
}

#[test]
fn polling_source_events_reactivate_an_idle_source_before_forwarding() {
    let mut status = WatermarkStatus::Idle;
    let record = normalize_polling_source_event(
        RuntimeEvent::Record(RuntimeRecord::new(Arc::new(7), Some(12))),
        &mut status,
    );

    assert_eq!(status, WatermarkStatus::Active);
    assert!(matches!(
        record.as_slice(),
        [
            RuntimeEvent::WatermarkStatus(WatermarkStatus::Active),
            RuntimeEvent::Record(_)
        ]
    ));

    let mut status = WatermarkStatus::Idle;
    let watermark =
        normalize_polling_source_event(RuntimeEvent::Watermark(Watermark::new(20)), &mut status);

    assert_eq!(status, WatermarkStatus::Active);
    assert!(matches!(
        watermark.as_slice(),
        [
            RuntimeEvent::WatermarkStatus(WatermarkStatus::Active),
            RuntimeEvent::Watermark(value)
        ] if *value == Watermark::new(20)
    ));
}

#[test]
fn waits_for_all_inputs_before_emitting_false_backlog() {
    let mut combiner = RecordAttributesCombiner::new(2);

    assert_eq!(
        combiner.input_record_attributes(0, RecordAttributes::new(false)),
        None
    );
    assert_eq!(
        combiner.input_record_attributes(1, RecordAttributes::new(false)),
        Some(RecordAttributes::new(false))
    );
}

#[test]
fn emits_only_backlog_changes_across_active_inputs() {
    let mut combiner = RecordAttributesCombiner::new(2);

    assert_eq!(
        combiner.input_record_attributes(0, RecordAttributes::new(true)),
        Some(RecordAttributes::new(true))
    );
    assert_eq!(
        combiner.input_record_attributes(0, RecordAttributes::new(true)),
        None
    );
    assert_eq!(
        combiner.input_record_attributes(0, RecordAttributes::new(false)),
        None
    );
    assert_eq!(
        combiner.input_record_attributes(1, RecordAttributes::new(false)),
        Some(RecordAttributes::new(false))
    );
    assert_eq!(
        combiner.input_record_attributes(1, RecordAttributes::new(true)),
        Some(RecordAttributes::new(true))
    );
    assert_eq!(
        combiner.input_record_attributes(0, RecordAttributes::new(true)),
        None
    );
    assert_eq!(
        combiner.input_record_attributes(1, RecordAttributes::new(false)),
        None
    );
    assert_eq!(
        combiner.input_record_attributes(0, RecordAttributes::new(false)),
        Some(RecordAttributes::new(false))
    );
}

#[test]
fn map_preserves_latency_and_record_attribute_events() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let mapped = builder.add_map::<i32, i32>(
        source,
        Arc::new(|record| {
            let value = record.value.downcast_ref::<i32>().unwrap();
            Ok(Arc::new(value + 1) as SharedValue)
        }),
    );
    builder.add_sink::<i32>(
        mapped,
        Arc::new(|| Ok(())),
        Arc::new(|_| Ok(())),
        Arc::new(|| Ok(())),
    );
    let graph = builder.executable_graph().unwrap();
    let node = graph.nodes.get(&mapped).unwrap();
    let Operator::Map(mapper) = &node.operator else {
        unreachable!();
    };

    let marker = LatencyMarker::new(123, 456, 7);
    let attributes = RecordAttributes::new(true);
    let input = vec![
        RuntimeEvent::Record(RuntimeRecord::new(Arc::new(4), Some(17))),
        RuntimeEvent::LatencyMarker(marker),
        RuntimeEvent::RecordAttributes(attributes),
        RuntimeEvent::Watermark(Watermark::new(18)),
        RuntimeEvent::WatermarkStatus(WatermarkStatus::Idle),
    ];

    let output = run_map(node, &input, mapper).unwrap();

    assert_eq!(output.len(), 5);
    let RuntimeEvent::Record(record) = &output[0] else {
        panic!("the first output should be a record");
    };
    assert_eq!(*record.value.downcast_ref::<i32>().unwrap(), 5);
    assert_eq!(record.timestamp, Some(17));
    assert!(matches!(&output[1], RuntimeEvent::LatencyMarker(value) if *value == marker));
    assert!(matches!(&output[2], RuntimeEvent::RecordAttributes(value) if *value == attributes));
    assert!(matches!(&output[3], RuntimeEvent::Watermark(value) if *value == Watermark::new(18)));
    assert!(
        matches!(&output[4], RuntimeEvent::WatermarkStatus(value) if *value == WatermarkStatus::Idle)
    );
}

#[test]
fn union_forwards_latency_markers_and_combines_backlog_attributes() {
    let mut builder = GraphBuilder::new();
    let left = builder.add_source::<i32>("left", Arc::new(|| Ok(Vec::new())));
    let right = builder.add_source::<i32>("right", Arc::new(|| Ok(Vec::new())));
    let union = builder.add_union::<i32>(vec![left, right]);
    builder.add_sink::<i32>(
        union,
        Arc::new(|| Ok(())),
        Arc::new(|_| Ok(())),
        Arc::new(|| Ok(())),
    );
    let graph = builder.executable_graph().unwrap();
    let node = graph.nodes.get(&union).unwrap();
    let marker = LatencyMarker::new(123, 456, 7);
    let left_output = OperatorOutput::main(vec![
        RuntimeEvent::Record(RuntimeRecord::new(Arc::new(1), Some(10))),
        RuntimeEvent::RecordAttributes(RecordAttributes::new(true)),
        RuntimeEvent::LatencyMarker(marker),
        RuntimeEvent::RecordAttributes(RecordAttributes::new(false)),
    ]);
    let right_output = OperatorOutput::main(vec![
        RuntimeEvent::RecordAttributes(RecordAttributes::new(false)),
        RuntimeEvent::Record(RuntimeRecord::new(Arc::new(2), Some(20))),
    ]);

    let output = run_union(node, &[&left_output, &right_output]).unwrap();

    assert_eq!(output.len(), 5);
    let RuntimeEvent::Record(first) = &output[0] else {
        panic!("the first output should be a record");
    };
    assert_eq!(*first.value.downcast_ref::<i32>().unwrap(), 1);
    assert!(matches!(&output[1], RuntimeEvent::RecordAttributes(value) if value.is_backlog()));
    let RuntimeEvent::Record(second) = &output[2] else {
        panic!("the third output should be a record");
    };
    assert_eq!(*second.value.downcast_ref::<i32>().unwrap(), 2);
    assert!(matches!(&output[3], RuntimeEvent::LatencyMarker(value) if *value == marker));
    assert!(matches!(&output[4], RuntimeEvent::RecordAttributes(value) if !value.is_backlog()));
}

#[test]
fn node_table_uses_dense_slots_for_compact_node_ids() {
    let (graph, _) = side_output_graph();
    let order = incremental_graph_order(&graph).unwrap();
    let mut table = NodeTable::<usize>::for_order(&order);

    assert!(matches!(&table.slots, NodeTableSlots::Dense(slots) if slots.len() == order.len()));
    assert_eq!(table.insert(order[1].index(), 12), None);
    assert_eq!(table.get(order[1].index()), Some(&12));
    assert_eq!(table.get(order[0].index()), None);
    assert_eq!(table.insert(order[1].index(), 18), Some(12));
    *table.get_mut(order[1].index()).unwrap() += 1;
    assert_eq!(table.get(order[1].index()), Some(&19));
}

#[test]
fn node_table_uses_sparse_slots_when_node_ids_are_spread_out() {
    let mut table = NodeTable::<usize>::for_layout(2, Some(4));

    assert!(matches!(&table.slots, NodeTableSlots::Sparse(_)));
    assert_eq!(table.insert(4, 12), None);
    assert_eq!(table.get(4), Some(&12));
    assert_eq!(table.get(0), None);
    assert_eq!(table.insert(4, 18), Some(12));
    *table.get_mut(4).unwrap() += 1;
    assert_eq!(table.get(4), Some(&19));
}

#[test]
fn node_table_uses_sparse_slots_when_the_dense_length_would_overflow() {
    let mut table = NodeTable::<usize>::for_layout(1, Some(usize::MAX));

    assert!(matches!(&table.slots, NodeTableSlots::Sparse(_)));
    assert_eq!(table.insert(usize::MAX, 42), None);
    assert_eq!(table.get(usize::MAX), Some(&42));
}

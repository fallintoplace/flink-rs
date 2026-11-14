// SPDX-License-Identifier: MIT OR Apache-2.0
use super::*;

fn no_op_sink<T: 'static>(builder: &mut GraphBuilder, parent: StreamNodeId) -> StreamNodeId {
    builder.add_sink::<T>(
        parent,
        Arc::new(|| Ok(())),
        Arc::new(|_| Ok(())),
        Arc::new(|| Ok(())),
    )
}

fn validation_error(builder: &GraphBuilder) -> GraphValidationError {
    match builder.executable_graph() {
        Err(error) => error,
        Ok(_) => panic!("expected the graph to be rejected"),
    }
}

#[test]
fn graph_without_a_sink_is_rejected() {
    let mut builder = GraphBuilder::new();
    builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));

    assert_eq!(validation_error(&builder), GraphValidationError::NoSinks);
}

#[test]
fn graph_without_a_source_on_the_sink_path_is_rejected() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let union = builder.add_union::<i32>(vec![source, source]);
    no_op_sink::<i32>(&mut builder, union);
    builder.nodes[union.index()].parents = vec![union, union];

    assert_eq!(validation_error(&builder), GraphValidationError::NoSources);
}

#[test]
fn graph_with_a_cycle_is_rejected() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let union = builder.add_union::<i32>(vec![source, source]);
    let map = builder.add_map::<i32, i32>(
        union,
        Arc::new(|record| Ok(record.with_value(Arc::new(0_i32)))),
    );
    no_op_sink::<i32>(&mut builder, map);
    builder.nodes[union.index()].parents[1] = map;

    assert_eq!(validation_error(&builder), GraphValidationError::Cycle);
}

#[test]
fn graph_with_an_invalid_input_arity_is_rejected() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let map = builder.add_map::<i32, i64>(
        source,
        Arc::new(|record| Ok(record.with_value(Arc::new(0_i64)))),
    );
    no_op_sink::<i64>(&mut builder, map);
    builder.nodes[map.index()].parents.clear();

    assert_eq!(
        validation_error(&builder),
        GraphValidationError::InvalidInputArity {
            node_id: map,
            kind: StreamNodeKind::Map,
            expected: "exactly one input",
            actual: 0,
        }
    );
}

#[test]
fn graph_with_a_missing_input_node_is_rejected() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let sink = no_op_sink::<i32>(&mut builder, source);
    builder.nodes[sink.index()].parents[0] = StreamNodeId(usize::MAX);

    assert_eq!(
        validation_error(&builder),
        GraphValidationError::InvalidNodeId {
            node_id: StreamNodeId(usize::MAX),
        }
    );
}

#[test]
fn graph_with_a_mismatched_input_type_is_rejected() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let filter = builder.add_filter::<i32>(source, Arc::new(|_| Ok(true)));
    no_op_sink::<i32>(&mut builder, filter);
    builder.nodes[filter.index()].input_type_ids[0] = TypeId::of::<String>();
    builder.nodes[filter.index()].descriptor.input_types[0] = type_name::<String>();

    assert_eq!(
        validation_error(&builder),
        GraphValidationError::InputTypeMismatch {
            node_id: filter,
            input_index: 0,
            source_type: type_name::<i32>(),
            target_type: type_name::<String>(),
        }
    );
}

#[test]
fn side_output_selection_still_validates_its_parent_main_type() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let side = builder.add_side_output::<bool, String>(source, "side".to_owned());
    no_op_sink::<String>(&mut builder, side);
    assert_eq!(
        validation_error(&builder),
        GraphValidationError::InputTypeMismatch {
            node_id: side,
            input_index: 0,
            source_type: type_name::<i32>(),
            target_type: type_name::<bool>(),
        }
    );
}

#[test]
fn unused_conflicting_side_output_selections_do_not_affect_the_active_graph() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    builder.register_side_output::<String>(source, "side".to_owned());
    let active = builder.add_side_output::<i32, String>(source, "side".to_owned());
    no_op_sink::<String>(&mut builder, active);
    let unused = builder.add_side_output::<i32, bool>(source, "side".to_owned());
    let graph = builder.executable_graph().unwrap();
    assert!(graph.nodes.contains_key(&active));
    assert!(!graph.nodes.contains_key(&unused));
}

#[test]
fn graph_with_inconsistent_type_metadata_is_rejected() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let sink = no_op_sink::<i32>(&mut builder, source);
    builder.nodes[sink.index()].descriptor.input_types.clear();

    assert_eq!(
        validation_error(&builder),
        GraphValidationError::InvalidTypeMetadata { node_id: sink }
    );
}

#[test]
fn graph_with_an_inconsistent_type_name_is_rejected() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let filter = builder.add_filter::<i32>(source, Arc::new(|_| Ok(true)));
    no_op_sink::<i32>(&mut builder, filter);
    builder.nodes[filter.index()].descriptor.input_types[0] = type_name::<String>();

    assert_eq!(
        validation_error(&builder),
        GraphValidationError::InputTypeMismatch {
            node_id: filter,
            input_index: 0,
            source_type: type_name::<i32>(),
            target_type: type_name::<String>(),
        }
    );
}

#[test]
fn graph_with_a_node_id_mismatch_is_rejected() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let filter = builder.add_filter::<i32>(source, Arc::new(|_| Ok(true)));
    no_op_sink::<i32>(&mut builder, filter);
    builder.nodes[filter.index()].descriptor.id = StreamNodeId(99);

    assert_eq!(
        validation_error(&builder),
        GraphValidationError::NodeIdMismatch {
            expected: filter,
            actual: StreamNodeId(99),
        }
    );
}

#[test]
fn graph_with_a_mismatched_operator_implementation_is_rejected() {
    let mut builder = GraphBuilder::new();
    let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
    let filter = builder.add_filter::<i32>(source, Arc::new(|_| Ok(true)));
    no_op_sink::<i32>(&mut builder, filter);
    builder.nodes[filter.index()].operator =
        Operator::Map(Arc::new(|record| Ok(record.with_value(Arc::new(2_i32)))));

    assert_eq!(
        validation_error(&builder),
        GraphValidationError::OperatorKindMismatch { node_id: filter }
    );
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Separate keyed partition and window operator construction from general graph metadata.

use super::*;

impl GraphBuilder {
    pub(crate) fn add_key_by<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        output_type_name: &'static str,
        key_selector: MapFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "KeyBy".to_owned(),
            kind: StreamNodeKind::KeyBy,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(output_type_name),
            operator: Operator::Map(key_selector),
        })
    }

    pub(crate) fn add_key_group_partition<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        output_type_name: &'static str,
        parallelism: usize,
        max_parallelism: usize,
        assign_subtask: MapFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: format!("KeyGroupPartition(p={parallelism}, max={max_parallelism})"),
            kind: StreamNodeKind::KeyGroupPartition,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(output_type_name),
            operator: Operator::Map(assign_subtask),
        })
    }

    pub(crate) fn add_reduce<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        reducer: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "KeyedReduce".to_owned(),
            kind: StreamNodeKind::Reduce,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![input_type_name],
            output_type: Some(type_name::<O>()),
            operator: Operator::Reduce(reducer),
        })
    }

    pub(crate) fn add_window_reduce<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        reducer: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "WindowReduce".to_owned(),
            kind: StreamNodeKind::WindowReduce,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![input_type_name],
            output_type: Some(type_name::<O>()),
            operator: Operator::WindowReduce(reducer),
        })
    }

    pub(crate) fn add_window_aggregate<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        aggregate: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "WindowAggregate".to_owned(),
            kind: StreamNodeKind::WindowAggregate,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![input_type_name],
            output_type: Some(type_name::<O>()),
            operator: Operator::WindowReduce(aggregate),
        })
    }
}

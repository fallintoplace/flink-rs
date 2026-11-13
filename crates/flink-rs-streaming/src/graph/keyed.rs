// SPDX-License-Identifier: MIT OR Apache-2.0
//! Separate keyed partition and window operator construction from general graph metadata.

use super::*;

impl GraphBuilder {
    fn add_key_routing<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        name: String,
        kind: StreamNodeKind,
        output_type_name: &'static str,
        selector: MapFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name,
            kind,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(output_type_name),
            operator: Operator::Map(selector),
        })
    }

    pub(crate) fn add_key_by<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        output_type_name: &'static str,
        key_selector: MapFn,
    ) -> StreamNodeId {
        self.add_key_routing::<I, O>(
            parent,
            "KeyBy".to_owned(),
            StreamNodeKind::KeyBy,
            output_type_name,
            key_selector,
        )
    }

    pub(crate) fn add_key_group_partition<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        output_type_name: &'static str,
        parallelism: usize,
        max_parallelism: usize,
        assign_subtask: MapFn,
    ) -> StreamNodeId {
        self.add_key_routing::<I, O>(
            parent,
            format!("KeyGroupPartition(p={parallelism}, max={max_parallelism})"),
            StreamNodeKind::KeyGroupPartition,
            output_type_name,
            assign_subtask,
        )
    }

    fn add_stateful_unary<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        name: &str,
        kind: StreamNodeKind,
        input_type_name: &'static str,
        operator: Operator,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.to_owned(),
            kind,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![input_type_name],
            output_type: Some(type_name::<O>()),
            operator,
        })
    }

    pub(crate) fn add_reduce<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        reducer: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_stateful_unary::<I, O>(
            parent,
            "KeyedReduce",
            StreamNodeKind::Reduce,
            input_type_name,
            Operator::Reduce(reducer),
        )
    }

    pub(crate) fn add_window_reduce<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        reducer: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_stateful_unary::<I, O>(
            parent,
            "WindowReduce",
            StreamNodeKind::WindowReduce,
            input_type_name,
            Operator::WindowReduce(reducer),
        )
    }

    pub(crate) fn add_window_aggregate<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        aggregate: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_stateful_unary::<I, O>(
            parent,
            "WindowAggregate",
            StreamNodeKind::WindowAggregate,
            input_type_name,
            Operator::WindowReduce(aggregate),
        )
    }

    pub(crate) fn add_window_process<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        process: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_stateful_unary::<I, O>(
            parent,
            "WindowProcess",
            StreamNodeKind::WindowProcess,
            input_type_name,
            Operator::WindowReduce(process),
        )
    }
}

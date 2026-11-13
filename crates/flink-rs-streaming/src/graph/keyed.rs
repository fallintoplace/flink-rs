// SPDX-License-Identifier: MIT OR Apache-2.0
//! Separate keyed, process, and window operator construction from graph metadata.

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

    pub(crate) fn add_keyed_process<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        input_type_name: &'static str,
        process: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_stateful_unary::<I, O>(
            parent,
            "KeyedProcess",
            StreamNodeKind::KeyedProcess,
            input_type_name,
            Operator::KeyedProcess(process),
        )
    }

    pub(crate) fn add_keyed_co_process<I1: 'static, I2: 'static, O: 'static>(
        &mut self,
        first_parent: StreamNodeId,
        second_parent: StreamNodeId,
        first_input_type_name: &'static str,
        second_input_type_name: &'static str,
        process: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "KeyedCoProcess".to_owned(),
            kind: StreamNodeKind::KeyedCoProcess,
            parents: vec![first_parent, second_parent],
            input_type_ids: vec![TypeId::of::<I1>(), TypeId::of::<I2>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![first_input_type_name, second_input_type_name],
            output_type: Some(type_name::<O>()),
            operator: Operator::KeyedCoProcess(process),
        })
    }

    pub(crate) fn add_interval_join<I1: 'static, I2: 'static, O: 'static>(
        &mut self,
        first_parent: StreamNodeId,
        second_parent: StreamNodeId,
        first_input_type_name: &'static str,
        second_input_type_name: &'static str,
        join: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "IntervalJoin".to_owned(),
            kind: StreamNodeKind::IntervalJoin,
            parents: vec![first_parent, second_parent],
            input_type_ids: vec![TypeId::of::<I1>(), TypeId::of::<I2>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![first_input_type_name, second_input_type_name],
            output_type: Some(type_name::<O>()),
            operator: Operator::IntervalJoin(join),
        })
    }

    pub(crate) fn add_co_process<I1: 'static, I2: 'static, O: 'static>(
        &mut self,
        first_parent: StreamNodeId,
        second_parent: StreamNodeId,
        process: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "CoProcess".to_owned(),
            kind: StreamNodeKind::CoProcess,
            parents: vec![first_parent, second_parent],
            input_type_ids: vec![TypeId::of::<I1>(), TypeId::of::<I2>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I1>(), type_name::<I2>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::CoProcess(process),
        })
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
}

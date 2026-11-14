// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep side outputs, unions, and terminal sinks together.

use super::*;

impl GraphBuilder {
    pub(crate) fn add_side_output<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        tag_id: String,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: format!("SideOutput({tag_id})"),
            kind: StreamNodeKind::SideOutput,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::SideOutput(tag_id),
        })
    }

    pub(crate) fn add_union<T: 'static>(&mut self, parents: Vec<StreamNodeId>) -> StreamNodeId {
        let input_type_ids = vec![TypeId::of::<T>(); parents.len()];
        let input_types = vec![type_name::<T>(); parents.len()];
        self.add_node(NodeSpec {
            name: "Union".to_owned(),
            kind: StreamNodeKind::Union,
            parents,
            input_type_ids,
            output_type_id: Some(TypeId::of::<T>()),
            input_types,
            output_type: Some(type_name::<T>()),
            operator: Operator::Union,
        })
    }

    pub(crate) fn add_sink<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        open: SinkOpenFn,
        invoke: SinkFn,
        close: SinkCloseFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "Sink".to_owned(),
            kind: StreamNodeKind::Sink,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<T>()],
            output_type_id: None,
            input_types: vec![type_name::<T>()],
            output_type: None,
            operator: Operator::Sink {
                open,
                invoke,
                close,
            },
        })
    }

    pub(crate) fn add_parallel_sink<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        factory: SinkFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "Sink".to_owned(),
            kind: StreamNodeKind::Sink,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<T>()],
            output_type_id: None,
            input_types: vec![type_name::<T>()],
            output_type: None,
            operator: Operator::ParallelSink(factory),
        })
    }
}

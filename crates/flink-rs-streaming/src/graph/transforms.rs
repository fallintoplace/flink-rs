// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep map, flat-map, filter, and rich transform construction together.

use super::*;

impl GraphBuilder {
    // Unary transformations all carry one typed input and one typed output.
    fn add_typed_unary<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        name: &str,
        kind: StreamNodeKind,
        operator: Operator,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.to_owned(),
            kind,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator,
        })
    }

    pub(crate) fn add_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        map: MapFn,
    ) -> StreamNodeId {
        self.add_typed_unary::<I, O>(parent, "Map", StreamNodeKind::Map, Operator::Map(map))
    }

    pub(crate) fn add_flat_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        flat_map: FlatMapFn,
    ) -> StreamNodeId {
        self.add_typed_unary::<I, O>(
            parent,
            "FlatMap",
            StreamNodeKind::FlatMap,
            Operator::FlatMap(flat_map),
        )
    }

    pub(crate) fn add_filter<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        filter: FilterFn,
    ) -> StreamNodeId {
        self.add_typed_unary::<T, T>(
            parent,
            "Filter",
            StreamNodeKind::Filter,
            Operator::Filter(filter),
        )
    }

    pub(crate) fn add_rich_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        map: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_typed_unary::<I, O>(
            parent,
            "RichMap",
            StreamNodeKind::Map,
            Operator::RichMap(map),
        )
    }

    pub(crate) fn add_rich_flat_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        flat_map: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_typed_unary::<I, O>(
            parent,
            "RichFlatMap",
            StreamNodeKind::FlatMap,
            Operator::RichFlatMap(flat_map),
        )
    }

    pub(crate) fn add_rich_filter<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        filter: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_typed_unary::<T, T>(
            parent,
            "RichFilter",
            StreamNodeKind::Filter,
            Operator::RichFilter(filter),
        )
    }

    pub(crate) fn add_task_edge_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        output_parallelism: usize,
        map: IncrementalFactoryFn,
    ) -> StreamNodeId {
        let node_id = self.add_typed_unary::<I, O>(
            parent,
            "TaskEdgeMap",
            StreamNodeKind::Map,
            Operator::RichMap(map),
        );
        self.set_output_parallelism(node_id, output_parallelism);
        node_id
    }

    pub(crate) fn add_task_edge_flat_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        output_parallelism: usize,
        flat_map: IncrementalFactoryFn,
    ) -> StreamNodeId {
        let node_id = self.add_typed_unary::<I, O>(
            parent,
            "TaskEdgeFlatMap",
            StreamNodeKind::FlatMap,
            Operator::RichFlatMap(flat_map),
        );
        self.set_output_parallelism(node_id, output_parallelism);
        node_id
    }

    pub(crate) fn add_task_edge_filter<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        output_parallelism: usize,
        filter: IncrementalFactoryFn,
    ) -> StreamNodeId {
        let node_id = self.add_typed_unary::<T, T>(
            parent,
            "TaskEdgeFilter",
            StreamNodeKind::Filter,
            Operator::RichFilter(filter),
        );
        self.set_output_parallelism(node_id, output_parallelism);
        node_id
    }
}

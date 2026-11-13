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

    fn add_typed_binary<I1: 'static, I2: 'static, O: 'static>(
        &mut self,
        first_parent: StreamNodeId,
        second_parent: StreamNodeId,
        name: &str,
        kind: StreamNodeKind,
        operator: Operator,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.to_owned(),
            kind,
            parents: vec![first_parent, second_parent],
            input_type_ids: vec![TypeId::of::<I1>(), TypeId::of::<I2>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I1>(), type_name::<I2>()],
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

    pub(crate) fn add_co_map<I1: 'static, I2: 'static, O: 'static>(
        &mut self,
        first_parent: StreamNodeId,
        second_parent: StreamNodeId,
        first: MapFn,
        second: MapFn,
    ) -> StreamNodeId {
        self.add_typed_binary::<I1, I2, O>(
            first_parent,
            second_parent,
            "CoMap",
            StreamNodeKind::CoMap,
            Operator::CoMap { first, second },
        )
    }

    pub(crate) fn add_co_flat_map<I1: 'static, I2: 'static, O: 'static>(
        &mut self,
        first_parent: StreamNodeId,
        second_parent: StreamNodeId,
        first: FlatMapFn,
        second: FlatMapFn,
    ) -> StreamNodeId {
        self.add_typed_binary::<I1, I2, O>(
            first_parent,
            second_parent,
            "CoFlatMap",
            StreamNodeKind::CoFlatMap,
            Operator::CoFlatMap { first, second },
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

    pub(crate) fn add_process<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        process: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_typed_unary::<I, O>(
            parent,
            "Process",
            StreamNodeKind::Process,
            Operator::Process(process),
        )
    }
}

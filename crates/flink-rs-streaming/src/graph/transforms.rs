// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep map, flat-map, filter, and rich transform construction together.

use super::*;

impl GraphBuilder {
    pub(crate) fn add_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        map: MapFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "Map".to_owned(),
            kind: StreamNodeKind::Map,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::Map(map),
        })
    }

    pub(crate) fn add_flat_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        flat_map: FlatMapFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "FlatMap".to_owned(),
            kind: StreamNodeKind::FlatMap,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::FlatMap(flat_map),
        })
    }

    pub(crate) fn add_filter<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        filter: FilterFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "Filter".to_owned(),
            kind: StreamNodeKind::Filter,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<T>()],
            output_type_id: Some(TypeId::of::<T>()),
            input_types: vec![type_name::<T>()],
            output_type: Some(type_name::<T>()),
            operator: Operator::Filter(filter),
        })
    }

    pub(crate) fn add_rich_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        map: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "RichMap".to_owned(),
            kind: StreamNodeKind::Map,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::RichMap(map),
        })
    }

    pub(crate) fn add_rich_flat_map<I: 'static, O: 'static>(
        &mut self,
        parent: StreamNodeId,
        flat_map: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "RichFlatMap".to_owned(),
            kind: StreamNodeKind::FlatMap,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<I>()],
            output_type_id: Some(TypeId::of::<O>()),
            input_types: vec![type_name::<I>()],
            output_type: Some(type_name::<O>()),
            operator: Operator::RichFlatMap(flat_map),
        })
    }

    pub(crate) fn add_rich_filter<T: 'static>(
        &mut self,
        parent: StreamNodeId,
        filter: IncrementalFactoryFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: "RichFilter".to_owned(),
            kind: StreamNodeKind::Filter,
            parents: vec![parent],
            input_type_ids: vec![TypeId::of::<T>()],
            output_type_id: Some(TypeId::of::<T>()),
            input_types: vec![type_name::<T>()],
            output_type: Some(type_name::<T>()),
            operator: Operator::RichFilter(filter),
        })
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Group source registration and source type metadata in one module.

use super::*;

impl GraphBuilder {
    pub(crate) fn add_source<T: 'static>(
        &mut self,
        name: impl Into<String>,
        source: SourceFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.into(),
            kind: StreamNodeKind::Source,
            parents: Vec::new(),
            input_type_ids: Vec::new(),
            output_type_id: Some(TypeId::of::<T>()),
            input_types: Vec::new(),
            output_type: Some(type_name::<T>()),
            operator: Operator::Source(source),
        })
    }

    pub(crate) fn add_iterator_source<T: 'static>(
        &mut self,
        name: impl Into<String>,
        source: IteratorSourceFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.into(),
            kind: StreamNodeKind::Source,
            parents: Vec::new(),
            input_type_ids: Vec::new(),
            output_type_id: Some(TypeId::of::<T>()),
            input_types: Vec::new(),
            output_type: Some(type_name::<T>()),
            operator: Operator::IteratorSource(source),
        })
    }

    pub(crate) fn add_polling_source<T: 'static>(
        &mut self,
        name: impl Into<String>,
        source: PollingSourceFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.into(),
            kind: StreamNodeKind::Source,
            parents: Vec::new(),
            input_type_ids: Vec::new(),
            output_type_id: Some(TypeId::of::<T>()),
            input_types: Vec::new(),
            output_type: Some(type_name::<T>()),
            operator: Operator::PollingSource(source),
        })
    }

    pub(crate) fn add_rich_bounded_source<T: 'static>(
        &mut self,
        name: impl Into<String>,
        source: RichSourceFn,
    ) -> StreamNodeId {
        self.add_node(NodeSpec {
            name: name.into(),
            kind: StreamNodeKind::Source,
            parents: Vec::new(),
            input_type_ids: Vec::new(),
            output_type_id: Some(TypeId::of::<T>()),
            input_types: Vec::new(),
            output_type: Some(type_name::<T>()),
            operator: Operator::RichBoundedSource(source),
        })
    }
}

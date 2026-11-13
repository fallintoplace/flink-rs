// SPDX-License-Identifier: MIT OR Apache-2.0
//! Graph validation and topological ordering, separate from graph construction.

use super::*;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};

impl GraphBuilder {
    fn topological_sort(
        active_ids: &[StreamNodeId],
        mut indegree: Vec<usize>,
        children: &[Vec<StreamNodeId>],
    ) -> Result<Vec<StreamNodeId>, GraphValidationError> {
        let mut ready = BinaryHeap::new();
        for node_id in active_ids {
            if indegree[node_id.0] == 0 {
                ready.push(Reverse(node_id.0));
            }
        }
        let mut topological_order = Vec::with_capacity(active_ids.len());
        while let Some(Reverse(node_index)) = ready.pop() {
            let node_id = StreamNodeId(node_index);
            topological_order.push(node_id);
            for child in &children[node_index] {
                indegree[child.0] -= 1;
                if indegree[child.0] == 0 {
                    ready.push(Reverse(child.0));
                }
            }
        }
        if topological_order.len() != active_ids.len() {
            return Err(GraphValidationError::Cycle);
        }

        Ok(topological_order)
    }

    fn sink_reachable_nodes(&self) -> Result<HashSet<StreamNodeId>, GraphValidationError> {
        let sinks = self
            .nodes
            .iter()
            .filter(|node| node.descriptor.kind == StreamNodeKind::Sink)
            .map(|node| node.descriptor.id)
            .collect::<Vec<_>>();
        if sinks.is_empty() {
            return Err(GraphValidationError::NoSinks);
        }

        // Flink translates only transformations that are reachable from a sink.
        let mut active = HashSet::new();
        let mut pending = sinks;
        while let Some(node_id) = pending.pop() {
            let Some(node) = self.nodes.get(node_id.0) else {
                return Err(GraphValidationError::InvalidNodeId { node_id });
            };
            if !active.insert(node_id) {
                continue;
            }
            pending.extend(node.parents.iter().copied());
        }

        Ok(active)
    }

    pub(crate) fn executable_graph(&self) -> Result<ExecutableGraph, GraphValidationError> {
        let active = self.sink_reachable_nodes()?;

        let mut active_ids = active.iter().copied().collect::<Vec<_>>();
        active_ids.sort_unstable();

        let mut source_count = 0;
        let mut selected_side_output_types = HashMap::new();
        let mut indegree = vec![0usize; self.nodes.len()];
        let mut children = vec![Vec::new(); self.nodes.len()];
        for node_id in &active_ids {
            let node = &self.nodes[node_id.0];
            validate_node_descriptor(*node_id, node)?;
            if node.descriptor.kind == StreamNodeKind::Source {
                source_count += 1;
            }
            if let Operator::SideOutput(tag_id) = &node.operator {
                let Some(output_type) = node.output_type_id else {
                    return Err(GraphValidationError::InvalidTypeMetadata { node_id: *node_id });
                };
                let output_name = node.descriptor.output_type.unwrap_or("unknown");
                let selected = selected_side_output_types
                    .entry((node.parents[0], tag_id.as_str()))
                    .or_insert_with(|| {
                        self.side_output_types
                            .get(&(node.parents[0], tag_id.clone()))
                            .copied()
                            .unwrap_or((output_type, output_name))
                    });
                if *selected != (output_type, output_name) {
                    return Err(GraphValidationError::SideOutputTypeMismatch {
                        node_id: *node_id,
                        tag_id: tag_id.clone(),
                        source_type: selected.1,
                        target_type: output_name,
                    });
                }
            }

            for (input_index, parent_id) in node.parents.iter().copied().enumerate() {
                let Some(parent) = self.nodes.get(parent_id.0) else {
                    return Err(GraphValidationError::InvalidNodeId { node_id: parent_id });
                };
                let Some(source_type) = parent.output_type_id else {
                    return Err(GraphValidationError::InputTypeMismatch {
                        node_id: *node_id,
                        input_index,
                        source_type: "sink output",
                        target_type: node
                            .descriptor
                            .input_types
                            .get(input_index)
                            .copied()
                            .unwrap_or("unknown"),
                    });
                };
                let source_type_name = parent.descriptor.output_type.unwrap_or("unknown");
                let target_type_name = node
                    .descriptor
                    .input_types
                    .get(input_index)
                    .copied()
                    .unwrap_or("unknown");
                if !active.contains(&parent_id) {
                    return Err(GraphValidationError::InvalidNodeId { node_id: parent_id });
                }
                if node.input_type_ids.get(input_index) != Some(&source_type)
                    || source_type_name != target_type_name
                {
                    return Err(GraphValidationError::InputTypeMismatch {
                        node_id: *node_id,
                        input_index,
                        source_type: source_type_name,
                        target_type: target_type_name,
                    });
                }
                indegree[node_id.0] += 1;
                children[parent_id.0].push(*node_id);
            }
        }
        if source_count == 0 {
            return Err(GraphValidationError::NoSources);
        }

        let topological_order = Self::topological_sort(&active_ids, indegree, &children)?;

        let graph_nodes = active_ids
            .iter()
            .map(|node_id| self.nodes[node_id.0].descriptor.clone())
            .collect();
        let graph_edges = active_ids
            .iter()
            .flat_map(|target_id| {
                self.nodes[target_id.0]
                    .parents
                    .iter()
                    .copied()
                    .enumerate()
                    .map(|(input_index, source)| StreamEdge {
                        source,
                        target: *target_id,
                        input_index,
                    })
            })
            .collect();
        let graph = StreamGraph {
            nodes: graph_nodes,
            edges: graph_edges,
        };
        let plan = ExecutionPlan {
            graph,
            topological_order,
        };
        let mut nodes: HashMap<StreamNodeId, OperatorNode> = active_ids
            .iter()
            .map(|node_id| (*node_id, self.nodes[node_id.0].clone()))
            .collect();

        for node_id in &active_ids {
            let node = &self.nodes[node_id.0];
            let Operator::SideOutput(tag_id) = &node.operator else {
                continue;
            };
            let producer = nodes
                .get_mut(&node.parents[0])
                .expect("active side output has an active producer");
            if !producer.side_output_tags.contains(tag_id) {
                producer.side_output_tags.push(tag_id.clone());
            }
        }

        Ok(ExecutableGraph { plan, nodes })
    }
}

fn validate_node_descriptor(
    node_id: StreamNodeId,
    node: &OperatorNode,
) -> Result<(), GraphValidationError> {
    if node.descriptor.id != node_id {
        return Err(GraphValidationError::NodeIdMismatch {
            expected: node_id,
            actual: node.descriptor.id,
        });
    }
    let input_arity = node.descriptor.kind.input_arity();
    if !input_arity.accepts(node.parents.len()) {
        return Err(GraphValidationError::InvalidInputArity {
            node_id,
            kind: node.descriptor.kind,
            expected: input_arity.description(),
            actual: node.parents.len(),
        });
    }
    if !operator_matches_kind(node.descriptor.kind, &node.operator) {
        return Err(GraphValidationError::OperatorKindMismatch { node_id });
    }
    if node.input_types_len() != node.parents.len()
        || node.input_type_ids.len() != node.parents.len()
        || node.output_type_id.is_some() != node.descriptor.output_type.is_some()
    {
        return Err(GraphValidationError::InvalidTypeMetadata { node_id });
    }
    Ok(())
}

impl OperatorNode {
    fn input_types_len(&self) -> usize {
        self.descriptor.input_types.len()
    }
}

fn operator_matches_kind(kind: StreamNodeKind, operator: &Operator) -> bool {
    matches!(
        (kind, operator),
        (StreamNodeKind::Source, Operator::Source(_))
            | (StreamNodeKind::Source, Operator::IteratorSource(_))
            | (StreamNodeKind::Source, Operator::PollingSource(_))
            | (StreamNodeKind::Source, Operator::RichBoundedSource(_))
            | (StreamNodeKind::Map, Operator::Map(_))
            | (StreamNodeKind::Map, Operator::RichMap(_))
            | (StreamNodeKind::FlatMap, Operator::FlatMap(_))
            | (StreamNodeKind::FlatMap, Operator::RichFlatMap(_))
            | (StreamNodeKind::Filter, Operator::Filter(_))
            | (StreamNodeKind::Filter, Operator::RichFilter(_))
            | (StreamNodeKind::KeyBy, Operator::Map(_))
            | (StreamNodeKind::KeyGroupPartition, Operator::Map(_))
            | (StreamNodeKind::Reduce, Operator::Reduce(_))
            | (StreamNodeKind::WindowReduce, Operator::WindowReduce(_))
            | (StreamNodeKind::WindowAggregate, Operator::WindowReduce(_))
            | (StreamNodeKind::WindowProcess, Operator::WindowReduce(_))
            | (StreamNodeKind::SideOutput, Operator::SideOutput(_))
            | (StreamNodeKind::Union, Operator::Union)
            | (StreamNodeKind::Sink, Operator::Sink { .. })
    )
}

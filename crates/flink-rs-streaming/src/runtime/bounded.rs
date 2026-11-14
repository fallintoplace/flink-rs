// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keep bounded graph execution separate from polling runtime state.

use super::*;

pub(super) fn execute_bounded(graph: ExecutableGraph) -> Result<ExecutionReport, ExecutionError> {
    let ExecutableGraph { plan, nodes } = graph;
    let mut outputs = HashMap::<StreamNodeId, OperatorOutput>::with_capacity(nodes.len());
    let mut metrics = Vec::with_capacity(plan.topological_order().len());
    let parallelism_by_node = subtask_parallelism(plan.topological_order(), &nodes);

    for node_id in plan.topological_order() {
        let node = nodes
            .get(node_id)
            .expect("validated execution plans only reference present nodes");
        let input_outputs = node
            .parents
            .iter()
            .map(|input_id| {
                outputs.get(input_id).ok_or(ExecutionError::MissingInput {
                    node_id: *node_id,
                    input_id: *input_id,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        let records_in = bounded_records_in(node, &input_outputs)?;

        let input_parallelism = node
            .parents
            .first()
            .and_then(|input_id| parallelism_by_node.get(input_id))
            .copied()
            .unwrap_or(1);
        let output = dispatch_bounded_operator(node, &input_outputs, input_parallelism)?;

        metrics.push(NodeMetrics {
            node_id: *node_id,
            records_in,
            records_out: record_count(&output.main),
            late_records_dropped: output.late_records_dropped,
        });
        outputs.insert(*node_id, output);
    }

    Ok(ExecutionReport {
        plan,
        node_metrics: metrics,
    })
}

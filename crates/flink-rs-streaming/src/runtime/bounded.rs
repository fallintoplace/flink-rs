// SPDX-License-Identifier: MIT OR Apache-2.0
//! Separate batch fallback execution from incremental graph orchestration.

use super::*;

pub(super) fn execute_bounded(graph: ExecutableGraph) -> Result<ExecutionReport, ExecutionError> {
    let ExecutableGraph { plan, nodes } = graph;
    let mut outputs = HashMap::<StreamNodeId, OperatorOutput>::with_capacity(nodes.len());
    let mut metrics = Vec::with_capacity(plan.topological_order().len());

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
        let records_in = if let Operator::SideOutput(tag_id) = &node.operator {
            record_count(&side_output_events(input_outputs[0], tag_id))
        } else {
            input_outputs
                .iter()
                .try_fold(0usize, |total, output| {
                    total.checked_add(record_count(&output.main))
                })
                .ok_or(ExecutionError::RecordCountOverflow { node_id: *node_id })?
        };

        let output = match &node.operator {
            Operator::Source(source) => OperatorOutput::main(run_source(node, source)?),
            Operator::IteratorSource(source) => {
                let events =
                    callback(
                        node,
                        OperatorStage::Process,
                        None,
                        || Ok(source().collect()),
                    )?;
                OperatorOutput::main(finish_bounded_source(events))
            }
            Operator::RichBoundedSource(source) => {
                OperatorOutput::main(run_rich_bounded_source(node, source)?)
            }
            Operator::PollingSource(_) => {
                return Err(ExecutionError::UnsupportedPollingGraph {
                    reason: "polling sources require the incremental polling executor",
                });
            }
            Operator::Map(mapper) => {
                OperatorOutput::main(run_map(node, &input_outputs[0].main, mapper)?)
            }
            Operator::FlatMap(mapper) => {
                OperatorOutput::main(run_flat_map(node, &input_outputs[0].main, mapper)?)
            }
            Operator::Filter(predicate) => {
                OperatorOutput::main(run_filter(node, &input_outputs[0].main, predicate)?)
            }
            Operator::Reduce(reducer)
            | Operator::WindowReduce(reducer)
            | Operator::RichMap(reducer)
            | Operator::RichFlatMap(reducer)
            | Operator::RichFilter(reducer) => {
                run_incremental_batch(node, &input_outputs[0].main, reducer)?
            }
            Operator::SideOutput(tag_id) => {
                OperatorOutput::main(side_output_events(input_outputs[0], tag_id))
            }
            Operator::Union => OperatorOutput::main(run_union(node, &input_outputs)?),
            Operator::Sink {
                open,
                invoke,
                close,
            } => {
                run_sink(node, &input_outputs[0].main, open, invoke, close)?;
                OperatorOutput::default()
            }
        };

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

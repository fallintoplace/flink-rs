// SPDX-License-Identifier: MIT OR Apache-2.0
//! Group source, operator, and sink opening, closing, and cleanup error handling.

use super::*;

pub(super) fn close_sources(
    sources: &mut [IncrementalSourceState],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Vec<ExecutionError> {
    let mut errors = Vec::new();
    for source in sources {
        if let Err(error) = close_source(source, nodes) {
            errors.push(error);
        }
    }
    errors
}

pub(super) fn open_sources(
    sources: &mut [IncrementalSourceState],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<(), ExecutionError> {
    for source in sources {
        let node = nodes
            .get(&source.node_id)
            .expect("validated incremental source node");
        callback(node, OperatorStage::Open, None, || source.source.open())?;
    }
    Ok(())
}

pub(super) fn run_rich_bounded_sources(
    sources: &mut [IncrementalSourceState],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<(), ExecutionError> {
    for source in sources {
        if !matches!(&source.source, IncrementalSource::RichBounded(_)) {
            continue;
        }
        let node = nodes
            .get(&source.node_id)
            .expect("validated incremental source node");
        let run = match &mut source.source {
            IncrementalSource::RichBounded(rich_source) => {
                callback(node, OperatorStage::Process, None, || rich_source.run())
            }
            IncrementalSource::Polling(_)
            | IncrementalSource::Bounded { .. }
            | IncrementalSource::Iterator { .. } => {
                unreachable!("checked rich bounded source variant")
            }
        };
        let close = close_source(source, nodes);
        let events = with_cleanup_failures(run, close.err().into_iter().collect())?;
        source.source = IncrementalSource::Bounded {
            events: finish_bounded_source(events),
            next_event: 0,
        };
    }
    Ok(())
}

pub(super) fn open_incremental_operators(
    order: &[StreamNodeId],
    operators: &mut IncrementalOperators,
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<Vec<StreamNodeId>, ExecutionError> {
    let mut opened = Vec::new();
    for node_id in order {
        let Some(operator) = operators.get_mut(node_id.index()) else {
            continue;
        };
        let node = nodes
            .get(node_id)
            .expect("validated stateful operator node");
        let open_result = callback(node, OperatorStage::Open, None, || operator.open());
        if let Err(error) = open_result {
            return Err(combine_failures(
                error,
                close_incremental_operators(&opened, operators, nodes),
            ));
        }
        opened.push(*node_id);
    }
    Ok(opened)
}

pub(super) fn close_incremental_operators(
    opened: &[StreamNodeId],
    operators: &mut IncrementalOperators,
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Vec<ExecutionError> {
    let mut errors = Vec::new();
    for node_id in opened.iter().rev() {
        let node = nodes
            .get(node_id)
            .expect("validated stateful operator node");
        let operator = operators
            .get_mut(node_id.index())
            .expect("opened stateful operator is still initialized");
        if let Err(error) = callback(node, OperatorStage::Close, None, || operator.close()) {
            errors.push(error);
        }
    }
    errors
}

pub(super) fn close_source(
    source: &mut IncrementalSourceState,
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<(), ExecutionError> {
    if source.closed {
        return Ok(());
    }
    source.closed = true;
    let node = nodes
        .get(&source.node_id)
        .expect("validated incremental source node");
    callback(node, OperatorStage::Close, None, || source.source.close())
}

pub(super) fn open_incremental_sinks(
    sink_ids: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut IncrementalOperators,
) -> Result<Vec<StreamNodeId>, ExecutionError> {
    let mut opened = Vec::with_capacity(sink_ids.len());
    for sink_id in sink_ids {
        let node = nodes.get(sink_id).expect("validated sink node");
        match &node.operator {
            Operator::Sink { open, .. } => {
                if let Err(error) = callback(node, OperatorStage::Open, None, || open()) {
                    return Err(combine_failures(
                        error,
                        close_incremental_sinks(&opened, nodes, operators),
                    ));
                }
                opened.push(*sink_id);
            }
            Operator::ParallelSink(_) => {
                opened.push(*sink_id);
                let Some(sinks) = operators.sinks_mut(sink_id.index()) else {
                    unreachable!("parallel sink instances were initialized")
                };
                while sinks.opened < sinks.instances.len() {
                    if let Err(error) = sinks.open_next(node) {
                        return Err(combine_failures(
                            error,
                            close_incremental_sinks(&opened, nodes, operators),
                        ));
                    }
                }
            }
            _ => unreachable!("validated sink node"),
        }
    }
    Ok(opened)
}

pub(super) fn close_incremental_sinks(
    sink_ids: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
    operators: &mut IncrementalOperators,
) -> Vec<ExecutionError> {
    let mut errors = Vec::new();
    for sink_id in sink_ids {
        let node = nodes.get(sink_id).expect("validated sink node");
        match &node.operator {
            Operator::Sink { close, .. } => {
                if let Err(error) = callback(node, OperatorStage::Close, None, || close()) {
                    errors.push(error);
                }
            }
            Operator::ParallelSink(_) => {
                let Some(sinks) = operators.sinks_mut(sink_id.index()) else {
                    unreachable!("parallel sink instances were initialized")
                };
                errors.extend(sinks.close_opened(node));
            }
            _ => unreachable!("validated sink node"),
        }
    }
    errors
}

pub(super) fn combine_failures(
    primary: ExecutionError,
    mut additional: Vec<ExecutionError>,
) -> ExecutionError {
    if additional.is_empty() {
        return primary;
    }

    match primary {
        ExecutionError::MultipleFailures {
            primary,
            additional: mut previous,
        } => {
            previous.append(&mut additional);
            ExecutionError::MultipleFailures {
                primary,
                additional: previous,
            }
        }
        primary => ExecutionError::MultipleFailures {
            primary: Box::new(primary),
            additional,
        },
    }
}

pub(super) fn with_cleanup_failures<T>(
    execution: Result<T, ExecutionError>,
    cleanup_errors: Vec<ExecutionError>,
) -> Result<T, ExecutionError> {
    if cleanup_errors.is_empty() {
        return execution;
    }

    match execution {
        Ok(_) => {
            let mut cleanup_errors = cleanup_errors.into_iter();
            let primary = cleanup_errors
                .next()
                .expect("checked that cleanup errors are present");
            Err(combine_failures(primary, cleanup_errors.collect()))
        }
        Err(primary) => Err(combine_failures(primary, cleanup_errors)),
    }
}

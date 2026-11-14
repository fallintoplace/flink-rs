// SPDX-License-Identifier: MIT OR Apache-2.0
//! Group source, operator, and sink opening, closing, and cleanup error handling.

use super::*;

pub(super) fn close_sources(
    sources: &mut [IncrementalSourceState],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Vec<ExecutionError> {
    let mut errors = Vec::new();
    for source in sources.iter_mut().rev() {
        if let Err(error) = close_source(source, nodes) {
            errors.push(error);
        }
    }
    // Preserve error order even though the close callbacks unwind in reverse.
    errors.reverse();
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
        source.open_attempted = true;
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
    if !source.open_attempted {
        return Ok(());
    }
    let node = nodes
        .get(&source.node_id)
        .expect("validated incremental source node");
    callback(node, OperatorStage::Close, None, || source.source.close())
}

pub(super) fn open_incremental_sinks(
    sink_ids: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Result<Vec<StreamNodeId>, ExecutionError> {
    let mut opened = Vec::with_capacity(sink_ids.len());
    for sink_id in sink_ids {
        let node = nodes.get(sink_id).expect("validated sink node");
        let Operator::Sink { open, .. } = &node.operator else {
            unreachable!("validated sink node")
        };
        if let Err(error) = callback(node, OperatorStage::Open, None, || open()) {
            return Err(combine_failures(
                error,
                close_incremental_sinks(&opened, nodes),
            ));
        }
        opened.push(*sink_id);
    }
    Ok(opened)
}

pub(super) fn close_incremental_sinks(
    sink_ids: &[StreamNodeId],
    nodes: &HashMap<StreamNodeId, OperatorNode>,
) -> Vec<ExecutionError> {
    let mut errors = Vec::new();
    for sink_id in sink_ids.iter().rev() {
        let node = nodes.get(sink_id).expect("validated sink node");
        let Operator::Sink { close, .. } = &node.operator else {
            unreachable!("validated sink node")
        };
        if let Err(error) = callback(node, OperatorStage::Close, None, || close()) {
            errors.push(error);
        }
    }
    // Preserve error order even though the close callbacks unwind in reverse.
    errors.reverse();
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{GraphBuilder, RuntimeEvent};
    use std::sync::{Arc, Mutex};

    type CallLog = Arc<Mutex<Vec<usize>>>;

    struct RecordingSource {
        id: usize,
        opened: Arc<Mutex<Vec<usize>>>,
        closed: Arc<Mutex<Vec<usize>>>,
        fail_open: bool,
        fail_close: bool,
    }

    impl RuntimeRichBoundedSource for RecordingSource {
        fn open(&mut self) -> Result<(), String> {
            self.opened.lock().unwrap().push(self.id);
            if self.fail_open {
                return Err(format!("source {} open failed", self.id));
            }
            Ok(())
        }

        fn run(&mut self) -> Result<Vec<RuntimeEvent>, String> {
            Ok(Vec::new())
        }

        fn close(&mut self) -> Result<(), String> {
            self.closed.lock().unwrap().push(self.id);
            if self.fail_close {
                return Err(format!("source {} close failed", self.id));
            }
            Ok(())
        }
    }

    struct EmptySource;

    impl RuntimeRichBoundedSource for EmptySource {
        fn open(&mut self) -> Result<(), String> {
            Ok(())
        }

        fn run(&mut self) -> Result<Vec<RuntimeEvent>, String> {
            Ok(Vec::new())
        }

        fn close(&mut self) -> Result<(), String> {
            Ok(())
        }
    }

    fn source_graph(count: usize) -> (ExecutableGraph, Vec<StreamNodeId>) {
        let mut builder = GraphBuilder::new();
        let mut source_ids = Vec::with_capacity(count);
        for id in 0..count {
            let source = builder.add_rich_bounded_source::<i32>(
                format!("source-{id}"),
                Arc::new(|| Box::new(EmptySource) as Box<dyn RuntimeRichBoundedSource>),
            );
            builder.add_sink::<i32>(
                source,
                Arc::new(|| Ok(())),
                Arc::new(|_| Ok(())),
                Arc::new(|| Ok(())),
            );
            source_ids.push(source);
        }
        (builder.executable_graph().unwrap(), source_ids)
    }

    fn sink_graph(
        count: usize,
        fail_open: Option<usize>,
        fail_close: &[usize],
    ) -> (ExecutableGraph, Vec<StreamNodeId>, CallLog, CallLog) {
        let mut builder = GraphBuilder::new();
        let source = builder.add_source::<i32>("source", Arc::new(|| Ok(Vec::new())));
        let opened = Arc::new(Mutex::new(Vec::new()));
        let closed = Arc::new(Mutex::new(Vec::new()));
        let mut sink_ids = Vec::with_capacity(count);

        for id in 0..count {
            let open_log = Arc::clone(&opened);
            let close_log = Arc::clone(&closed);
            let close_failures = fail_close.to_vec();
            let sink = builder.add_sink::<i32>(
                source,
                Arc::new(move || {
                    open_log.lock().unwrap().push(id);
                    if fail_open == Some(id) {
                        return Err(format!("sink {id} open failed"));
                    }
                    Ok(())
                }),
                Arc::new(|_| Ok(())),
                Arc::new(move || {
                    close_log.lock().unwrap().push(id);
                    if close_failures.contains(&id) {
                        return Err(format!("sink {id} close failed"));
                    }
                    Ok(())
                }),
            );
            sink_ids.push(sink);
        }

        (
            builder.executable_graph().unwrap(),
            sink_ids,
            opened,
            closed,
        )
    }

    #[test]
    fn source_cleanup_unwinds_in_reverse_and_continues_after_close_failure() {
        let (graph, source_ids) = source_graph(3);
        let opened = Arc::new(Mutex::new(Vec::new()));
        let closed = Arc::new(Mutex::new(Vec::new()));
        let mut sources = source_ids
            .iter()
            .enumerate()
            .map(|(id, node_id)| IncrementalSourceState {
                node_id: *node_id,
                order_index: id,
                source: IncrementalSource::RichBounded(Box::new(RecordingSource {
                    id,
                    opened: Arc::clone(&opened),
                    closed: Arc::clone(&closed),
                    fail_open: id == 2,
                    fail_close: id < 2,
                })),
                status: WatermarkStatus::Active,
                finished: false,
                open_attempted: false,
                closed: false,
            })
            .collect::<Vec<_>>();

        let open_error = open_sources(&mut sources, &graph.nodes).unwrap_err();
        assert!(matches!(
            open_error,
            ExecutionError::OperatorFailed {
                node_id,
                stage: OperatorStage::Open,
                ..
            } if node_id == source_ids[2]
        ));

        let close_errors = close_sources(&mut sources, &graph.nodes);
        assert_eq!(*opened.lock().unwrap(), vec![0, 1, 2]);
        assert_eq!(*closed.lock().unwrap(), vec![2, 1, 0]);
        assert!(matches!(
            close_errors.as_slice(),
            [
                ExecutionError::OperatorFailed {
                    node_id: first_node,
                    stage: OperatorStage::Close,
                    ..
                },
                ExecutionError::OperatorFailed {
                    node_id: second_node,
                    stage: OperatorStage::Close,
                    ..
                }
            ] if *first_node == source_ids[0] && *second_node == source_ids[1]
        ));

        assert!(close_sources(&mut sources, &graph.nodes).is_empty());
        assert_eq!(*closed.lock().unwrap(), vec![2, 1, 0]);
    }

    #[test]
    fn source_open_failure_does_not_close_sources_that_were_not_attempted() {
        let (graph, source_ids) = source_graph(3);
        let opened = Arc::new(Mutex::new(Vec::new()));
        let closed = Arc::new(Mutex::new(Vec::new()));
        let mut sources = source_ids
            .iter()
            .enumerate()
            .map(|(id, node_id)| IncrementalSourceState {
                node_id: *node_id,
                order_index: id,
                source: IncrementalSource::RichBounded(Box::new(RecordingSource {
                    id,
                    opened: Arc::clone(&opened),
                    closed: Arc::clone(&closed),
                    fail_open: id == 1,
                    fail_close: false,
                })),
                status: WatermarkStatus::Active,
                finished: false,
                open_attempted: false,
                closed: false,
            })
            .collect::<Vec<_>>();

        let open_error = open_sources(&mut sources, &graph.nodes).unwrap_err();
        assert!(matches!(
            open_error,
            ExecutionError::OperatorFailed {
                node_id,
                stage: OperatorStage::Open,
                ..
            } if node_id == source_ids[1]
        ));

        let close_errors = close_sources(&mut sources, &graph.nodes);
        assert!(close_errors.is_empty());
        assert_eq!(*opened.lock().unwrap(), vec![0, 1]);
        assert_eq!(*closed.lock().unwrap(), vec![1, 0]);
    }

    #[test]
    fn sink_cleanup_unwinds_in_reverse_and_continues_after_close_failure() {
        let (graph, sink_ids, opened, closed) = sink_graph(3, None, &[0, 1]);
        let opened_sinks = open_incremental_sinks(&sink_ids, &graph.nodes).unwrap();
        let close_errors = close_incremental_sinks(&opened_sinks, &graph.nodes);

        assert_eq!(*opened.lock().unwrap(), vec![0, 1, 2]);
        assert_eq!(*closed.lock().unwrap(), vec![2, 1, 0]);
        assert!(matches!(
            close_errors.as_slice(),
            [
                ExecutionError::OperatorFailed {
                    node_id: first_node,
                    stage: OperatorStage::Close,
                    ..
                },
                ExecutionError::OperatorFailed {
                    node_id: second_node,
                    stage: OperatorStage::Close,
                    ..
                }
            ] if *first_node == sink_ids[0] && *second_node == sink_ids[1]
        ));
    }

    #[test]
    fn sink_open_failure_closes_prior_sinks_in_reverse_order() {
        let (graph, sink_ids, opened, closed) = sink_graph(3, Some(2), &[]);

        let error = open_incremental_sinks(&sink_ids, &graph.nodes).unwrap_err();

        assert_eq!(*opened.lock().unwrap(), vec![0, 1, 2]);
        assert_eq!(*closed.lock().unwrap(), vec![1, 0]);
        assert!(matches!(
            error,
            ExecutionError::OperatorFailed {
                node_id,
                stage: OperatorStage::Open,
                ..
            } if node_id == sink_ids[2]
        ));
    }
}

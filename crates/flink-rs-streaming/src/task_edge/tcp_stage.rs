// SPDX-License-Identifier: MIT OR Apache-2.0
//! Run one user-defined stage between TCP task-edge connections.

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};

use flink_rs_core::{StreamElement, StreamRecord, ValueSerializer};

use super::ReceivedTaskEvent;
use super::TaskEdgeRoute;
use super::tcp::{TcpTaskEdgeConsumer, TcpTaskEdgeError, TcpTaskEdgeProducer};

/// One event emitted by a TCP task-edge stage.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TcpTaskEdgeStageOutput<T> {
    element: StreamElement<T>,
    route: Option<TaskEdgeRoute>,
}

impl<T> TcpTaskEdgeStageOutput<T> {
    /// Creates an output event that uses the producer's configured record router.
    pub fn new(element: StreamElement<T>) -> Self {
        Self {
            element,
            route: None,
        }
    }

    /// Creates a record output with an explicit target route and key group.
    pub fn routed_record(record: StreamRecord<T>, route: TaskEdgeRoute) -> Self {
        Self {
            element: StreamElement::Record(record),
            route: Some(route),
        }
    }

    pub(crate) fn into_parts(self) -> (StreamElement<T>, Option<TaskEdgeRoute>) {
        (self.element, self.route)
    }
}

/// Counts records processed by one TCP task-edge stage.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TcpTaskEdgeStageReport {
    records_in: usize,
    records_out: usize,
}

impl TcpTaskEdgeStageReport {
    /// Returns the total number of input records passed to the stage callback.
    pub const fn records_in(self) -> usize {
        self.records_in
    }

    /// Returns the total number of record events emitted by the callback.
    ///
    /// A record routed to multiple target subtasks is counted once.
    pub const fn records_out(self) -> usize {
        self.records_out
    }
}

/// A failure while processing a stage between TCP task edges.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TcpTaskEdgeStageError {
    /// The input task-edge consumer failed.
    Input(TcpTaskEdgeError),
    /// The stage callback returned an error for an input event.
    Process {
        /// The input source subtask associated with the event.
        source_subtask: usize,
        /// The zero-based input record index within this source, or `None` for a control event.
        record_index: Option<usize>,
        /// The callback error message.
        message: String,
    },
    /// The stage callback panicked while processing an input event.
    ProcessPanicked {
        /// The input source subtask associated with the event.
        source_subtask: usize,
        /// The zero-based input record index within this source, or `None` for a control event.
        record_index: Option<usize>,
        /// The panic message, when the payload was a string.
        message: String,
    },
    /// The output task-edge producer failed.
    Output(TcpTaskEdgeError),
    /// The output producer's routing or serialization callback panicked.
    OutputPanicked {
        /// The input source subtask associated with the event.
        source_subtask: usize,
        /// The zero-based input record index within this source, or `None` for a control event.
        record_index: Option<usize>,
        /// The panic message, when the payload was a string.
        message: String,
    },
    /// An input or output record counter exceeded the platform's integer size.
    CounterOverflow {
        /// The counter that overflowed: total input records, per-source input records, or output records.
        counter: &'static str,
    },
    /// Memory reservation for per-source record indexes failed.
    CounterAllocationFailed,
}

impl fmt::Display for TcpTaskEdgeStageError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Input(error) => write!(formatter, "TCP task-edge stage input failed: {error}"),
            Self::Process {
                source_subtask,
                record_index,
                message,
            } => write_stage_callback_error(
                formatter,
                "failed",
                *source_subtask,
                *record_index,
                message,
            ),
            Self::ProcessPanicked {
                source_subtask,
                record_index,
                message,
            } => write_stage_callback_error(
                formatter,
                "panicked",
                *source_subtask,
                *record_index,
                message,
            ),
            Self::Output(error) => {
                write!(formatter, "TCP task-edge stage output failed: {error}")
            }
            Self::OutputPanicked {
                source_subtask,
                record_index,
                message,
            } => write_stage_callback_error(
                formatter,
                "panicked while sending output",
                *source_subtask,
                *record_index,
                message,
            ),
            Self::CounterOverflow { counter } => {
                write!(
                    formatter,
                    "TCP task-edge stage {counter} counter overflowed"
                )
            }
            Self::CounterAllocationFailed => {
                formatter.write_str("TCP task-edge stage could not allocate record counters")
            }
        }
    }
}

fn write_stage_callback_error(
    formatter: &mut fmt::Formatter<'_>,
    action: &str,
    source_subtask: usize,
    record_index: Option<usize>,
    message: &str,
) -> fmt::Result {
    if let Some(record_index) = record_index {
        write!(
            formatter,
            "TCP task-edge stage callback {action} for source subtask {source_subtask}, record {record_index}: {message}"
        )
    } else {
        write!(
            formatter,
            "TCP task-edge stage callback {action} for source subtask {source_subtask}: {message}"
        )
    }
}

impl std::error::Error for TcpTaskEdgeStageError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Input(error) | Self::Output(error) => Some(error),
            _ => None,
        }
    }
}

/// Consumes a TCP input edge, runs a callback, and sends its outputs onward.
///
/// The callback receives source, target, and key-group metadata with each
/// input event. It can return any iterable of [`TcpTaskEdgeStageOutput`]s; the
/// runner sends each event as it is produced. Record outputs can override the
/// producer's route and key group. Control events are broadcast to every
/// target.
/// The output producer is finished only after every input source finishes
/// cleanly. Input and callback failures drop the output links without a
/// completion marker. Output failures are returned, but a failed send may
/// already have delivered the event to some targets. The input consumer and
/// output producer are owned by this function so they close on every return.
pub fn run_tcp_task_edge_stage<T, U, R, F, I, E>(
    mut input: TcpTaskEdgeConsumer<T>,
    mut output: TcpTaskEdgeProducer<U, R>,
    mut process: F,
) -> Result<TcpTaskEdgeStageReport, TcpTaskEdgeStageError>
where
    T: Send + 'static,
    R: ValueSerializer<U> + Clone,
    F: FnMut(ReceivedTaskEvent<T>) -> Result<I, E>,
    I: IntoIterator<Item = TcpTaskEdgeStageOutput<U>>,
    E: fmt::Display,
{
    let mut records_in = 0usize;
    let mut records_out = 0usize;
    let mut records_in_by_source = Vec::new();
    let source_parallelism = input.source_parallelism();
    records_in_by_source
        .try_reserve_exact(source_parallelism)
        .map_err(|_| TcpTaskEdgeStageError::CounterAllocationFailed)?;
    records_in_by_source.resize(source_parallelism, 0usize);

    loop {
        let event = input.recv().map_err(TcpTaskEdgeStageError::Input)?;
        let Some(event) = event else {
            output.finish().map_err(TcpTaskEdgeStageError::Output)?;
            return Ok(TcpTaskEdgeStageReport {
                records_in,
                records_out,
            });
        };

        let source_subtask = event.source_subtask();
        let record_index = if matches!(event.element(), StreamElement::Record(_)) {
            let index = records_in_by_source[source_subtask];
            records_in_by_source[source_subtask] =
                index
                    .checked_add(1)
                    .ok_or(TcpTaskEdgeStageError::CounterOverflow {
                        counter: "input records from one source",
                    })?;
            records_in =
                records_in
                    .checked_add(1)
                    .ok_or(TcpTaskEdgeStageError::CounterOverflow {
                        counter: "input records",
                    })?;
            Some(index)
        } else {
            None
        };

        let outputs = match catch_unwind(AssertUnwindSafe(|| {
            process(event).map_err(|error| error.to_string())
        })) {
            Ok(Ok(outputs)) => outputs,
            Ok(Err(message)) => {
                return Err(TcpTaskEdgeStageError::Process {
                    source_subtask,
                    record_index,
                    message,
                });
            }
            Err(payload) => {
                return Err(TcpTaskEdgeStageError::ProcessPanicked {
                    source_subtask,
                    record_index,
                    message: panic_payload_message(payload.as_ref()),
                });
            }
        };

        let output_result =
            catch_unwind(AssertUnwindSafe(|| -> Result<(), TcpTaskEdgeStageError> {
                for output_event in outputs {
                    let (event, route) = output_event.into_parts();
                    let next_records_out = if matches!(event, StreamElement::Record(_)) {
                        Some(records_out.checked_add(1).ok_or(
                            TcpTaskEdgeStageError::CounterOverflow {
                                counter: "output records",
                            },
                        )?)
                    } else {
                        None
                    };
                    match catch_unwind(AssertUnwindSafe(|| {
                        output.send_with_route(&event, route.as_ref())
                    })) {
                        Ok(Ok(())) => {}
                        Ok(Err(error)) => {
                            return Err(TcpTaskEdgeStageError::Output(error));
                        }
                        Err(payload) => {
                            return Err(TcpTaskEdgeStageError::OutputPanicked {
                                source_subtask,
                                record_index,
                                message: panic_payload_message(payload.as_ref()),
                            });
                        }
                    }
                    if let Some(next_records_out) = next_records_out {
                        records_out = next_records_out;
                    }
                }
                Ok(())
            }));
        match output_result {
            Ok(Ok(())) => {}
            Ok(Err(error)) => return Err(error),
            Err(payload) => {
                return Err(TcpTaskEdgeStageError::ProcessPanicked {
                    source_subtask,
                    record_index,
                    message: panic_payload_message(payload.as_ref()),
                });
            }
        }
    }
}

fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else if let Some(message) = payload.downcast_ref::<&str>() {
        (*message).to_owned()
    } else {
        "non-string panic payload".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    use flink_rs_core::{StreamRecord, Watermark};

    use super::*;
    use crate::task_edge::{
        TaskEdgeRoute,
        tcp::{TcpTaskEdgeReceiver, TcpTaskEdgeSender},
    };

    #[derive(Clone, Copy)]
    struct StringSerializer;

    impl ValueSerializer<String> for StringSerializer {
        type Error = String;

        fn serialize(&self, value: &String, output: &mut Vec<u8>) -> Result<(), Self::Error> {
            output.extend_from_slice(value.as_bytes());
            Ok(())
        }

        fn deserialize(&self, bytes: &[u8]) -> Result<String, Self::Error> {
            String::from_utf8(bytes.to_vec()).map_err(|error| error.to_string())
        }
    }

    struct DisplayPanics;

    impl std::fmt::Display for DisplayPanics {
        fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            panic!("error display panic")
        }
    }

    fn bind_listener() -> TcpListener {
        TcpListener::bind("127.0.0.1:0").unwrap()
    }

    #[test]
    fn tcp_task_edge_stage_forwards_mapped_records_controls_and_completion() {
        let input_listener = bind_listener();
        let input_address = input_listener.local_addr().unwrap();
        let output_listeners = [bind_listener(), bind_listener()];
        let output_addresses = output_listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap())
            .collect::<Vec<_>>();
        let input_listener = input_listener.try_clone().unwrap();
        let stage = thread::spawn(move || {
            let input =
                TcpTaskEdgeConsumer::accept(&input_listener, 1, 0, StringSerializer, 1024, 2)
                    .unwrap();
            let output = TcpTaskEdgeProducer::connect(
                0,
                &output_addresses,
                StringSerializer,
                1024,
                |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0).with_key_group(99)),
            )
            .unwrap();

            run_tcp_task_edge_stage(input, output, |event| {
                let key_group = event.key_group();
                Ok::<_, Infallible>(std::iter::once(match event.into_element() {
                    StreamElement::Record(record) => {
                        assert_eq!(key_group, Some(5));
                        TcpTaskEdgeStageOutput::routed_record(
                            record.map(|value| format!("{value}!")),
                            TaskEdgeRoute::all(2).with_key_group(key_group.unwrap()),
                        )
                    }
                    StreamElement::Watermark(watermark) => {
                        TcpTaskEdgeStageOutput::new(StreamElement::Watermark(watermark))
                    }
                    event => TcpTaskEdgeStageOutput::new(event),
                }))
            })
        });

        let mut source =
            TcpTaskEdgeProducer::connect(0, &[input_address], StringSerializer, 1024, |_, _, _| {
                Ok::<_, Infallible>(TaskEdgeRoute::single(0).with_key_group(5))
            })
            .unwrap();
        let mut sinks = output_listeners
            .iter()
            .enumerate()
            .map(|(target_subtask, listener)| {
                TcpTaskEdgeConsumer::accept(listener, 1, target_subtask, StringSerializer, 1024, 2)
            })
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        source
            .send(&StreamElement::Record(StreamRecord::new(
                "untimestamped".to_owned(),
            )))
            .unwrap();
        let record = StreamElement::Record(StreamRecord::with_timestamp("hello".to_owned(), 42));
        source.send(&record).unwrap();
        source
            .send(&StreamElement::Watermark(Watermark::new(100)))
            .unwrap();
        source.finish().unwrap();

        for sink in &mut sinks {
            let received_record = sink.recv().unwrap().unwrap();
            assert_eq!(received_record.key_group(), Some(5));
            assert_eq!(
                received_record.element(),
                &StreamElement::Record(StreamRecord::new("untimestamped!".to_owned()))
            );
            let received_record = sink.recv().unwrap().unwrap();
            assert_eq!(received_record.key_group(), Some(5));
            assert_eq!(
                received_record.element(),
                &StreamElement::Record(StreamRecord::with_timestamp("hello!".to_owned(), 42))
            );
            assert_eq!(
                sink.recv().unwrap().unwrap().element(),
                &StreamElement::Watermark(Watermark::new(100))
            );
            assert!(sink.recv().unwrap().is_none());
        }

        let report = stage.join().unwrap().unwrap();
        assert_eq!(report.records_in(), 2);
        assert_eq!(report.records_out(), 2);
    }

    #[test]
    fn tcp_task_edge_stage_catches_panics_while_formatting_callback_errors() {
        let input_listener = bind_listener();
        let input_address = input_listener.local_addr().unwrap();
        let output_listener = bind_listener();
        let output_address = output_listener.local_addr().unwrap();
        let input_listener = input_listener.try_clone().unwrap();
        let stage = thread::spawn(move || {
            let input =
                TcpTaskEdgeConsumer::accept(&input_listener, 1, 0, StringSerializer, 1024, 1)
                    .unwrap();
            let output = TcpTaskEdgeProducer::connect(
                0,
                &[output_address],
                StringSerializer,
                1024,
                |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            )
            .unwrap();
            run_tcp_task_edge_stage(
                input,
                output,
                |_| -> Result<std::iter::Empty<TcpTaskEdgeStageOutput<String>>, DisplayPanics> {
                    Err(DisplayPanics)
                },
            )
        });

        let mut source =
            TcpTaskEdgeSender::connect(input_address, 0, 0, StringSerializer, 1024).unwrap();
        let mut sink =
            TcpTaskEdgeReceiver::accept(&output_listener, 0, 0, StringSerializer, 1024).unwrap();
        source
            .send(
                &StreamElement::Record(StreamRecord::new("failure".to_owned())),
                Some(5),
            )
            .unwrap();

        assert_eq!(
            stage.join().unwrap(),
            Err(TcpTaskEdgeStageError::ProcessPanicked {
                source_subtask: 0,
                record_index: Some(0),
                message: "error display panic".to_owned(),
            })
        );
        assert_eq!(sink.recv(), Err(TcpTaskEdgeError::UnexpectedEndOfStream));
    }

    #[test]
    fn tcp_task_edge_stage_indexes_records_per_input_source() {
        let input_listener = bind_listener();
        let input_address = input_listener.local_addr().unwrap();
        let output_listener = bind_listener();
        let output_address = output_listener.local_addr().unwrap();
        let input_listener = input_listener.try_clone().unwrap();
        let (source_zero_seen, source_zero_processed) = mpsc::channel();
        let stage = thread::spawn(move || {
            let input =
                TcpTaskEdgeConsumer::accept(&input_listener, 2, 0, StringSerializer, 1024, 1)
                    .unwrap();
            let output = TcpTaskEdgeProducer::connect(
                0,
                &[output_address],
                StringSerializer,
                1024,
                |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            )
            .unwrap();
            run_tcp_task_edge_stage(input, output, move |event| {
                if event.source_subtask() == 0 {
                    source_zero_seen.send(()).unwrap();
                    Ok(Vec::new())
                } else {
                    Err("source one failed")
                }
            })
        });

        let mut source_zero =
            TcpTaskEdgeProducer::connect(0, &[input_address], StringSerializer, 1024, |_, _, _| {
                Ok::<_, Infallible>(TaskEdgeRoute::single(0))
            })
            .unwrap();
        let mut source_one =
            TcpTaskEdgeProducer::connect(1, &[input_address], StringSerializer, 1024, |_, _, _| {
                Ok::<_, Infallible>(TaskEdgeRoute::single(0))
            })
            .unwrap();
        let mut sink =
            TcpTaskEdgeReceiver::accept(&output_listener, 0, 0, StringSerializer, 1024).unwrap();

        source_zero
            .send(&StreamElement::Record(StreamRecord::new(
                "source zero".to_owned(),
            )))
            .unwrap();
        source_zero_processed
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        source_zero.finish().unwrap();
        source_one
            .send(&StreamElement::Record(StreamRecord::new(
                "source one".to_owned(),
            )))
            .unwrap();

        assert_eq!(
            stage.join().unwrap(),
            Err(TcpTaskEdgeStageError::Process {
                source_subtask: 1,
                record_index: Some(0),
                message: "source one failed".to_owned(),
            })
        );
        assert_eq!(sink.recv(), Err(TcpTaskEdgeError::UnexpectedEndOfStream));
    }

    #[test]
    fn tcp_task_edge_stage_reports_callback_panics_and_closes_output() {
        let input_listener = bind_listener();
        let input_address = input_listener.local_addr().unwrap();
        let output_listener = bind_listener();
        let output_address = output_listener.local_addr().unwrap();
        let input_listener = input_listener.try_clone().unwrap();
        let stage = thread::spawn(move || {
            let input =
                TcpTaskEdgeConsumer::accept(&input_listener, 1, 0, StringSerializer, 1024, 1)
                    .unwrap();
            let output = TcpTaskEdgeProducer::connect(
                0,
                &[output_address],
                StringSerializer,
                1024,
                |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            )
            .unwrap();
            run_tcp_task_edge_stage(
                input,
                output,
                |_| -> Result<Vec<TcpTaskEdgeStageOutput<String>>, Infallible> {
                    panic!("stage panic")
                },
            )
        });

        let mut source =
            TcpTaskEdgeSender::connect(input_address, 0, 0, StringSerializer, 1024).unwrap();
        let mut sink =
            TcpTaskEdgeReceiver::accept(&output_listener, 0, 0, StringSerializer, 1024).unwrap();
        source
            .send(
                &StreamElement::Record(StreamRecord::new("panic".to_owned())),
                None,
            )
            .unwrap();

        assert_eq!(
            stage.join().unwrap(),
            Err(TcpTaskEdgeStageError::ProcessPanicked {
                source_subtask: 0,
                record_index: Some(0),
                message: "stage panic".to_owned(),
            })
        );
        assert_eq!(sink.recv(), Err(TcpTaskEdgeError::UnexpectedEndOfStream));
    }

    #[test]
    fn tcp_task_edge_stage_reports_output_iterator_panics_and_closes_output() {
        let input_listener = bind_listener();
        let input_address = input_listener.local_addr().unwrap();
        let output_listener = bind_listener();
        let output_address = output_listener.local_addr().unwrap();
        let input_listener = input_listener.try_clone().unwrap();
        let stage = thread::spawn(move || {
            let input =
                TcpTaskEdgeConsumer::accept(&input_listener, 1, 0, StringSerializer, 1024, 1)
                    .unwrap();
            let output = TcpTaskEdgeProducer::connect(
                0,
                &[output_address],
                StringSerializer,
                1024,
                |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            )
            .unwrap();
            run_tcp_task_edge_stage(input, output, |_| {
                Ok::<_, Infallible>(std::iter::from_fn(
                    || -> Option<TcpTaskEdgeStageOutput<String>> { panic!("iterator panic") },
                ))
            })
        });

        let mut source =
            TcpTaskEdgeSender::connect(input_address, 0, 0, StringSerializer, 1024).unwrap();
        let mut sink =
            TcpTaskEdgeReceiver::accept(&output_listener, 0, 0, StringSerializer, 1024).unwrap();
        source
            .send(
                &StreamElement::Record(StreamRecord::new("iterator panic".to_owned())),
                None,
            )
            .unwrap();

        assert_eq!(
            stage.join().unwrap(),
            Err(TcpTaskEdgeStageError::ProcessPanicked {
                source_subtask: 0,
                record_index: Some(0),
                message: "iterator panic".to_owned(),
            })
        );
        assert_eq!(sink.recv(), Err(TcpTaskEdgeError::UnexpectedEndOfStream));
    }

    #[test]
    fn tcp_task_edge_stage_reports_output_callback_panics_and_closes_output() {
        let input_listener = bind_listener();
        let input_address = input_listener.local_addr().unwrap();
        let output_listener = bind_listener();
        let output_address = output_listener.local_addr().unwrap();
        let input_listener = input_listener.try_clone().unwrap();
        let stage = thread::spawn(move || {
            let input =
                TcpTaskEdgeConsumer::accept(&input_listener, 1, 0, StringSerializer, 1024, 1)
                    .unwrap();
            let output = TcpTaskEdgeProducer::connect(
                0,
                &[output_address],
                StringSerializer,
                1024,
                |_, _, _| -> Result<_, Infallible> { panic!("route panic") },
            )
            .unwrap();
            run_tcp_task_edge_stage(input, output, |event| {
                Ok::<_, Infallible>(vec![TcpTaskEdgeStageOutput::new(event.into_element())])
            })
        });

        let mut source =
            TcpTaskEdgeSender::connect(input_address, 0, 0, StringSerializer, 1024).unwrap();
        let mut sink =
            TcpTaskEdgeReceiver::accept(&output_listener, 0, 0, StringSerializer, 1024).unwrap();
        source
            .send(
                &StreamElement::Record(StreamRecord::new("route panic".to_owned())),
                None,
            )
            .unwrap();

        assert_eq!(
            stage.join().unwrap(),
            Err(TcpTaskEdgeStageError::OutputPanicked {
                source_subtask: 0,
                record_index: Some(0),
                message: "route panic".to_owned(),
            })
        );
        assert_eq!(sink.recv(), Err(TcpTaskEdgeError::UnexpectedEndOfStream));
    }
}

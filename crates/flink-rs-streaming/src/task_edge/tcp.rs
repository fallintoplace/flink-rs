// SPDX-License-Identifier: MIT OR Apache-2.0
//! Synchronous TCP transport for serialized task-edge events.
//!
//! The connection wraps the flink-rs task-edge event format; it is not wire
//! compatible with Apache Flink's Java network protocol.

use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};

use flink_rs_core::{
    StreamElement, StreamElementSerializationError, StreamElementSerializer, ValueSerializer,
};

use super::{
    DecodedTaskEdgeFrame, TaskEdgeFrameError, TaskEdgeSendError, decode_task_edge_frame,
    encode_end_of_partition_frame, encode_event_frame,
};

const HANDSHAKE_MAGIC: [u8; 4] = *b"FRTE";
const HANDSHAKE_VERSION: u8 = 1;
const HANDSHAKE_LENGTH: usize = 4 + 1 + 8 + 8;
const LENGTH_PREFIX_LENGTH: usize = 8;
const END_OF_PARTITION_FRAME_LENGTH: usize = 2;

/// A failure while sending or receiving a TCP task-edge frame.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TcpTaskEdgeError {
    /// The configured frame limit cannot hold the end-of-partition frame.
    FrameLimitTooSmall,
    /// The encoded frame is larger than the configured limit.
    FrameTooLarge {
        /// The encoded frame size in bytes.
        frame_length: u64,
        /// The configured maximum frame size in bytes.
        max_frame_size: usize,
    },
    /// The frame length could not be represented by the wire format.
    FrameLengthOverflow,
    /// The peer closed the connection before sending a complete frame.
    UnexpectedEndOfStream,
    /// The TCP task-edge handshake had an invalid magic value.
    InvalidHandshakeMagic,
    /// The TCP task-edge handshake version is not supported.
    UnsupportedHandshakeVersion {
        /// The version sent by the peer.
        version: u8,
    },
    /// The handshake target does not match this receiver.
    TargetSubtaskMismatch {
        /// The target subtask expected by this receiver.
        expected: usize,
        /// The target subtask sent by the peer.
        actual: usize,
    },
    /// The handshake source does not match this receiver's expected producer.
    SourceSubtaskMismatch {
        /// The source subtask expected by this receiver.
        expected: usize,
        /// The source subtask sent by the peer.
        actual: usize,
    },
    /// A subtask identifier does not fit the current platform's address size.
    SubtaskIdOverflow {
        /// The handshake field that could not be represented.
        field: &'static str,
    },
    /// The event frame envelope is malformed or unsupported.
    Frame(TaskEdgeFrameError),
    /// The event could not be serialized or deserialized.
    Serialization(StreamElementSerializationError),
    /// Key-group metadata was attached to a control event.
    KeyGroupOnControlEvent,
    /// The producer has already finished sending events.
    ProducerFinished,
    /// A socket operation failed.
    Io {
        /// The operation that failed.
        operation: &'static str,
        /// The operating-system error kind.
        kind: io::ErrorKind,
        /// The operating-system error message.
        message: String,
    },
    /// Memory reservation for a received frame failed.
    AllocationFailed {
        /// The frame size that could not be allocated.
        frame_length: usize,
    },
}

impl fmt::Display for TcpTaskEdgeError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FrameLimitTooSmall => {
                formatter.write_str("TCP task-edge frame limit must be at least two bytes")
            }
            Self::FrameTooLarge {
                frame_length,
                max_frame_size,
            } => write!(
                formatter,
                "TCP task-edge frame is {frame_length} bytes, above the {max_frame_size}-byte limit"
            ),
            Self::FrameLengthOverflow => {
                formatter.write_str("TCP task-edge frame length exceeds the wire format")
            }
            Self::UnexpectedEndOfStream => {
                formatter.write_str("TCP task-edge peer disconnected before end of partition")
            }
            Self::InvalidHandshakeMagic => {
                formatter.write_str("TCP task-edge handshake has an invalid magic value")
            }
            Self::UnsupportedHandshakeVersion { version } => write!(
                formatter,
                "unsupported TCP task-edge handshake version {version}"
            ),
            Self::TargetSubtaskMismatch { expected, actual } => write!(
                formatter,
                "TCP task-edge target is {actual}, expected subtask {expected}"
            ),
            Self::SourceSubtaskMismatch { expected, actual } => write!(
                formatter,
                "TCP task-edge source is {actual}, expected subtask {expected}"
            ),
            Self::SubtaskIdOverflow { field } => {
                write!(
                    formatter,
                    "TCP task-edge {field} does not fit this platform"
                )
            }
            Self::Frame(error) => write!(formatter, "invalid TCP task-edge frame: {error}"),
            Self::Serialization(error) => {
                write!(formatter, "TCP task-edge serialization failed: {error}")
            }
            Self::KeyGroupOnControlEvent => {
                formatter.write_str("TCP task-edge control event contains key-group metadata")
            }
            Self::ProducerFinished => {
                formatter.write_str("TCP task-edge producer is already finished")
            }
            Self::Io {
                operation,
                kind,
                message,
            } => write!(
                formatter,
                "TCP task-edge {operation} failed ({kind:?}): {message}"
            ),
            Self::AllocationFailed { frame_length } => write!(
                formatter,
                "could not allocate a {frame_length}-byte TCP task-edge frame"
            ),
        }
    }
}

impl std::error::Error for TcpTaskEdgeError {}

/// Sends serialized stream events to one remote task subtask over TCP.
///
/// The connection uses the task-edge event frame format with a length prefix
/// and a versioned subtask handshake. Calls to [`send`](Self::send) and
/// [`finish`](Self::finish) block when the TCP socket applies backpressure.
/// Each sender represents one source-target pair. The caller chooses target
/// subtasks, sends control events to every target connection, and manages
/// connection placement.
pub struct TcpTaskEdgeSender<T, S> {
    stream: TcpStream,
    source_subtask: usize,
    target_subtask: usize,
    serializer: StreamElementSerializer<T, S>,
    max_frame_size: usize,
    finished: bool,
}

impl<T, S> TcpTaskEdgeSender<T, S>
where
    S: ValueSerializer<T>,
{
    /// Connects one source subtask to a listening target subtask.
    ///
    /// `max_frame_size` bounds each encoded event frame, excluding its
    /// eight-byte TCP length prefix. It must fit the end-of-partition frame.
    /// The listener must accept this connection with the same source and
    /// target subtask identifiers and a compatible serializer and frame limit.
    pub fn connect(
        address: SocketAddr,
        source_subtask: usize,
        target_subtask: usize,
        serializer: S,
        max_frame_size: usize,
    ) -> Result<Self, TcpTaskEdgeError> {
        validate_frame_limit(max_frame_size)?;
        let mut stream = TcpStream::connect(address).map_err(|error| io_error("connect", error))?;
        stream
            .set_nodelay(true)
            .map_err(|error| io_error("set TCP_NODELAY", error))?;
        write_handshake(&mut stream, source_subtask, target_subtask)?;

        Ok(Self {
            stream,
            source_subtask,
            target_subtask,
            serializer: StreamElementSerializer::new(serializer),
            max_frame_size,
            finished: false,
        })
    }

    /// Returns the source subtask represented by this sender.
    pub const fn source_subtask(&self) -> usize {
        self.source_subtask
    }

    /// Returns the destination subtask represented by this sender.
    pub const fn target_subtask(&self) -> usize {
        self.target_subtask
    }

    /// Serializes and sends a stream event with optional key-group metadata.
    ///
    /// Control events must not include key-group metadata. Records may omit
    /// it when the edge is not carrying keyed routing information.
    pub fn send(
        &mut self,
        element: &StreamElement<T>,
        key_group: Option<usize>,
    ) -> Result<(), TcpTaskEdgeError> {
        if self.finished {
            return Err(TcpTaskEdgeError::ProducerFinished);
        }
        if key_group.is_some() && !matches!(element, StreamElement::Record(_)) {
            return Err(TcpTaskEdgeError::KeyGroupOnControlEvent);
        }

        let frame =
            encode_event_frame(&self.serializer, element, key_group).map_err(map_send_error)?;
        self.write_frame(&frame)
    }

    /// Sends the end-of-partition marker and shuts down the write side.
    pub fn finish(&mut self) -> Result<(), TcpTaskEdgeError> {
        if self.finished {
            return Err(TcpTaskEdgeError::ProducerFinished);
        }

        let frame = encode_end_of_partition_frame();
        let result = self.write_frame(&frame);
        self.finished = true;
        if result.is_ok() {
            self.stream
                .shutdown(std::net::Shutdown::Write)
                .map_err(|error| io_error("shut down write side", error))?;
        }
        result
    }

    fn write_frame(&mut self, frame: &[u8]) -> Result<(), TcpTaskEdgeError> {
        if frame.len() > self.max_frame_size {
            return Err(TcpTaskEdgeError::FrameTooLarge {
                frame_length: u64::try_from(frame.len())
                    .map_err(|_| TcpTaskEdgeError::FrameLengthOverflow)?,
                max_frame_size: self.max_frame_size,
            });
        }
        let frame_length =
            u64::try_from(frame.len()).map_err(|_| TcpTaskEdgeError::FrameLengthOverflow)?;
        let result = (|| {
            self.stream
                .write_all(&frame_length.to_le_bytes())
                .map_err(|error| io_error("write frame length", error))?;
            self.stream
                .write_all(frame)
                .map_err(|error| io_error("write frame", error))
        })();
        if result.is_err() {
            self.finished = true;
        }
        result
    }
}

/// Receives serialized stream events from one remote source-target pair over TCP.
pub struct TcpTaskEdgeReceiver<T, S> {
    stream: TcpStream,
    source_subtask: usize,
    target_subtask: usize,
    serializer: StreamElementSerializer<T, S>,
    max_frame_size: usize,
    finished: bool,
    terminal_error: Option<TcpTaskEdgeError>,
}

impl<T, S> TcpTaskEdgeReceiver<T, S>
where
    S: ValueSerializer<T>,
{
    /// Accepts one source connection from `listener`.
    ///
    /// The handshake validates the sender's source and target subtask IDs.
    /// `max_frame_size` bounds each encoded event frame, excluding its
    /// eight-byte TCP length prefix. It must fit the end-of-partition frame.
    pub fn accept(
        listener: &TcpListener,
        expected_source_subtask: usize,
        target_subtask: usize,
        serializer: S,
        max_frame_size: usize,
    ) -> Result<Self, TcpTaskEdgeError> {
        validate_frame_limit(max_frame_size)?;
        let (mut stream, _) = listener
            .accept()
            .map_err(|error| io_error("accept connection", error))?;
        stream
            .set_nodelay(true)
            .map_err(|error| io_error("set TCP_NODELAY", error))?;
        let (source_subtask, actual_target) = read_handshake(&mut stream)?;
        if source_subtask != expected_source_subtask {
            return Err(TcpTaskEdgeError::SourceSubtaskMismatch {
                expected: expected_source_subtask,
                actual: source_subtask,
            });
        }
        if actual_target != target_subtask {
            return Err(TcpTaskEdgeError::TargetSubtaskMismatch {
                expected: target_subtask,
                actual: actual_target,
            });
        }

        Ok(Self {
            stream,
            source_subtask,
            target_subtask,
            serializer: StreamElementSerializer::new(serializer),
            max_frame_size,
            finished: false,
            terminal_error: None,
        })
    }

    /// Returns the source subtask represented by the accepted connection.
    pub const fn source_subtask(&self) -> usize {
        self.source_subtask
    }

    /// Returns the destination subtask represented by this receiver.
    pub const fn target_subtask(&self) -> usize {
        self.target_subtask
    }

    /// Receives the next event, returning `None` after end of partition.
    ///
    /// A disconnect before the explicit completion marker is an error.
    pub fn recv(&mut self) -> Result<Option<super::ReceivedTaskEvent<T>>, TcpTaskEdgeError> {
        if let Some(error) = &self.terminal_error {
            return Err(error.clone());
        }
        if self.finished {
            return Ok(None);
        }

        let frame = match read_frame(&mut self.stream, self.max_frame_size) {
            Ok(frame) => frame,
            Err(error) => {
                self.finished = true;
                self.terminal_error = Some(error.clone());
                return Err(error);
            }
        };
        let decoded = match decode_task_edge_frame(&frame) {
            Ok(decoded) => decoded,
            Err(error) => {
                self.finished = true;
                let error = TcpTaskEdgeError::Frame(error);
                self.terminal_error = Some(error.clone());
                return Err(error);
            }
        };

        match decoded {
            DecodedTaskEdgeFrame::EndOfPartition => {
                self.finished = true;
                Ok(None)
            }
            DecodedTaskEdgeFrame::Event { key_group, payload } => {
                let element = match self.serializer.deserialize(payload) {
                    Ok(element) => element,
                    Err(error) => {
                        self.finished = true;
                        let error = TcpTaskEdgeError::Serialization(error);
                        self.terminal_error = Some(error.clone());
                        return Err(error);
                    }
                };
                if key_group.is_some() && !matches!(&element, StreamElement::Record(_)) {
                    self.finished = true;
                    let error = TcpTaskEdgeError::KeyGroupOnControlEvent;
                    self.terminal_error = Some(error.clone());
                    return Err(error);
                }
                Ok(Some(super::ReceivedTaskEvent {
                    source_subtask: self.source_subtask,
                    target_subtask: self.target_subtask,
                    key_group,
                    element,
                }))
            }
        }
    }
}

fn validate_frame_limit(max_frame_size: usize) -> Result<(), TcpTaskEdgeError> {
    if max_frame_size < END_OF_PARTITION_FRAME_LENGTH {
        Err(TcpTaskEdgeError::FrameLimitTooSmall)
    } else {
        Ok(())
    }
}

fn write_handshake(
    stream: &mut TcpStream,
    source_subtask: usize,
    target_subtask: usize,
) -> Result<(), TcpTaskEdgeError> {
    let source_subtask =
        u64::try_from(source_subtask).map_err(|_| TcpTaskEdgeError::SubtaskIdOverflow {
            field: "source subtask",
        })?;
    let target_subtask =
        u64::try_from(target_subtask).map_err(|_| TcpTaskEdgeError::SubtaskIdOverflow {
            field: "target subtask",
        })?;
    let mut handshake = [0; HANDSHAKE_LENGTH];
    handshake[..HANDSHAKE_MAGIC.len()].copy_from_slice(&HANDSHAKE_MAGIC);
    handshake[4] = HANDSHAKE_VERSION;
    handshake[5..13].copy_from_slice(&source_subtask.to_le_bytes());
    handshake[13..21].copy_from_slice(&target_subtask.to_le_bytes());
    stream
        .write_all(&handshake)
        .map_err(|error| io_error("write handshake", error))
}

fn read_handshake(stream: &mut TcpStream) -> Result<(usize, usize), TcpTaskEdgeError> {
    let mut handshake = [0; HANDSHAKE_LENGTH];
    stream
        .read_exact(&mut handshake)
        .map_err(|error| io_error("read handshake", error))?;
    if !handshake.starts_with(&HANDSHAKE_MAGIC) {
        return Err(TcpTaskEdgeError::InvalidHandshakeMagic);
    }
    if handshake[4] != HANDSHAKE_VERSION {
        return Err(TcpTaskEdgeError::UnsupportedHandshakeVersion {
            version: handshake[4],
        });
    }

    let source_subtask = usize::try_from(u64::from_le_bytes(
        handshake[5..13]
            .try_into()
            .expect("eight-byte source field"),
    ))
    .map_err(|_| TcpTaskEdgeError::SubtaskIdOverflow {
        field: "source subtask",
    })?;
    let target_subtask = usize::try_from(u64::from_le_bytes(
        handshake[13..21]
            .try_into()
            .expect("eight-byte target field"),
    ))
    .map_err(|_| TcpTaskEdgeError::SubtaskIdOverflow {
        field: "target subtask",
    })?;
    Ok((source_subtask, target_subtask))
}

fn read_frame(stream: &mut TcpStream, max_frame_size: usize) -> Result<Vec<u8>, TcpTaskEdgeError> {
    let mut length_prefix = [0; LENGTH_PREFIX_LENGTH];
    stream
        .read_exact(&mut length_prefix)
        .map_err(map_frame_read_error)?;
    let frame_length = u64::from_le_bytes(length_prefix);
    let max_frame_size_u64 = u64::try_from(max_frame_size).unwrap_or(u64::MAX);
    if frame_length > max_frame_size_u64 {
        return Err(TcpTaskEdgeError::FrameTooLarge {
            frame_length,
            max_frame_size,
        });
    }
    let frame_length =
        usize::try_from(frame_length).map_err(|_| TcpTaskEdgeError::FrameLengthOverflow)?;
    let mut frame = Vec::new();
    frame
        .try_reserve_exact(frame_length)
        .map_err(|_| TcpTaskEdgeError::AllocationFailed { frame_length })?;
    frame.resize(frame_length, 0);
    stream
        .read_exact(&mut frame)
        .map_err(map_frame_read_error)?;
    Ok(frame)
}

fn map_frame_read_error(error: io::Error) -> TcpTaskEdgeError {
    if error.kind() == io::ErrorKind::UnexpectedEof {
        TcpTaskEdgeError::UnexpectedEndOfStream
    } else {
        io_error("read frame", error)
    }
}

fn map_send_error(error: TaskEdgeSendError) -> TcpTaskEdgeError {
    match error {
        TaskEdgeSendError::Serialization(error) => TcpTaskEdgeError::Serialization(error),
        TaskEdgeSendError::KeyGroupOverflow | TaskEdgeSendError::FrameLengthOverflow => {
            TcpTaskEdgeError::FrameLengthOverflow
        }
        _ => unreachable!("event frame encoding only returns serialization or length errors"),
    }
}

fn io_error(operation: &'static str, error: io::Error) -> TcpTaskEdgeError {
    TcpTaskEdgeError::Io {
        operation,
        kind: error.kind(),
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;

    use flink_rs_core::{
        LatencyMarker, RecordAttributes, StreamRecord, Watermark, WatermarkStatus,
    };

    use super::*;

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

    fn record(value: &str) -> StreamElement<String> {
        StreamElement::Record(StreamRecord::new(value.to_owned()))
    }

    fn bind_listener() -> TcpListener {
        TcpListener::bind("127.0.0.1:0").unwrap()
    }

    #[test]
    fn tcp_task_edge_round_trips_records_controls_and_completion() {
        let listener = bind_listener();
        let address = listener.local_addr().unwrap();
        let mut sender = TcpTaskEdgeSender::connect(address, 3, 7, StringSerializer, 1024).unwrap();
        let mut receiver =
            TcpTaskEdgeReceiver::accept(&listener, 3, 7, StringSerializer, 1024).unwrap();

        assert_eq!(sender.source_subtask(), 3);
        assert_eq!(sender.target_subtask(), 7);
        assert_eq!(receiver.source_subtask(), 3);
        assert_eq!(receiver.target_subtask(), 7);

        let record_event =
            StreamElement::Record(StreamRecord::with_timestamp("record".to_owned(), 24));
        let control_events = [
            StreamElement::Watermark(Watermark::new(42)),
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            StreamElement::LatencyMarker(LatencyMarker::new(17, 23, 1)),
            StreamElement::RecordAttributes(RecordAttributes::new(true)),
        ];
        sender.send(&record_event, Some(19)).unwrap();
        for event in &control_events {
            sender.send(event, None).unwrap();
        }
        sender.finish().unwrap();

        let record = receiver.recv().unwrap().unwrap();
        assert_eq!(record.source_subtask(), 3);
        assert_eq!(record.target_subtask(), 7);
        assert_eq!(record.key_group(), Some(19));
        assert_eq!(record.element(), &record_event);

        for expected in &control_events {
            let event = receiver.recv().unwrap().unwrap();
            assert_eq!(event.key_group(), None);
            assert_eq!(event.element(), expected);
        }
        assert!(receiver.recv().unwrap().is_none());
        assert!(receiver.recv().unwrap().is_none());
        assert_eq!(
            sender.send(&self::record("late"), None),
            Err(TcpTaskEdgeError::ProducerFinished)
        );
        assert_eq!(sender.finish(), Err(TcpTaskEdgeError::ProducerFinished));
    }

    #[test]
    fn tcp_task_edge_rejects_a_wrong_target_subtask() {
        let listener = bind_listener();
        let mut sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            1,
            4,
            StringSerializer,
            1024,
        )
        .unwrap();
        sender.finish().unwrap();

        assert!(matches!(
            TcpTaskEdgeReceiver::accept(&listener, 1, 5, StringSerializer, 1024),
            Err(TcpTaskEdgeError::TargetSubtaskMismatch {
                expected: 5,
                actual: 4
            })
        ));
    }

    #[test]
    fn tcp_task_edge_rejects_a_wrong_source_subtask() {
        let listener = bind_listener();
        let mut sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            1,
            4,
            StringSerializer,
            1024,
        )
        .unwrap();
        sender.finish().unwrap();

        assert!(matches!(
            TcpTaskEdgeReceiver::accept(&listener, 2, 4, StringSerializer, 1024),
            Err(TcpTaskEdgeError::SourceSubtaskMismatch {
                expected: 2,
                actual: 1
            })
        ));
    }

    #[test]
    fn tcp_task_edge_rejects_frame_limits_that_cannot_hold_completion() {
        let listener = bind_listener();

        assert!(matches!(
            TcpTaskEdgeReceiver::accept(&listener, 0, 0, StringSerializer, 1),
            Err(TcpTaskEdgeError::FrameLimitTooSmall)
        ));
        assert!(matches!(
            TcpTaskEdgeSender::connect(listener.local_addr().unwrap(), 0, 0, StringSerializer, 0,),
            Err(TcpTaskEdgeError::FrameLimitTooSmall)
        ));
    }

    #[test]
    fn tcp_task_edge_rejects_oversized_events_without_corrupting_the_connection() {
        let listener = bind_listener();
        let mut sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            0,
            0,
            StringSerializer,
            END_OF_PARTITION_FRAME_LENGTH,
        )
        .unwrap();
        let mut receiver = TcpTaskEdgeReceiver::accept(
            &listener,
            0,
            0,
            StringSerializer,
            END_OF_PARTITION_FRAME_LENGTH,
        )
        .unwrap();

        assert!(matches!(
            sender.send(&record("too large"), None),
            Err(TcpTaskEdgeError::FrameTooLarge {
                max_frame_size: END_OF_PARTITION_FRAME_LENGTH,
                ..
            })
        ));
        sender.finish().unwrap();
        assert!(receiver.recv().unwrap().is_none());
    }

    #[test]
    fn tcp_task_edge_rejects_key_group_metadata_on_control_events() {
        let listener = bind_listener();
        let mut sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            0,
            0,
            StringSerializer,
            1024,
        )
        .unwrap();
        let mut receiver =
            TcpTaskEdgeReceiver::accept(&listener, 0, 0, StringSerializer, 1024).unwrap();
        let watermark = StreamElement::Watermark(Watermark::new(10));

        assert_eq!(
            sender.send(&watermark, Some(1)),
            Err(TcpTaskEdgeError::KeyGroupOnControlEvent)
        );
        sender.send(&watermark, None).unwrap();
        sender.finish().unwrap();

        assert_eq!(
            receiver.recv().unwrap().unwrap().element(),
            &StreamElement::Watermark(Watermark::new(10))
        );
        assert!(receiver.recv().unwrap().is_none());
    }

    #[test]
    fn tcp_task_edge_reports_disconnect_before_completion() {
        let listener = bind_listener();
        let sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            0,
            0,
            StringSerializer,
            1024,
        )
        .unwrap();
        let mut receiver =
            TcpTaskEdgeReceiver::accept(&listener, 0, 0, StringSerializer, 1024).unwrap();
        drop(sender);

        assert_eq!(
            receiver.recv(),
            Err(TcpTaskEdgeError::UnexpectedEndOfStream)
        );
        assert_eq!(
            receiver.recv(),
            Err(TcpTaskEdgeError::UnexpectedEndOfStream)
        );
    }

    #[test]
    fn tcp_task_edge_rejects_malformed_frames_and_truncated_payloads() {
        let listener = bind_listener();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        write_handshake(&mut client, 2, 5).unwrap();
        let mut receiver =
            TcpTaskEdgeReceiver::accept(&listener, 2, 5, StringSerializer, 1024).unwrap();

        client.write_all(&2_u64.to_le_bytes()).unwrap();
        client.write_all(&[2, 0]).unwrap();
        assert_eq!(
            receiver.recv(),
            Err(TcpTaskEdgeError::Frame(
                TaskEdgeFrameError::UnsupportedVersion { version: 2 }
            ))
        );
        assert_eq!(
            receiver.recv(),
            Err(TcpTaskEdgeError::Frame(
                TaskEdgeFrameError::UnsupportedVersion { version: 2 }
            ))
        );

        let listener = bind_listener();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        write_handshake(&mut client, 2, 5).unwrap();
        let mut receiver =
            TcpTaskEdgeReceiver::accept(&listener, 2, 5, StringSerializer, 1024).unwrap();
        client.write_all(&8_u64.to_le_bytes()).unwrap();
        client.write_all(&[1, 0]).unwrap();
        drop(client);

        assert_eq!(
            receiver.recv(),
            Err(TcpTaskEdgeError::UnexpectedEndOfStream)
        );
        assert_eq!(
            receiver.recv(),
            Err(TcpTaskEdgeError::UnexpectedEndOfStream)
        );
    }

    #[test]
    fn tcp_task_edge_rejects_frames_above_the_receiver_limit() {
        let listener = bind_listener();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        write_handshake(&mut client, 0, 0).unwrap();
        let mut receiver = TcpTaskEdgeReceiver::accept(
            &listener,
            0,
            0,
            StringSerializer,
            END_OF_PARTITION_FRAME_LENGTH,
        )
        .unwrap();
        client.write_all(&3_u64.to_le_bytes()).unwrap();

        assert!(matches!(
            receiver.recv(),
            Err(TcpTaskEdgeError::FrameTooLarge {
                frame_length: 3,
                max_frame_size: END_OF_PARTITION_FRAME_LENGTH,
            })
        ));
        assert!(matches!(
            receiver.recv(),
            Err(TcpTaskEdgeError::FrameTooLarge {
                frame_length: 3,
                max_frame_size: END_OF_PARTITION_FRAME_LENGTH,
            })
        ));
    }

    #[test]
    fn tcp_task_edge_rejects_key_group_metadata_on_received_control_events() {
        let listener = bind_listener();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        write_handshake(&mut client, 0, 0).unwrap();
        let mut receiver =
            TcpTaskEdgeReceiver::accept(&listener, 0, 0, StringSerializer, 1024).unwrap();
        let serializer = StreamElementSerializer::new(StringSerializer);
        let frame = encode_event_frame(
            &serializer,
            &StreamElement::Watermark(Watermark::new(1)),
            Some(4),
        )
        .unwrap();
        let frame_length = u64::try_from(frame.len()).unwrap();
        client.write_all(&frame_length.to_le_bytes()).unwrap();
        client.write_all(&frame).unwrap();

        assert_eq!(
            receiver.recv(),
            Err(TcpTaskEdgeError::KeyGroupOnControlEvent)
        );
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Synchronous TCP transport for serialized task-edge events.
//!
//! The connection wraps the flink-rs task-edge event format; it is not wire
//! compatible with Apache Flink's Java network protocol.

use std::collections::VecDeque;
use std::fmt;
use std::io::{self, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

use flink_rs_core::{
    StreamElement, StreamElementSerializationError, StreamElementSerializer, ValueSerializer,
};

use super::{
    DecodedTaskEdgeFrame, TaskEdgeConfigurationError, TaskEdgeFrameError, TaskEdgeRoute,
    TaskEdgeSendError, decode_task_edge_frame, encode_end_of_partition_frame, encode_event_frame,
    validate_route,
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
    /// The key-group ID could not be represented by the wire format.
    KeyGroupOverflow,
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
    /// A source subtask ID is outside the consumer's configured parallelism.
    InvalidSourceSubtask {
        /// The source subtask sent by the peer.
        source_subtask: usize,
        /// The configured source parallelism.
        source_parallelism: usize,
    },
    /// More than one connection claimed the same source subtask ID.
    DuplicateSourceSubtask {
        /// The duplicated source subtask ID.
        source_subtask: usize,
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
    /// A record-routing callback failed.
    Route(String),
    /// The routing callback selected an invalid destination set.
    InvalidRoute(TaskEdgeSendError),
    /// The TCP producer could not establish its target topology.
    Configuration(TaskEdgeConfigurationError),
    /// An operation on one target connection failed.
    TargetOperation {
        /// The destination subtask associated with the failed connection.
        target_subtask: usize,
        /// The operation that failed.
        operation: &'static str,
        /// The underlying connection error.
        error: Box<TcpTaskEdgeError>,
    },
    /// A TCP consumer synchronization lock was poisoned.
    SharedStatePoisoned,
    /// A bounded TCP consumer queue could not grow to hold a received event.
    QueueAllocationFailed {
        /// The source subtask whose queue could not grow.
        source_subtask: usize,
    },
    /// A TCP consumer reader panicked while processing a source connection.
    ReaderPanicked {
        /// The source subtask associated with the reader.
        source_subtask: usize,
        /// The panic payload, when it was a string.
        message: String,
    },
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
            Self::KeyGroupOverflow => {
                formatter.write_str("TCP task-edge key-group ID exceeds the wire format")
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
            Self::InvalidSourceSubtask {
                source_subtask,
                source_parallelism,
            } => write!(
                formatter,
                "TCP task-edge source subtask {source_subtask} is outside 0..{source_parallelism}"
            ),
            Self::DuplicateSourceSubtask { source_subtask } => write!(
                formatter,
                "TCP task-edge source subtask {source_subtask} connected more than once"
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
            Self::Route(message) => write!(formatter, "TCP task-edge routing failed: {message}"),
            Self::InvalidRoute(error) => write!(formatter, "invalid TCP task-edge route: {error}"),
            Self::Configuration(error) => {
                write!(formatter, "invalid TCP task-edge topology: {error}")
            }
            Self::TargetOperation {
                target_subtask,
                operation,
                error,
            } => write!(
                formatter,
                "TCP task-edge {operation} failed for target subtask {target_subtask}: {error}"
            ),
            Self::SharedStatePoisoned => {
                formatter.write_str("TCP task-edge consumer state was poisoned")
            }
            Self::QueueAllocationFailed { source_subtask } => write!(
                formatter,
                "could not grow the TCP task-edge queue for source subtask {source_subtask}"
            ),
            Self::ReaderPanicked {
                source_subtask,
                message,
            } => write!(
                formatter,
                "TCP task-edge reader for source subtask {source_subtask} panicked: {message}"
            ),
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

impl std::error::Error for TcpTaskEdgeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::InvalidRoute(error) => Some(error),
            Self::Configuration(error) => Some(error),
            Self::Frame(error) => Some(error),
            Self::Serialization(error) => Some(error),
            Self::TargetOperation { error, .. } => Some(error.as_ref()),
            _ => None,
        }
    }
}

type TcpRouteFn<T> = dyn Fn(usize, &T, usize) -> Result<TaskEdgeRoute, String> + Send + Sync;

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
    /// it when the edge is not carrying keyed routing information. A socket
    /// write error aborts the connection and makes this sender terminal.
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
            self.abort();
        }
        result
    }

    fn abort(&mut self) {
        self.finished = true;
        let _ = self.stream.shutdown(std::net::Shutdown::Both);
    }
}

/// Routes one source subtask's events to remote target subtasks over TCP.
///
/// Records follow the supplied routing callback. Control events are sent to
/// every target. Each target has a separate TCP connection, so a failure
/// while routing to several targets can leave some targets with the event and
/// others without it. After any target send fails, the producer aborts every
/// link without an end-of-partition marker and rejects later sends.
pub struct TcpTaskEdgeProducer<T, S> {
    source_subtask: usize,
    senders: Vec<TcpTaskEdgeSender<T, S>>,
    route: Box<TcpRouteFn<T>>,
    finished: bool,
}

impl<T, S> TcpTaskEdgeProducer<T, S>
where
    S: ValueSerializer<T> + Clone,
{
    /// Connects one source subtask to all target addresses in subtask order.
    ///
    /// The target parallelism is the number of addresses. Each target must be
    /// listening for this source subtask and the matching target subtask ID.
    /// The routing callback returns the selected targets and optional
    /// key-group metadata for each record.
    pub fn connect<F, E>(
        source_subtask: usize,
        target_addresses: &[SocketAddr],
        serializer: S,
        max_frame_size: usize,
        route: F,
    ) -> Result<Self, TcpTaskEdgeError>
    where
        F: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        validate_frame_limit(max_frame_size)?;
        if target_addresses.is_empty() {
            return Err(TcpTaskEdgeError::Configuration(
                TaskEdgeConfigurationError::ZeroTargetParallelism,
            ));
        }

        let mut senders = Vec::new();
        senders
            .try_reserve_exact(target_addresses.len())
            .map_err(|_| {
                TcpTaskEdgeError::Configuration(TaskEdgeConfigurationError::TopologyTooLarge)
            })?;
        for (target_subtask, address) in target_addresses.iter().copied().enumerate() {
            match TcpTaskEdgeSender::connect(
                address,
                source_subtask,
                target_subtask,
                serializer.clone(),
                max_frame_size,
            ) {
                Ok(sender) => senders.push(sender),
                Err(error) => {
                    for sender in &mut senders {
                        sender.abort();
                    }
                    return Err(target_operation(target_subtask, "connect", error));
                }
            }
        }

        Ok(Self {
            source_subtask,
            senders,
            route: Box::new(move |source, value, parallelism| {
                route(source, value, parallelism).map_err(|error| error.to_string())
            }),
            finished: false,
        })
    }

    /// Returns the source subtask represented by this producer.
    pub const fn source_subtask(&self) -> usize {
        self.source_subtask
    }

    /// Returns the number of connected target subtasks.
    pub fn target_parallelism(&self) -> usize {
        self.senders.len()
    }

    /// Routes one record or broadcasts one control event.
    pub fn send(&mut self, element: &StreamElement<T>) -> Result<(), TcpTaskEdgeError> {
        self.send_with_route(element, None)
    }

    /// Sends one event using an optional explicit record route.
    ///
    /// A route override is used only for records. Control events are always
    /// broadcast to every target. When `route` is `None`, records use the
    /// routing callback configured when this producer was created.
    pub fn send_with_route(
        &mut self,
        element: &StreamElement<T>,
        route: Option<&TaskEdgeRoute>,
    ) -> Result<(), TcpTaskEdgeError> {
        if self.finished {
            return Err(TcpTaskEdgeError::ProducerFinished);
        }

        match element {
            StreamElement::Record(record) => {
                let route = match route {
                    Some(route) => route.clone(),
                    None => (self.route)(self.source_subtask, record.value(), self.senders.len())
                        .map_err(TcpTaskEdgeError::Route)?,
                };
                validate_route(&route, self.senders.len())
                    .map_err(TcpTaskEdgeError::InvalidRoute)?;
                for &target_subtask in route.target_subtasks() {
                    if let Err(error) =
                        self.senders[target_subtask].send(element, route.key_group())
                    {
                        self.terminate_after_send_error();
                        return Err(target_operation(target_subtask, "send", error));
                    }
                }
                Ok(())
            }
            _ => {
                for target_subtask in 0..self.senders.len() {
                    if let Err(error) = self.senders[target_subtask].send(element, None) {
                        self.terminate_after_send_error();
                        return Err(target_operation(target_subtask, "send", error));
                    }
                }
                Ok(())
            }
        }
    }

    fn terminate_after_send_error(&mut self) {
        self.finished = true;
        for sender in &mut self.senders {
            sender.abort();
        }
    }

    /// Sends end-of-partition to every target connection.
    pub fn finish(&mut self) -> Result<(), TcpTaskEdgeError> {
        if self.finished {
            return Err(TcpTaskEdgeError::ProducerFinished);
        }
        self.finished = true;

        let mut first_error = None;
        for (target_subtask, sender) in self.senders.iter_mut().enumerate() {
            if let Err(error) = sender.finish() {
                first_error
                    .get_or_insert_with(|| target_operation(target_subtask, "finish", error));
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

fn target_operation(
    target_subtask: usize,
    operation: &'static str,
    error: TcpTaskEdgeError,
) -> TcpTaskEdgeError {
    TcpTaskEdgeError::TargetOperation {
        target_subtask,
        operation,
        error: Box::new(error),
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
        accept_tcp_receiver::<T, S>(
            listener,
            Some(expected_source_subtask),
            target_subtask,
            serializer,
            max_frame_size,
        )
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

fn accept_tcp_receiver<T, S>(
    listener: &TcpListener,
    expected_source_subtask: Option<usize>,
    target_subtask: usize,
    serializer: S,
    max_frame_size: usize,
) -> Result<TcpTaskEdgeReceiver<T, S>, TcpTaskEdgeError>
where
    S: ValueSerializer<T>,
{
    validate_frame_limit(max_frame_size)?;
    let (mut stream, _) = listener
        .accept()
        .map_err(|error| io_error("accept connection", error))?;
    stream
        .set_nodelay(true)
        .map_err(|error| io_error("set TCP_NODELAY", error))?;
    let (source_subtask, actual_target) = read_handshake(&mut stream)?;
    if let Some(expected_source_subtask) = expected_source_subtask {
        if source_subtask != expected_source_subtask {
            return Err(TcpTaskEdgeError::SourceSubtaskMismatch {
                expected: expected_source_subtask,
                actual: source_subtask,
            });
        }
    }
    if actual_target != target_subtask {
        return Err(TcpTaskEdgeError::TargetSubtaskMismatch {
            expected: target_subtask,
            actual: actual_target,
        });
    }

    Ok(TcpTaskEdgeReceiver {
        stream,
        source_subtask,
        target_subtask,
        serializer: StreamElementSerializer::new(serializer),
        max_frame_size,
        finished: false,
        terminal_error: None,
    })
}

/// Receives a bounded fan-in of TCP task-edge event streams.
///
/// The consumer accepts one connection for each configured source subtask,
/// then reads each source on a dedicated worker. Events from one source stay
/// in FIFO order. When multiple sources have data ready, `recv` services them
/// in round-robin order. Each source queue holds at most `buffer_capacity`
/// decoded events; a full queue pauses its reader and applies TCP backpressure.
pub struct TcpTaskEdgeConsumer<T> {
    target_subtask: usize,
    source_parallelism: usize,
    shared: Arc<TcpTaskEdgeConsumerShared<T>>,
    shutdown_streams: Vec<TcpStream>,
    workers: Vec<JoinHandle<()>>,
    completed_sources: Vec<bool>,
    completed_source_count: usize,
    next_source: usize,
    finished: bool,
    terminal_error: Option<TcpTaskEdgeError>,
}

impl<T> TcpTaskEdgeConsumer<T>
where
    T: Send + 'static,
{
    /// Accepts one connection for each source subtask in any arrival order.
    ///
    /// Each connection must use the given `target_subtask` and a unique source
    /// ID in `0..source_parallelism`. `buffer_capacity` is the maximum number
    /// of decoded events queued for each source and must be positive. The
    /// configured frame limit applies to each encoded frame, excluding its
    /// eight-byte TCP length prefix.
    pub fn accept<S>(
        listener: &TcpListener,
        source_parallelism: usize,
        target_subtask: usize,
        serializer: S,
        max_frame_size: usize,
        buffer_capacity: usize,
    ) -> Result<Self, TcpTaskEdgeError>
    where
        S: ValueSerializer<T> + Clone + Send + 'static,
    {
        if source_parallelism == 0 {
            return Err(TcpTaskEdgeError::Configuration(
                TaskEdgeConfigurationError::ZeroSourceParallelism,
            ));
        }
        if buffer_capacity == 0 {
            return Err(TcpTaskEdgeError::Configuration(
                TaskEdgeConfigurationError::ZeroBufferCapacity,
            ));
        }
        if source_parallelism.checked_mul(buffer_capacity).is_none() {
            return Err(TcpTaskEdgeError::Configuration(
                TaskEdgeConfigurationError::TopologyTooLarge,
            ));
        }
        validate_frame_limit(max_frame_size)?;

        let mut receivers_by_source = try_vec_with_capacity(source_parallelism)?;
        receivers_by_source.resize_with(source_parallelism, || None);
        for _ in 0..source_parallelism {
            let receiver = accept_tcp_receiver::<T, S>(
                listener,
                None,
                target_subtask,
                serializer.clone(),
                max_frame_size,
            )?;
            let source_subtask = receiver.source_subtask();
            if source_subtask >= source_parallelism {
                return Err(TcpTaskEdgeError::InvalidSourceSubtask {
                    source_subtask,
                    source_parallelism,
                });
            }
            if receivers_by_source[source_subtask].is_some() {
                return Err(TcpTaskEdgeError::DuplicateSourceSubtask { source_subtask });
            }
            receivers_by_source[source_subtask] = Some(receiver);
        }

        let mut receivers = try_vec_with_capacity(source_parallelism)?;
        for receiver in receivers_by_source {
            receivers.push(receiver.expect("all source subtask IDs were accepted exactly once"));
        }
        let mut shutdown_streams = try_vec_with_capacity(source_parallelism)?;
        for receiver in &receivers {
            shutdown_streams.push(
                receiver
                    .stream
                    .try_clone()
                    .map_err(|error| io_error("clone consumer socket", error))?,
            );
        }
        let shared = Arc::new(TcpTaskEdgeConsumerShared::new(
            source_parallelism,
            buffer_capacity,
        )?);
        let completed_sources = try_filled_vec(source_parallelism, false)?;
        let mut workers = try_vec_with_capacity(source_parallelism)?;

        for (source_subtask, receiver) in receivers.into_iter().enumerate() {
            let worker_shared = Arc::clone(&shared);
            let spawn_result = thread::Builder::new()
                .name(format!("tcp-task-edge-{source_subtask}"))
                .spawn(move || {
                    tcp_task_edge_reader(source_subtask, receiver, worker_shared);
                });
            match spawn_result {
                Ok(worker) => workers.push(worker),
                Err(error) => {
                    stop_tcp_task_edge_workers(&shared, &shutdown_streams, &mut workers);
                    return Err(io_error("spawn consumer reader", error));
                }
            }
        }

        Ok(Self {
            target_subtask,
            source_parallelism,
            shared,
            shutdown_streams,
            workers,
            completed_sources,
            completed_source_count: 0,
            next_source: 0,
            finished: false,
            terminal_error: None,
        })
    }

    /// Returns the target subtask represented by this consumer.
    pub const fn target_subtask(&self) -> usize {
        self.target_subtask
    }

    /// Returns the number of connected source subtasks.
    pub const fn source_parallelism(&self) -> usize {
        self.source_parallelism
    }

    /// Receives the next event, returning `None` after all sources finish.
    ///
    /// Events from each source are returned in FIFO order. When several
    /// sources have events ready, they are serviced in round-robin order. A
    /// source failure is returned after its already received events, then is
    /// returned on every later call as a terminal error.
    pub fn recv(&mut self) -> Result<Option<super::ReceivedTaskEvent<T>>, TcpTaskEdgeError> {
        if let Some(error) = &self.terminal_error {
            return Err(error.clone());
        }
        if self.finished {
            return Ok(None);
        }

        loop {
            let mut state = self
                .shared
                .state
                .lock()
                .map_err(|_| TcpTaskEdgeError::SharedStatePoisoned)?;
            for offset in 0..self.source_parallelism {
                let source_subtask = (self.next_source + offset) % self.source_parallelism;
                if let Some(event) = state.queues[source_subtask].pop_front() {
                    self.next_source = (source_subtask + 1) % self.source_parallelism;
                    self.shared.changed.notify_all();
                    drop(state);
                    return Ok(Some(event));
                }

                if state.source_done[source_subtask] && !self.completed_sources[source_subtask] {
                    if let Some(error) = &state.source_errors[source_subtask] {
                        self.terminal_error = Some(error.clone());
                        return Err(error.clone());
                    }
                    self.completed_sources[source_subtask] = true;
                    self.completed_source_count += 1;
                }
            }

            if self.completed_source_count == self.source_parallelism {
                self.finished = true;
                return Ok(None);
            }
            state = self
                .shared
                .changed
                .wait(state)
                .map_err(|_| TcpTaskEdgeError::SharedStatePoisoned)?;
            drop(state);
        }
    }
}

impl<T> Drop for TcpTaskEdgeConsumer<T> {
    fn drop(&mut self) {
        stop_tcp_task_edge_workers(&self.shared, &self.shutdown_streams, &mut self.workers);
    }
}

struct TcpTaskEdgeConsumerShared<T> {
    state: Mutex<TcpTaskEdgeConsumerState<T>>,
    changed: Condvar,
    buffer_capacity: usize,
}

impl<T> TcpTaskEdgeConsumerShared<T> {
    fn new(source_parallelism: usize, buffer_capacity: usize) -> Result<Self, TcpTaskEdgeError> {
        let mut queues = try_vec_with_capacity(source_parallelism)?;
        for _ in 0..source_parallelism {
            queues.push(VecDeque::new());
        }
        Ok(Self {
            state: Mutex::new(TcpTaskEdgeConsumerState {
                queues,
                source_errors: try_filled_vec(source_parallelism, None)?,
                source_done: try_filled_vec(source_parallelism, false)?,
                closed: false,
            }),
            changed: Condvar::new(),
            buffer_capacity,
        })
    }
}

struct TcpTaskEdgeConsumerState<T> {
    queues: Vec<VecDeque<super::ReceivedTaskEvent<T>>>,
    source_errors: Vec<Option<TcpTaskEdgeError>>,
    source_done: Vec<bool>,
    closed: bool,
}

fn tcp_task_edge_reader<T, S>(
    source_subtask: usize,
    mut receiver: TcpTaskEdgeReceiver<T, S>,
    shared: Arc<TcpTaskEdgeConsumerShared<T>>,
) where
    T: Send + 'static,
    S: ValueSerializer<T> + Send + 'static,
{
    let result = catch_unwind(AssertUnwindSafe(|| {
        loop {
            match receiver.recv() {
                Ok(Some(event)) => {
                    if !enqueue_tcp_task_edge_event(source_subtask, event, &shared) {
                        return;
                    }
                }
                Ok(None) => {
                    finish_tcp_task_edge_source(source_subtask, None, &shared);
                    return;
                }
                Err(error) => {
                    finish_tcp_task_edge_source(source_subtask, Some(error), &shared);
                    return;
                }
            }
        }
    }));
    if let Err(payload) = result {
        finish_tcp_task_edge_source(
            source_subtask,
            Some(TcpTaskEdgeError::ReaderPanicked {
                source_subtask,
                message: panic_payload_message(payload.as_ref()),
            }),
            &shared,
        );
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

fn enqueue_tcp_task_edge_event<T>(
    source_subtask: usize,
    event: super::ReceivedTaskEvent<T>,
    shared: &TcpTaskEdgeConsumerShared<T>,
) -> bool {
    let Ok(mut state) = shared.state.lock() else {
        return false;
    };
    let mut event = Some(event);
    loop {
        if state.closed {
            return false;
        }
        if state.queues[source_subtask].len() < shared.buffer_capacity {
            if state.queues[source_subtask].try_reserve(1).is_err() {
                state.source_errors[source_subtask] =
                    Some(TcpTaskEdgeError::QueueAllocationFailed { source_subtask });
                state.source_done[source_subtask] = true;
                shared.changed.notify_all();
                return false;
            }
            state.queues[source_subtask].push_back(event.take().expect("event is queued once"));
            shared.changed.notify_all();
            return true;
        }
        let Ok(next_state) = shared.changed.wait(state) else {
            return false;
        };
        state = next_state;
    }
}

fn finish_tcp_task_edge_source<T>(
    source_subtask: usize,
    error: Option<TcpTaskEdgeError>,
    shared: &TcpTaskEdgeConsumerShared<T>,
) {
    let Ok(mut state) = shared.state.lock() else {
        return;
    };
    if !state.closed {
        state.source_errors[source_subtask] = error;
        state.source_done[source_subtask] = true;
        shared.changed.notify_all();
    }
}

fn stop_tcp_task_edge_workers<T>(
    shared: &TcpTaskEdgeConsumerShared<T>,
    shutdown_streams: &[TcpStream],
    workers: &mut Vec<JoinHandle<()>>,
) {
    let mut state = match shared.state.lock() {
        Ok(state) => state,
        Err(poisoned) => poisoned.into_inner(),
    };
    state.closed = true;
    shared.changed.notify_all();
    drop(state);

    for stream in shutdown_streams {
        let _ = stream.shutdown(std::net::Shutdown::Both);
    }
    for worker in workers.drain(..) {
        let _ = worker.join();
    }
}

fn try_vec_with_capacity<T>(capacity: usize) -> Result<Vec<T>, TcpTaskEdgeError> {
    let mut values = Vec::new();
    values.try_reserve_exact(capacity).map_err(|_| {
        TcpTaskEdgeError::Configuration(TaskEdgeConfigurationError::TopologyTooLarge)
    })?;
    Ok(values)
}

fn try_filled_vec<T: Clone>(length: usize, value: T) -> Result<Vec<T>, TcpTaskEdgeError> {
    let mut values = try_vec_with_capacity(length)?;
    values.resize(length, value);
    Ok(values)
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
        TaskEdgeSendError::KeyGroupOverflow => TcpTaskEdgeError::KeyGroupOverflow,
        TaskEdgeSendError::FrameLengthOverflow => TcpTaskEdgeError::FrameLengthOverflow,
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
    use std::convert::Infallible;
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::thread;
    use std::time::{Duration, Instant};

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

    #[derive(Clone, Copy)]
    struct PanickingDeserializer;

    impl ValueSerializer<String> for PanickingDeserializer {
        type Error = String;

        fn serialize(&self, value: &String, output: &mut Vec<u8>) -> Result<(), Self::Error> {
            output.extend_from_slice(value.as_bytes());
            Ok(())
        }

        fn deserialize(&self, _bytes: &[u8]) -> Result<String, Self::Error> {
            panic!("deserializer panicked");
        }
    }

    struct TargetIndexedSerializer {
        next_clone: Arc<AtomicUsize>,
        clone_index: usize,
    }

    impl Clone for TargetIndexedSerializer {
        fn clone(&self) -> Self {
            Self {
                next_clone: Arc::clone(&self.next_clone),
                clone_index: self.next_clone.fetch_add(1, Ordering::Relaxed),
            }
        }
    }

    impl ValueSerializer<String> for TargetIndexedSerializer {
        type Error = String;

        fn serialize(&self, value: &String, output: &mut Vec<u8>) -> Result<(), Self::Error> {
            if self.clone_index == 1 {
                return Err("second target rejected record".to_owned());
            }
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
    fn tcp_task_edge_producer_routes_records_and_broadcasts_controls() {
        let listeners = [bind_listener(), bind_listener()];
        let addresses = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap())
            .collect::<Vec<_>>();
        let mut producer = TcpTaskEdgeProducer::connect(
            3,
            &addresses,
            StringSerializer,
            1024,
            |source_subtask, value, target_parallelism| {
                assert_eq!(source_subtask, 3);
                assert_eq!(target_parallelism, 2);
                let target = value.parse::<usize>().unwrap();
                Ok::<_, Infallible>(TaskEdgeRoute::single(target).with_key_group(19))
            },
        )
        .unwrap();
        let mut receivers = listeners
            .iter()
            .enumerate()
            .map(|(target_subtask, listener)| {
                TcpTaskEdgeReceiver::accept(listener, 3, target_subtask, StringSerializer, 1024)
            })
            .collect::<Result<Vec<_>, _>>()
            .unwrap();

        let record_zero = StreamElement::Record(StreamRecord::with_timestamp("0".to_owned(), 10));
        let record_one = StreamElement::Record(StreamRecord::with_timestamp("1".to_owned(), 20));
        producer.send(&record_zero).unwrap();
        producer.send(&record_one).unwrap();
        let controls = [
            StreamElement::Watermark(Watermark::new(30)),
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
        ];
        for control in &controls {
            producer.send(control).unwrap();
        }
        producer.finish().unwrap();

        for (target_subtask, receiver) in receivers.iter_mut().enumerate() {
            let record = receiver.recv().unwrap().unwrap();
            assert_eq!(record.target_subtask(), target_subtask);
            assert_eq!(record.key_group(), Some(19));
            assert_eq!(
                record.element(),
                if target_subtask == 0 {
                    &record_zero
                } else {
                    &record_one
                }
            );
            for expected in &controls {
                assert_eq!(receiver.recv().unwrap().unwrap().element(), expected);
            }
            assert!(receiver.recv().unwrap().is_none());
        }
        assert_eq!(
            producer.send(&record_zero),
            Err(TcpTaskEdgeError::ProducerFinished)
        );
    }

    #[test]
    fn tcp_task_edge_producer_aborts_connected_targets_when_later_connect_fails() {
        let listener = bind_listener();
        let first_address = listener.local_addr().unwrap();
        let refused_address = SocketAddr::from(([127, 0, 0, 1], 0));

        assert!(matches!(
            TcpTaskEdgeProducer::connect(
                0,
                &[first_address, refused_address],
                StringSerializer,
                1024,
                |_, _, _| Ok::<_, Infallible>(TaskEdgeRoute::single(0)),
            ),
            Err(TcpTaskEdgeError::TargetOperation {
                target_subtask: 1,
                operation: "connect",
                ..
            })
        ));

        let mut receiver =
            TcpTaskEdgeReceiver::accept(&listener, 0, 0, StringSerializer, 1024).unwrap();
        assert_eq!(
            receiver.recv(),
            Err(TcpTaskEdgeError::UnexpectedEndOfStream)
        );
    }

    #[test]
    fn tcp_task_edge_sender_aborts_after_a_socket_write_error() {
        let listener = bind_listener();
        let address = listener.local_addr().unwrap();
        let (sender_failed, sender_failure_received) = mpsc::channel();
        let receiver_thread = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            read_handshake(&mut stream).unwrap();
            let mut frame_length = [0; LENGTH_PREFIX_LENGTH];
            stream.read_exact(&mut frame_length).unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(3)))
                .unwrap();
            sender_failure_received
                .recv_timeout(Duration::from_secs(5))
                .unwrap();

            let mut buffer = [0; 8192];
            loop {
                match stream.read(&mut buffer) {
                    Ok(0) => return true,
                    Ok(_) => {}
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    Err(error) => {
                        return matches!(
                            error.kind(),
                            io::ErrorKind::ConnectionReset
                                | io::ErrorKind::ConnectionAborted
                                | io::ErrorKind::BrokenPipe
                        );
                    }
                }
            }
        });
        let mut sender =
            TcpTaskEdgeSender::connect(address, 0, 0, StringSerializer, 18 * 1024 * 1024).unwrap();
        sender
            .stream
            .set_write_timeout(Some(Duration::from_millis(250)))
            .unwrap();

        let sender_thread = thread::spawn(move || {
            let large_record = record(&"x".repeat(16 * 1024 * 1024));
            let send_result = sender.send(&large_record, None);
            (send_result, sender)
        });
        let (send_result, mut sender) = sender_thread.join().unwrap();
        let send_failed = matches!(send_result, Err(TcpTaskEdgeError::Io { .. }));
        sender_failed.send(()).unwrap();
        assert!(send_failed);
        assert!(receiver_thread.join().unwrap());
        assert_eq!(
            sender.send(&record("after failure"), None),
            Err(TcpTaskEdgeError::ProducerFinished)
        );
        assert_eq!(sender.finish(), Err(TcpTaskEdgeError::ProducerFinished));
    }

    #[test]
    fn tcp_task_edge_producer_aborts_all_targets_after_a_send_failure() {
        let listeners = [bind_listener(), bind_listener()];
        let addresses = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap())
            .collect::<Vec<_>>();
        let serializer = TargetIndexedSerializer {
            next_clone: Arc::new(AtomicUsize::new(0)),
            clone_index: usize::MAX,
        };
        let mut producer = TcpTaskEdgeProducer::connect(
            0,
            &addresses,
            serializer,
            1024,
            |_, _, target_parallelism| Ok::<_, Infallible>(TaskEdgeRoute::all(target_parallelism)),
        )
        .unwrap();
        let mut receivers = listeners
            .iter()
            .enumerate()
            .map(|(target_subtask, listener)| {
                TcpTaskEdgeReceiver::accept(listener, 0, target_subtask, StringSerializer, 1024)
            })
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let event = record("first target received this record");

        assert!(matches!(
            producer.send(&event),
            Err(TcpTaskEdgeError::TargetOperation {
                target_subtask: 1,
                operation: "send",
                ..
            })
        ));
        assert_eq!(
            producer.send(&event),
            Err(TcpTaskEdgeError::ProducerFinished)
        );

        assert_eq!(receivers[0].recv().unwrap().unwrap().element(), &event);
        assert_eq!(
            receivers[0].recv(),
            Err(TcpTaskEdgeError::UnexpectedEndOfStream)
        );
        assert_eq!(
            receivers[1].recv(),
            Err(TcpTaskEdgeError::UnexpectedEndOfStream)
        );
    }

    #[test]
    fn tcp_task_edge_producer_and_consumer_shuffle_records_over_multiple_sources() {
        let listeners = [bind_listener(), bind_listener()];
        let addresses = listeners
            .iter()
            .map(|listener| listener.local_addr().unwrap())
            .collect::<Vec<_>>();
        let consumers = listeners
            .iter()
            .enumerate()
            .map(|(target_subtask, listener)| {
                let listener = listener.try_clone().unwrap();
                thread::spawn(move || {
                    let mut consumer = TcpTaskEdgeConsumer::accept(
                        &listener,
                        2,
                        target_subtask,
                        StringSerializer,
                        1024,
                        2,
                    )
                    .unwrap();
                    let mut records = Vec::new();
                    let mut control_sources = Vec::new();
                    while let Some(event) = consumer.recv().unwrap() {
                        match event.element() {
                            StreamElement::Record(record) => records.push((
                                event.source_subtask(),
                                record.value().clone(),
                                event.key_group(),
                            )),
                            StreamElement::Watermark(_) => {
                                control_sources.push(event.source_subtask());
                            }
                            _ => panic!("unexpected task-edge event"),
                        }
                    }
                    (records, control_sources)
                })
            })
            .collect::<Vec<_>>();

        let producers = (0..2)
            .map(|source_subtask| {
                TcpTaskEdgeProducer::connect(
                    source_subtask,
                    &addresses,
                    StringSerializer,
                    1024,
                    |_, value, target_parallelism| {
                        let key = value.parse::<usize>().unwrap();
                        Ok::<_, Infallible>(
                            TaskEdgeRoute::single(key % target_parallelism).with_key_group(key),
                        )
                    },
                )
                .unwrap()
            })
            .collect::<Vec<_>>();
        let producers = producers
            .into_iter()
            .enumerate()
            .map(|(source_subtask, mut producer)| {
                thread::spawn(move || {
                    for value in 0..4 {
                        producer.send(&record(&value.to_string())).unwrap();
                    }
                    producer
                        .send(&StreamElement::Watermark(Watermark::new(
                            100 + i64::try_from(source_subtask).unwrap(),
                        )))
                        .unwrap();
                    producer.finish().unwrap();
                })
            })
            .collect::<Vec<_>>();

        for producer in producers {
            producer.join().unwrap();
        }
        for (target_subtask, consumer) in consumers.into_iter().enumerate() {
            let (mut records, mut control_sources) = consumer.join().unwrap();
            records.sort();
            control_sources.sort();
            let expected = (0..2)
                .flat_map(|source_subtask| {
                    (0..4)
                        .filter(move |value| *value % 2 == target_subtask)
                        .map(move |value| (source_subtask, value.to_string(), Some(value)))
                })
                .collect::<Vec<_>>();
            assert_eq!(records, expected);
            assert_eq!(control_sources, vec![0, 1]);
        }
    }

    #[test]
    fn tcp_task_edge_producer_rejects_invalid_routes_without_closing_links() {
        let listener = bind_listener();
        let address = listener.local_addr().unwrap();
        let mut producer =
            TcpTaskEdgeProducer::connect(0, &[address], StringSerializer, 1024, |_, _, _| {
                Ok::<_, Infallible>(TaskEdgeRoute::new(Vec::new()))
            })
            .unwrap();
        let mut receiver =
            TcpTaskEdgeReceiver::accept(&listener, 0, 0, StringSerializer, 1024).unwrap();

        assert_eq!(
            producer.send(&record("record")),
            Err(TcpTaskEdgeError::InvalidRoute(TaskEdgeSendError::NoTargets))
        );
        producer.finish().unwrap();
        assert!(receiver.recv().unwrap().is_none());
    }

    #[test]
    fn tcp_task_edge_producer_reports_route_callback_errors() {
        let listener = bind_listener();
        let address = listener.local_addr().unwrap();
        let mut producer =
            TcpTaskEdgeProducer::connect(0, &[address], StringSerializer, 1024, |_, _, _| {
                Err::<TaskEdgeRoute, _>("route rejected")
            })
            .unwrap();
        let mut receiver =
            TcpTaskEdgeReceiver::accept(&listener, 0, 0, StringSerializer, 1024).unwrap();

        assert_eq!(
            producer.send(&record("record")),
            Err(TcpTaskEdgeError::Route("route rejected".to_owned()))
        );
        producer.finish().unwrap();
        assert!(receiver.recv().unwrap().is_none());
    }

    #[test]
    fn tcp_task_edge_consumer_fans_in_sources_in_fifo_order() {
        let listener = bind_listener();
        let address = listener.local_addr().unwrap();
        // Connect out of order to make sure the handshake IDs determine slots.
        let sender_one = TcpTaskEdgeSender::connect(address, 1, 4, StringSerializer, 1024).unwrap();
        let sender_zero =
            TcpTaskEdgeSender::connect(address, 0, 4, StringSerializer, 1024).unwrap();
        let mut consumer =
            TcpTaskEdgeConsumer::accept(&listener, 2, 4, StringSerializer, 1024, 3).unwrap();

        assert_eq!(consumer.target_subtask(), 4);
        assert_eq!(consumer.source_parallelism(), 2);

        let producers = [
            thread::spawn(move || {
                let mut sender = sender_zero;
                for sequence in 0..3 {
                    sender
                        .send(&record(&format!("0-{sequence}")), None)
                        .unwrap();
                }
                sender.finish().unwrap();
            }),
            thread::spawn(move || {
                let mut sender = sender_one;
                for sequence in 0..3 {
                    sender
                        .send(&record(&format!("1-{sequence}")), None)
                        .unwrap();
                }
                sender.finish().unwrap();
            }),
        ];

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut state = consumer.shared.state.lock().unwrap();
        while state.queues.iter().any(|queue| queue.len() != 3) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(!remaining.is_zero(), "reader queues did not fill");
            let (next_state, timeout) = consumer
                .shared
                .changed
                .wait_timeout(state, remaining)
                .unwrap();
            state = next_state;
            assert!(
                !timeout.timed_out() || state.queues.iter().all(|queue| queue.len() == 3),
                "reader queues did not fill"
            );
        }
        drop(state);

        let mut events_by_source = [Vec::new(), Vec::new()];
        let mut source_order = Vec::new();
        while let Some(event) = consumer.recv().unwrap() {
            let StreamElement::Record(record) = event.element() else {
                panic!("expected a record from the sender");
            };
            source_order.push(event.source_subtask());
            events_by_source[event.source_subtask()].push(record.value().clone());
        }
        for producer in producers {
            producer.join().unwrap();
        }
        assert_eq!(
            events_by_source[0],
            vec!["0-0".to_owned(), "0-1".to_owned(), "0-2".to_owned()]
        );
        assert_eq!(
            events_by_source[1],
            vec!["1-0".to_owned(), "1-1".to_owned(), "1-2".to_owned()]
        );
        assert_eq!(source_order, vec![0, 1, 0, 1, 0, 1]);
        assert!(consumer.recv().unwrap().is_none());
    }

    #[test]
    fn tcp_task_edge_consumer_rejects_zero_topology_and_buffer_capacity() {
        let listener = bind_listener();

        assert!(matches!(
            TcpTaskEdgeConsumer::<String>::accept(&listener, 0, 0, StringSerializer, 1024, 1,),
            Err(TcpTaskEdgeError::Configuration(
                TaskEdgeConfigurationError::ZeroSourceParallelism
            ))
        ));
        assert!(matches!(
            TcpTaskEdgeConsumer::<String>::accept(&listener, 1, 0, StringSerializer, 1024, 0,),
            Err(TcpTaskEdgeError::Configuration(
                TaskEdgeConfigurationError::ZeroBufferCapacity
            ))
        ));
        assert!(matches!(
            TcpTaskEdgeConsumer::<String>::accept(
                &listener,
                usize::MAX,
                0,
                StringSerializer,
                1024,
                2,
            ),
            Err(TcpTaskEdgeError::Configuration(
                TaskEdgeConfigurationError::TopologyTooLarge
            ))
        ));
    }

    #[test]
    fn tcp_task_edge_consumer_resumes_after_a_bounded_queue_is_drained() {
        let listener = bind_listener();
        let mut sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            0,
            0,
            StringSerializer,
            1024,
        )
        .unwrap();
        let mut consumer =
            TcpTaskEdgeConsumer::accept(&listener, 1, 0, StringSerializer, 1024, 1).unwrap();
        let first = record("first");
        let second = record("second");
        sender.send(&first, None).unwrap();
        sender.send(&second, None).unwrap();
        sender.finish().unwrap();

        assert_eq!(consumer.recv().unwrap().unwrap().element(), &first);
        assert_eq!(consumer.recv().unwrap().unwrap().element(), &second);
        assert!(consumer.recv().unwrap().is_none());
    }

    #[test]
    fn tcp_task_edge_consumer_rejects_out_of_range_source_subtasks() {
        let listener = bind_listener();
        let sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            2,
            0,
            StringSerializer,
            1024,
        )
        .unwrap();

        assert!(matches!(
            TcpTaskEdgeConsumer::<String>::accept(&listener, 2, 0, StringSerializer, 1024, 1,),
            Err(TcpTaskEdgeError::InvalidSourceSubtask {
                source_subtask: 2,
                source_parallelism: 2,
            })
        ));
        drop(sender);
    }

    #[test]
    fn tcp_task_edge_consumer_rejects_duplicate_source_subtasks() {
        let listener = bind_listener();
        let address = listener.local_addr().unwrap();
        let senders = [
            TcpTaskEdgeSender::connect(address, 0, 0, StringSerializer, 1024).unwrap(),
            TcpTaskEdgeSender::connect(address, 0, 0, StringSerializer, 1024).unwrap(),
        ];

        assert!(matches!(
            TcpTaskEdgeConsumer::<String>::accept(&listener, 2, 0, StringSerializer, 1024, 1,),
            Err(TcpTaskEdgeError::DuplicateSourceSubtask { source_subtask: 0 })
        ));
        drop(senders);
    }

    #[test]
    fn tcp_task_edge_consumer_retains_source_errors_after_queued_events() {
        let listener = bind_listener();
        let sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            0,
            0,
            StringSerializer,
            1024,
        )
        .unwrap();
        let mut consumer =
            TcpTaskEdgeConsumer::accept(&listener, 1, 0, StringSerializer, 1024, 1).unwrap();
        let sent = record("before disconnect");
        let mut sender = sender;
        sender.send(&sent, None).unwrap();
        drop(sender);

        assert_eq!(consumer.recv().unwrap().unwrap().element(), &sent);
        assert_eq!(
            consumer.recv(),
            Err(TcpTaskEdgeError::UnexpectedEndOfStream)
        );
        assert_eq!(
            consumer.recv(),
            Err(TcpTaskEdgeError::UnexpectedEndOfStream)
        );
    }

    #[test]
    fn tcp_task_edge_consumer_reports_reader_panics_instead_of_hanging() {
        let listener = bind_listener();
        let mut sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            0,
            0,
            StringSerializer,
            1024,
        )
        .unwrap();
        let mut consumer =
            TcpTaskEdgeConsumer::accept(&listener, 1, 0, PanickingDeserializer, 1024, 1).unwrap();
        sender.send(&record("panic"), None).unwrap();

        let expected = TcpTaskEdgeError::ReaderPanicked {
            source_subtask: 0,
            message: "deserializer panicked".to_owned(),
        };
        assert_eq!(consumer.recv(), Err(expected.clone()));
        assert_eq!(consumer.recv(), Err(expected));
    }

    #[test]
    fn tcp_task_edge_consumer_drop_shuts_down_reader_blocked_on_socket() {
        let listener = bind_listener();
        let mut sender = TcpTaskEdgeSender::connect(
            listener.local_addr().unwrap(),
            0,
            0,
            StringSerializer,
            1024,
        )
        .unwrap();
        let consumer =
            TcpTaskEdgeConsumer::accept(&listener, 1, 0, StringSerializer, 1024, 1).unwrap();
        let (sent_first, received_first) = mpsc::channel();
        let (release_sender, wait_for_release) = mpsc::channel();
        let producer = thread::spawn(move || {
            sender.send(&record("first"), None).unwrap();
            sent_first.send(()).unwrap();
            wait_for_release.recv().unwrap();
        });
        received_first.recv_timeout(Duration::from_secs(5)).unwrap();

        let deadline = Instant::now() + Duration::from_secs(5);
        let mut state = consumer.shared.state.lock().unwrap();
        while state.queues[0].is_empty() {
            let remaining = deadline.saturating_duration_since(Instant::now());
            assert!(
                !remaining.is_zero(),
                "reader did not fill the bounded queue"
            );
            let (next_state, timeout) = consumer
                .shared
                .changed
                .wait_timeout(state, remaining)
                .unwrap();
            state = next_state;
            assert!(
                !timeout.timed_out() || !state.queues[0].is_empty(),
                "reader did not fill the bounded queue"
            );
        }
        assert_eq!(state.queues[0].len(), 1);
        drop(state);

        let (dropped_sender, wait_for_drop) = mpsc::channel();
        let dropper = thread::spawn(move || {
            drop(consumer);
            dropped_sender.send(()).unwrap();
        });
        let dropped_before_release = wait_for_drop.recv_timeout(Duration::from_secs(5)).is_ok();
        release_sender.send(()).unwrap();
        dropper.join().unwrap();
        producer.join().unwrap();
        assert!(
            dropped_before_release,
            "consumer drop waited for the producer to close its socket"
        );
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
    fn tcp_task_edge_reports_key_group_overflow_separately_from_frame_length() {
        assert_eq!(
            map_send_error(TaskEdgeSendError::KeyGroupOverflow),
            TcpTaskEdgeError::KeyGroupOverflow
        );
        assert_eq!(
            map_send_error(TaskEdgeSendError::FrameLengthOverflow),
            TcpTaskEdgeError::FrameLengthOverflow
        );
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

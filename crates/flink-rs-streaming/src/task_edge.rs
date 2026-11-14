// SPDX-License-Identifier: MIT OR Apache-2.0
//! Bounded, serialized event transport between task subtasks.

pub mod tcp;
pub use tcp::{
    TcpTaskEdgeConsumer, TcpTaskEdgeError, TcpTaskEdgeProducer, TcpTaskEdgeReceiver,
    TcpTaskEdgeSender,
};
mod tcp_stage;
pub use tcp_stage::{
    TcpTaskEdgeStageError, TcpTaskEdgeStageOutput, TcpTaskEdgeStageReport, run_tcp_task_edge_stage,
};

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use flink_rs_core::{
    StreamElement, StreamElementSerializationError, StreamElementSerializer, ValueSerializer,
};

const FRAME_VERSION: u8 = 1;
const EVENT_TAG: u8 = 0;
const END_OF_PARTITION_TAG: u8 = 1;

type RouteFn<T> = dyn Fn(usize, &T, usize) -> Result<TaskEdgeRoute, String> + Send + Sync;

/// A bounded serialized link between producer and consumer subtasks.
///
/// Each producer and consumer pair has a separate FIFO buffer. Sending blocks
/// when the selected buffer reaches `buffer_capacity`, which applies
/// backpressure to that producer. Record routing is provided by the caller;
/// control events are broadcast to all consumer subtasks.
///
/// This implementation transports frames between tasks in one process. For
/// TCP connections between processes, see [`tcp`].
pub struct TaskEdge<T, S> {
    senders: Vec<TaskEdgeSender<T, S>>,
    receivers: Vec<TaskEdgeReceiver<T, S>>,
}

/// Sender and receiver sets returned by [`TaskEdge::into_parts`].
pub type TaskEdgeParts<T, S> = (Vec<TaskEdgeSender<T, S>>, Vec<TaskEdgeReceiver<T, S>>);

impl<T, S> TaskEdge<T, S>
where
    T: Send + Sync + 'static,
    S: ValueSerializer<T> + Send + Sync + 'static,
{
    /// Creates a bounded edge with the given task parallelism and value
    /// serializer.
    ///
    /// `buffer_capacity` is the maximum number of frames held by each
    /// producer-consumer pair. It must be positive. The routing callback runs
    /// only for records and returns one or more destination subtasks, with
    /// optional key-group metadata for those records.
    pub fn new<F, E>(
        source_parallelism: usize,
        target_parallelism: usize,
        buffer_capacity: usize,
        value_serializer: S,
        route: F,
    ) -> Result<Self, TaskEdgeConfigurationError>
    where
        F: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        if source_parallelism == 0 {
            return Err(TaskEdgeConfigurationError::ZeroSourceParallelism);
        }
        if target_parallelism == 0 {
            return Err(TaskEdgeConfigurationError::ZeroTargetParallelism);
        }
        if buffer_capacity == 0 {
            return Err(TaskEdgeConfigurationError::ZeroBufferCapacity);
        }
        if source_parallelism.checked_mul(target_parallelism).is_none() {
            return Err(TaskEdgeConfigurationError::TopologyTooLarge);
        }

        let mut queues = Vec::new();
        queues
            .try_reserve_exact(source_parallelism)
            .map_err(|_| TaskEdgeConfigurationError::TopologyTooLarge)?;
        for _ in 0..source_parallelism {
            let mut target_queues = Vec::new();
            target_queues
                .try_reserve_exact(target_parallelism)
                .map_err(|_| TaskEdgeConfigurationError::TopologyTooLarge)?;
            target_queues.resize_with(target_parallelism, VecDeque::new);
            queues.push(target_queues);
        }

        let producers = try_filled_vec(source_parallelism, ProducerState::Active)?;
        let receivers_open = try_filled_vec(target_parallelism, true)?;

        let shared = Arc::new(SharedTaskEdge {
            state: Mutex::new(SharedTaskEdgeState {
                queues,
                producers,
                receivers_open,
            }),
            data_available: Condvar::new(),
            space_available: Condvar::new(),
            buffer_capacity,
            target_parallelism,
        });
        let serializer = Arc::new(StreamElementSerializer::new(value_serializer));
        let route: Arc<RouteFn<T>> = Arc::new(move |source, value, parallelism| {
            route(source, value, parallelism).map_err(|error| error.to_string())
        });

        let mut senders = Vec::new();
        senders
            .try_reserve_exact(source_parallelism)
            .map_err(|_| TaskEdgeConfigurationError::TopologyTooLarge)?;
        for source_subtask in 0..source_parallelism {
            senders.push(TaskEdgeSender {
                source_subtask,
                shared: Arc::clone(&shared),
                serializer: Arc::clone(&serializer),
                route: Arc::clone(&route),
                finished: false,
            });
        }

        let mut receivers = Vec::new();
        receivers
            .try_reserve_exact(target_parallelism)
            .map_err(|_| TaskEdgeConfigurationError::TopologyTooLarge)?;
        for target_subtask in 0..target_parallelism {
            receivers.push(TaskEdgeReceiver {
                target_subtask,
                source_parallelism,
                shared: Arc::clone(&shared),
                serializer: Arc::clone(&serializer),
                finished_sources: try_filled_vec(source_parallelism, false)?,
                finished_source_count: 0,
                next_source: 0,
                closed: false,
            });
        }

        Ok(Self { senders, receivers })
    }

    /// Splits the edge into one sender per source subtask and one receiver per
    /// target subtask.
    pub fn into_parts(self) -> TaskEdgeParts<T, S> {
        (self.senders, self.receivers)
    }
}

/// Destination subtasks selected for one record.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TaskEdgeRoute {
    target_subtasks: Vec<usize>,
    key_group: Option<usize>,
}

impl TaskEdgeRoute {
    /// Creates a route with explicit target subtasks.
    pub fn new(target_subtasks: Vec<usize>) -> Self {
        Self {
            target_subtasks,
            key_group: None,
        }
    }

    /// Routes one record to one destination subtask.
    pub fn single(target_subtask: usize) -> Self {
        Self {
            target_subtasks: vec![target_subtask],
            key_group: None,
        }
    }

    /// Routes one record to every target subtask.
    pub fn all(target_parallelism: usize) -> Self {
        Self {
            target_subtasks: (0..target_parallelism).collect(),
            key_group: None,
        }
    }

    /// Sets the stable key-group metadata carried with the routed record.
    pub fn with_key_group(mut self, key_group: usize) -> Self {
        self.key_group = Some(key_group);
        self
    }

    /// Returns the destination subtasks selected for the record.
    pub fn target_subtasks(&self) -> &[usize] {
        &self.target_subtasks
    }

    /// Returns the stable key group carried with the record, if present.
    pub const fn key_group(&self) -> Option<usize> {
        self.key_group
    }
}

/// One decoded stream event delivered to a task subtask.
#[derive(Debug, Eq, PartialEq)]
pub struct ReceivedTaskEvent<T> {
    source_subtask: usize,
    target_subtask: usize,
    key_group: Option<usize>,
    element: StreamElement<T>,
}

impl<T> ReceivedTaskEvent<T> {
    /// Returns the source subtask that sent the event.
    pub const fn source_subtask(&self) -> usize {
        self.source_subtask
    }

    /// Returns the target subtask that received the event.
    pub const fn target_subtask(&self) -> usize {
        self.target_subtask
    }

    /// Returns the stable key group carried with the record, if present.
    pub const fn key_group(&self) -> Option<usize> {
        self.key_group
    }

    /// Borrows the decoded record or control event.
    pub const fn element(&self) -> &StreamElement<T> {
        &self.element
    }

    /// Consumes the result and returns its stream event.
    pub fn into_element(self) -> StreamElement<T> {
        self.element
    }
}

/// Sends serialized stream events from one producer subtask.
pub struct TaskEdgeSender<T, S> {
    source_subtask: usize,
    shared: Arc<SharedTaskEdge>,
    serializer: Arc<StreamElementSerializer<T, S>>,
    route: Arc<RouteFn<T>>,
    finished: bool,
}

impl<T, S> TaskEdgeSender<T, S>
where
    T: Send + Sync + 'static,
    S: ValueSerializer<T> + Send + Sync + 'static,
{
    /// Returns the source subtask represented by this sender.
    pub const fn source_subtask(&self) -> usize {
        self.source_subtask
    }

    /// Serializes and sends one stream event.
    ///
    /// Records follow the routing callback. Watermarks, status changes,
    /// latency markers, and record attributes go to every target. The call
    /// blocks while any selected producer-consumer buffer is full.
    pub fn send(&mut self, element: &StreamElement<T>) -> Result<(), TaskEdgeSendError> {
        self.send_with_targets(element).map(|_| ())
    }

    pub(crate) fn send_with_targets(
        &mut self,
        element: &StreamElement<T>,
    ) -> Result<Vec<usize>, TaskEdgeSendError> {
        if self.finished {
            return Err(TaskEdgeSendError::ProducerFinished);
        }

        let route = match element {
            StreamElement::Record(record) => (self.route)(
                self.source_subtask,
                record.value(),
                self.shared.target_parallelism,
            )
            .map_err(TaskEdgeSendError::Route)?,
            _ => TaskEdgeRoute::all(self.shared.target_parallelism),
        };
        validate_route(&route, self.shared.target_parallelism)?;

        let frame = Arc::from(encode_event_frame(
            &self.serializer,
            element,
            route.key_group,
        )?);
        self.enqueue_targets(&route.target_subtasks, frame)?;
        Ok(route.target_subtasks)
    }

    /// Sends an end-of-partition marker to every target and closes this
    /// producer subtask.
    pub fn finish(&mut self) -> Result<(), TaskEdgeSendError> {
        if self.finished {
            return Err(TaskEdgeSendError::ProducerFinished);
        }

        let targets = (0..self.shared.target_parallelism).collect::<Vec<_>>();
        let end_frame = Arc::from(encode_end_of_partition_frame());
        self.enqueue_targets(&targets, end_frame)?;

        let mut state = self.lock_state()?;
        if state.producers[self.source_subtask] != ProducerState::Active {
            return Err(TaskEdgeSendError::ProducerFinished);
        }
        state.producers[self.source_subtask] = ProducerState::Finished;
        self.shared.data_available.notify_all();
        drop(state);
        self.finished = true;
        Ok(())
    }

    fn enqueue_targets(
        &self,
        target_subtasks: &[usize],
        frame: Arc<[u8]>,
    ) -> Result<(), TaskEdgeSendError> {
        let mut state = self.lock_state()?;
        loop {
            if state.producers[self.source_subtask] != ProducerState::Active {
                return Err(TaskEdgeSendError::ProducerFinished);
            }
            for target_subtask in target_subtasks {
                if !state.receivers_open[*target_subtask] {
                    return Err(TaskEdgeSendError::ConsumerClosed {
                        target_subtask: *target_subtask,
                    });
                }
            }
            if target_subtasks.iter().all(|target_subtask| {
                state.queues[self.source_subtask][*target_subtask].len()
                    < self.shared.buffer_capacity
            }) {
                for target_subtask in target_subtasks {
                    state.queues[self.source_subtask][*target_subtask]
                        .push_back(Arc::clone(&frame));
                }
                self.shared.data_available.notify_all();
                return Ok(());
            }
            state = self
                .shared
                .space_available
                .wait(state)
                .map_err(|_| TaskEdgeSendError::SharedStatePoisoned)?;
        }
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, SharedTaskEdgeState>, TaskEdgeSendError> {
        self.shared
            .state
            .lock()
            .map_err(|_| TaskEdgeSendError::SharedStatePoisoned)
    }
}

impl<T, S> Drop for TaskEdgeSender<T, S> {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        if let Ok(mut state) = self.shared.state.lock() {
            if state.producers[self.source_subtask] == ProducerState::Active {
                state.producers[self.source_subtask] = ProducerState::Disconnected;
                self.shared.data_available.notify_all();
                self.shared.space_available.notify_all();
            }
        } else {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.producers[self.source_subtask] = ProducerState::Disconnected;
            self.shared.data_available.notify_all();
            self.shared.space_available.notify_all();
        }
    }
}

/// Receives serialized stream events for one consumer subtask.
pub struct TaskEdgeReceiver<T, S> {
    target_subtask: usize,
    source_parallelism: usize,
    shared: Arc<SharedTaskEdge>,
    serializer: Arc<StreamElementSerializer<T, S>>,
    finished_sources: Vec<bool>,
    finished_source_count: usize,
    next_source: usize,
    closed: bool,
}

impl<T, S> TaskEdgeReceiver<T, S>
where
    T: Send + Sync + 'static,
    S: ValueSerializer<T> + Send + Sync + 'static,
{
    /// Returns the consumer subtask represented by this receiver.
    pub const fn target_subtask(&self) -> usize {
        self.target_subtask
    }

    /// Receives the next event, returning `None` after every producer finishes.
    ///
    /// Events from each producer stay in FIFO order. When several producer
    /// buffers are ready, this receiver services them in round-robin order.
    pub fn recv(&mut self) -> Result<Option<ReceivedTaskEvent<T>>, TaskEdgeReceiveError> {
        loop {
            let mut state = self.lock_state()?;
            for source_subtask in 0..self.source_parallelism {
                if self.finished_sources[source_subtask]
                    || !state.queues[source_subtask][self.target_subtask].is_empty()
                {
                    continue;
                }
                match state.producers[source_subtask] {
                    ProducerState::Disconnected => {
                        return Err(TaskEdgeReceiveError::ProducerDisconnected { source_subtask });
                    }
                    ProducerState::Finished => {
                        return Err(TaskEdgeReceiveError::MissingEndOfPartition { source_subtask });
                    }
                    ProducerState::Active => {}
                }
            }

            let mut available = None;
            for offset in 0..self.source_parallelism {
                let source_subtask = (self.next_source + offset) % self.source_parallelism;
                if let Some(frame) = state.queues[source_subtask][self.target_subtask].pop_front() {
                    available = Some((source_subtask, frame));
                    break;
                }
            }

            if let Some((source_subtask, frame)) = available {
                let next_source = (source_subtask + 1) % self.source_parallelism;
                self.shared.space_available.notify_all();
                drop(state);
                self.next_source = next_source;

                match decode_task_edge_frame(&frame).map_err(TaskEdgeReceiveError::Frame)? {
                    DecodedTaskEdgeFrame::Event { key_group, payload } => {
                        let element = self
                            .serializer
                            .deserialize(payload)
                            .map_err(TaskEdgeReceiveError::Serialization)?;
                        if key_group.is_some() && !matches!(&element, StreamElement::Record(_)) {
                            return Err(TaskEdgeReceiveError::KeyGroupOnControlEvent);
                        }
                        return Ok(Some(ReceivedTaskEvent {
                            source_subtask,
                            target_subtask: self.target_subtask,
                            key_group,
                            element,
                        }));
                    }
                    DecodedTaskEdgeFrame::EndOfPartition => {
                        if self.finished_sources[source_subtask] {
                            return Err(TaskEdgeReceiveError::DuplicateEndOfPartition {
                                source_subtask,
                            });
                        }
                        self.finished_sources[source_subtask] = true;
                        self.finished_source_count += 1;
                        if self.finished_source_count == self.source_parallelism {
                            return Ok(None);
                        }
                        continue;
                    }
                }
            }

            if self.finished_source_count == self.source_parallelism {
                return Ok(None);
            }
            state = self
                .shared
                .data_available
                .wait(state)
                .map_err(|_| TaskEdgeReceiveError::SharedStatePoisoned)?;
            drop(state);
        }
    }

    fn lock_state(&self) -> Result<MutexGuard<'_, SharedTaskEdgeState>, TaskEdgeReceiveError> {
        self.shared
            .state
            .lock()
            .map_err(|_| TaskEdgeReceiveError::SharedStatePoisoned)
    }
}

impl<T, S> Drop for TaskEdgeReceiver<T, S> {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Ok(mut state) = self.shared.state.lock() {
            state.receivers_open[self.target_subtask] = false;
            self.shared.space_available.notify_all();
            self.shared.data_available.notify_all();
        } else {
            let mut state = self
                .shared
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state.receivers_open[self.target_subtask] = false;
            self.shared.space_available.notify_all();
            self.shared.data_available.notify_all();
        }
    }
}

struct SharedTaskEdge {
    state: Mutex<SharedTaskEdgeState>,
    data_available: Condvar,
    space_available: Condvar,
    buffer_capacity: usize,
    target_parallelism: usize,
}

struct SharedTaskEdgeState {
    queues: Vec<Vec<VecDeque<Arc<[u8]>>>>,
    producers: Vec<ProducerState>,
    receivers_open: Vec<bool>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum ProducerState {
    Active,
    Finished,
    Disconnected,
}

/// Invalid topology or buffer settings for [`TaskEdge`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TaskEdgeConfigurationError {
    /// Source parallelism must be positive.
    ZeroSourceParallelism,
    /// Target parallelism must be positive.
    ZeroTargetParallelism,
    /// Each producer-consumer buffer must hold at least one frame.
    ZeroBufferCapacity,
    /// The topology dimensions exceed the supported allocation size.
    TopologyTooLarge,
}

impl fmt::Display for TaskEdgeConfigurationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ZeroSourceParallelism => {
                formatter.write_str("source parallelism must be positive")
            }
            Self::ZeroTargetParallelism => {
                formatter.write_str("target parallelism must be positive")
            }
            Self::ZeroBufferCapacity => {
                formatter.write_str("task-edge buffer capacity must be positive")
            }
            Self::TopologyTooLarge => {
                formatter.write_str("task-edge topology is too large to allocate")
            }
        }
    }
}

impl std::error::Error for TaskEdgeConfigurationError {}

fn try_filled_vec<T: Clone>(length: usize, value: T) -> Result<Vec<T>, TaskEdgeConfigurationError> {
    let mut values = Vec::new();
    values
        .try_reserve_exact(length)
        .map_err(|_| TaskEdgeConfigurationError::TopologyTooLarge)?;
    values.resize(length, value);
    Ok(values)
}

/// An error while sending a serialized event through a [`TaskEdge`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskEdgeSendError {
    /// The value or stream event could not be serialized.
    Serialization(StreamElementSerializationError),
    /// The record routing callback failed.
    Route(String),
    /// The record route did not select a destination.
    NoTargets,
    /// A route selected the same destination more than once.
    DuplicateTarget {
        /// The duplicated target subtask.
        target_subtask: usize,
    },
    /// A route selected a target outside the configured parallelism.
    InvalidTarget {
        /// The invalid target subtask.
        target_subtask: usize,
        /// The configured target parallelism.
        target_parallelism: usize,
    },
    /// A key-group identifier does not fit in the frame format.
    KeyGroupOverflow,
    /// The event frame is too large to represent in the outer frame format.
    FrameLengthOverflow,
    /// The receiver subtask was dropped before the event could be delivered.
    ConsumerClosed {
        /// The target subtask whose receiver was dropped.
        target_subtask: usize,
    },
    /// This producer has already sent its completion marker.
    ProducerFinished,
    /// The shared queue state was poisoned by a panic while locked.
    SharedStatePoisoned,
}

impl fmt::Display for TaskEdgeSendError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Serialization(error) => {
                write!(formatter, "task-edge serialization failed: {error}")
            }
            Self::Route(message) => write!(formatter, "task-edge routing failed: {message}"),
            Self::NoTargets => formatter.write_str("task-edge route selected no target subtasks"),
            Self::DuplicateTarget { target_subtask } => {
                write!(
                    formatter,
                    "task-edge route selected target {target_subtask} more than once"
                )
            }
            Self::InvalidTarget {
                target_subtask,
                target_parallelism,
            } => write!(
                formatter,
                "task-edge route selected target {target_subtask} outside 0..{target_parallelism}"
            ),
            Self::KeyGroupOverflow => {
                formatter.write_str("key-group identifier exceeds the frame format")
            }
            Self::FrameLengthOverflow => {
                formatter.write_str("task-edge event length exceeds the frame format")
            }
            Self::ConsumerClosed { target_subtask } => {
                write!(
                    formatter,
                    "task-edge consumer subtask {target_subtask} is closed"
                )
            }
            Self::ProducerFinished => formatter.write_str("task-edge producer is already finished"),
            Self::SharedStatePoisoned => formatter.write_str("task-edge queue state is poisoned"),
        }
    }
}

impl std::error::Error for TaskEdgeSendError {}

/// An error while receiving a serialized event through a [`TaskEdge`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskEdgeReceiveError {
    /// The task-edge envelope is malformed.
    Frame(TaskEdgeFrameError),
    /// The value or stream event could not be deserialized.
    Serialization(StreamElementSerializationError),
    /// A key-group envelope was attached to a control event.
    KeyGroupOnControlEvent,
    /// The producer closed before sending its end-of-partition marker.
    ProducerDisconnected {
        /// The producer subtask that closed unexpectedly.
        source_subtask: usize,
    },
    /// A producer declared completion without a queued end marker.
    MissingEndOfPartition {
        /// The producer subtask that omitted its end marker.
        source_subtask: usize,
    },
    /// A producer sent more than one end-of-partition marker.
    DuplicateEndOfPartition {
        /// The producer subtask that sent the duplicate marker.
        source_subtask: usize,
    },
    /// The shared queue state was poisoned by a panic while locked.
    SharedStatePoisoned,
}

impl fmt::Display for TaskEdgeReceiveError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Frame(error) => write!(formatter, "invalid task-edge frame: {error}"),
            Self::Serialization(error) => {
                write!(formatter, "task-edge deserialization failed: {error}")
            }
            Self::KeyGroupOnControlEvent => {
                formatter.write_str("task-edge control event contains key-group metadata")
            }
            Self::ProducerDisconnected { source_subtask } => write!(
                formatter,
                "task-edge producer subtask {source_subtask} disconnected before completion"
            ),
            Self::MissingEndOfPartition { source_subtask } => write!(
                formatter,
                "task-edge producer subtask {source_subtask} finished without an end marker"
            ),
            Self::DuplicateEndOfPartition { source_subtask } => write!(
                formatter,
                "task-edge producer subtask {source_subtask} sent a duplicate end marker"
            ),
            Self::SharedStatePoisoned => formatter.write_str("task-edge queue state is poisoned"),
        }
    }
}

impl std::error::Error for TaskEdgeReceiveError {}

/// An error in the serialized task-edge envelope.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TaskEdgeFrameError {
    /// The frame version is not supported.
    UnsupportedVersion {
        /// The version stored in the frame.
        version: u8,
    },
    /// The frame has an unknown message tag.
    InvalidTag {
        /// The message tag stored in the frame.
        tag: u8,
    },
    /// A field contains an unknown discriminant.
    InvalidFieldValue {
        /// The field containing the invalid value.
        field: &'static str,
        /// The invalid byte value.
        value: u8,
    },
    /// The frame ended before all fields were available.
    Truncated,
    /// The frame has bytes after the encoded message.
    TrailingBytes {
        /// The number of unused bytes at the end of the frame.
        count: usize,
    },
    /// A frame length does not fit in the address space or wire format.
    LengthOverflow,
}

impl fmt::Display for TaskEdgeFrameError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnsupportedVersion { version } => {
                write!(formatter, "unsupported task-edge frame version {version}")
            }
            Self::InvalidTag { tag } => write!(formatter, "invalid task-edge frame tag {tag}"),
            Self::InvalidFieldValue { field, value } => {
                write!(formatter, "invalid task-edge {field} value {value}")
            }
            Self::Truncated => formatter.write_str("truncated task-edge frame"),
            Self::TrailingBytes { count } => {
                write!(formatter, "task-edge frame has {count} trailing bytes")
            }
            Self::LengthOverflow => formatter.write_str("task-edge frame length overflow"),
        }
    }
}

impl std::error::Error for TaskEdgeFrameError {}

fn validate_route(
    route: &TaskEdgeRoute,
    target_parallelism: usize,
) -> Result<(), TaskEdgeSendError> {
    if route.target_subtasks.is_empty() {
        return Err(TaskEdgeSendError::NoTargets);
    }
    if let [target_subtask] = route.target_subtasks.as_slice() {
        return if *target_subtask < target_parallelism {
            Ok(())
        } else {
            Err(TaskEdgeSendError::InvalidTarget {
                target_subtask: *target_subtask,
                target_parallelism,
            })
        };
    }

    let route_len = route.target_subtasks.len();
    if route_len.saturating_mul(route_len) < target_parallelism {
        for (index, target_subtask) in route.target_subtasks.iter().enumerate() {
            if *target_subtask >= target_parallelism {
                return Err(TaskEdgeSendError::InvalidTarget {
                    target_subtask: *target_subtask,
                    target_parallelism,
                });
            }
            if route.target_subtasks[..index].contains(target_subtask) {
                return Err(TaskEdgeSendError::DuplicateTarget {
                    target_subtask: *target_subtask,
                });
            }
        }
        return Ok(());
    }

    let mut seen = vec![false; target_parallelism];
    for target_subtask in &route.target_subtasks {
        let Some(target_seen) = seen.get_mut(*target_subtask) else {
            return Err(TaskEdgeSendError::InvalidTarget {
                target_subtask: *target_subtask,
                target_parallelism,
            });
        };
        if *target_seen {
            return Err(TaskEdgeSendError::DuplicateTarget {
                target_subtask: *target_subtask,
            });
        }
        *target_seen = true;
    }
    Ok(())
}

fn encode_event_frame<T, S>(
    serializer: &StreamElementSerializer<T, S>,
    element: &StreamElement<T>,
    key_group: Option<usize>,
) -> Result<Vec<u8>, TaskEdgeSendError>
where
    S: ValueSerializer<T>,
{
    let key_group = key_group
        .map(u64::try_from)
        .transpose()
        .map_err(|_| TaskEdgeSendError::KeyGroupOverflow)?;
    let key_group_length = usize::from(key_group.is_some()) * 8;
    let capacity = 11_usize
        .checked_add(key_group_length)
        .ok_or(TaskEdgeSendError::FrameLengthOverflow)?;
    let mut frame = Vec::with_capacity(capacity);
    frame.push(FRAME_VERSION);
    frame.push(EVENT_TAG);
    match key_group {
        None => frame.push(0),
        Some(key_group) => {
            frame.push(1);
            frame.extend_from_slice(&key_group.to_le_bytes());
        }
    }
    let element_length_offset = frame.len();
    frame.extend_from_slice(&[0; 8]);
    let element_offset = frame.len();
    serializer
        .serialize_into(element, &mut frame)
        .map_err(TaskEdgeSendError::Serialization)?;
    let element_length = u64::try_from(frame.len() - element_offset)
        .map_err(|_| TaskEdgeSendError::FrameLengthOverflow)?;
    frame[element_length_offset..element_offset].copy_from_slice(&element_length.to_le_bytes());
    Ok(frame)
}

fn encode_end_of_partition_frame() -> Vec<u8> {
    vec![FRAME_VERSION, END_OF_PARTITION_TAG]
}

#[derive(Debug, Eq, PartialEq)]
enum DecodedTaskEdgeFrame<'a> {
    Event {
        key_group: Option<usize>,
        payload: &'a [u8],
    },
    EndOfPartition,
}

fn decode_task_edge_frame(frame: &[u8]) -> Result<DecodedTaskEdgeFrame<'_>, TaskEdgeFrameError> {
    let mut reader = FrameReader::new(frame);
    let version = reader.read_u8()?;
    if version != FRAME_VERSION {
        return Err(TaskEdgeFrameError::UnsupportedVersion { version });
    }
    let tag = reader.read_u8()?;
    match tag {
        EVENT_TAG => {
            let key_group = match reader.read_u8()? {
                0 => None,
                1 => Some(
                    usize::try_from(reader.read_u64()?)
                        .map_err(|_| TaskEdgeFrameError::LengthOverflow)?,
                ),
                value => {
                    return Err(TaskEdgeFrameError::InvalidFieldValue {
                        field: "key-group tag",
                        value,
                    });
                }
            };
            let payload_length = usize::try_from(reader.read_u64()?)
                .map_err(|_| TaskEdgeFrameError::LengthOverflow)?;
            let payload = reader.read_exact(payload_length)?;
            reader.finish()?;
            Ok(DecodedTaskEdgeFrame::Event { key_group, payload })
        }
        END_OF_PARTITION_TAG => {
            reader.finish()?;
            Ok(DecodedTaskEdgeFrame::EndOfPartition)
        }
        tag => Err(TaskEdgeFrameError::InvalidTag { tag }),
    }
}

struct FrameReader<'a> {
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> FrameReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, cursor: 0 }
    }

    fn read_u8(&mut self) -> Result<u8, TaskEdgeFrameError> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u64(&mut self) -> Result<u64, TaskEdgeFrameError> {
        Ok(u64::from_le_bytes(
            self.read_exact(8)?.try_into().expect("eight bytes"),
        ))
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8], TaskEdgeFrameError> {
        let end = self
            .cursor
            .checked_add(length)
            .ok_or(TaskEdgeFrameError::Truncated)?;
        let bytes = self
            .bytes
            .get(self.cursor..end)
            .ok_or(TaskEdgeFrameError::Truncated)?;
        self.cursor = end;
        Ok(bytes)
    }

    fn finish(self) -> Result<(), TaskEdgeFrameError> {
        let count = self.bytes.len() - self.cursor;
        if count == 0 {
            Ok(())
        } else {
            Err(TaskEdgeFrameError::TrailingBytes { count })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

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

    fn new_edge<F>(
        source_parallelism: usize,
        target_parallelism: usize,
        capacity: usize,
        route: F,
    ) -> Result<TaskEdge<String, StringSerializer>, TaskEdgeConfigurationError>
    where
        F: Fn(usize, &String, usize) -> Result<TaskEdgeRoute, Infallible> + Send + Sync + 'static,
    {
        TaskEdge::new(
            source_parallelism,
            target_parallelism,
            capacity,
            StringSerializer,
            route,
        )
    }

    fn record(value: &str) -> StreamElement<String> {
        StreamElement::Record(StreamRecord::new(value.to_owned()))
    }

    #[test]
    fn routes_records_and_preserves_key_group_metadata() {
        let edge = new_edge(1, 2, 2, |_, value, parallelism| {
            let target = value.parse::<usize>().unwrap() % parallelism;
            Ok(TaskEdgeRoute::single(target).with_key_group(17))
        })
        .unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        senders[0].send(&record("0")).unwrap();
        senders[0].send(&record("1")).unwrap();
        senders[0].finish().unwrap();

        let first = receivers[0].recv().unwrap().unwrap();
        assert_eq!(first.source_subtask(), 0);
        assert_eq!(first.target_subtask(), 0);
        assert_eq!(first.key_group(), Some(17));
        assert_eq!(first.element(), &record("0"));
        assert!(receivers[0].recv().unwrap().is_none());

        let second = receivers[1].recv().unwrap().unwrap();
        assert_eq!(second.target_subtask(), 1);
        assert_eq!(second.key_group(), Some(17));
        assert_eq!(second.element(), &record("1"));
        assert!(receivers[1].recv().unwrap().is_none());
    }

    #[test]
    fn broadcasts_control_events_without_calling_the_record_router() {
        let edge = new_edge(1, 2, 5, |_, _, _| -> Result<_, Infallible> {
            panic!("control events do not use the record router")
        })
        .unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        let control_events = [
            StreamElement::Watermark(Watermark::new(42)),
            StreamElement::WatermarkStatus(WatermarkStatus::Idle),
            StreamElement::LatencyMarker(LatencyMarker::new(17, 23, 1)),
            StreamElement::RecordAttributes(RecordAttributes::new(true)),
        ];
        for control_event in &control_events {
            senders[0].send(control_event).unwrap();
        }
        senders[0].finish().unwrap();

        for (target, receiver) in receivers.iter_mut().enumerate() {
            for expected in &control_events {
                let event = receiver.recv().unwrap().unwrap();
                assert_eq!(event.target_subtask(), target);
                assert_eq!(event.key_group(), None);
                assert_eq!(event.element(), expected);
            }
            assert!(receiver.recv().unwrap().is_none());
        }
    }

    #[test]
    fn shares_immutable_frames_across_broadcast_targets() {
        let edge = new_edge(1, 2, 2, |_, _, parallelism| {
            Ok(TaskEdgeRoute::all(parallelism))
        })
        .unwrap();
        let (mut senders, receivers) = edge.into_parts();
        senders[0].send(&record("shared")).unwrap();
        senders[0].finish().unwrap();

        let state = receivers[0].shared.state.lock().unwrap();
        let first_queue = &state.queues[0][0];
        let second_queue = &state.queues[0][1];
        assert!(Arc::ptr_eq(&first_queue[0], &second_queue[0]));
        assert!(Arc::ptr_eq(&first_queue[1], &second_queue[1]));
    }

    #[test]
    fn merges_producers_fairly_and_keeps_each_producer_fifo() {
        let edge = new_edge(2, 1, 4, |_, _, _| Ok(TaskEdgeRoute::single(0))).unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        senders[0].send(&record("a")).unwrap();
        senders[0].send(&record("c")).unwrap();
        senders[1].send(&record("b")).unwrap();
        senders[0].finish().unwrap();
        senders[1].finish().unwrap();

        let events = (0..3)
            .map(|_| receivers[0].recv().unwrap().unwrap())
            .collect::<Vec<_>>();
        let values = events
            .iter()
            .map(|event| match event.element() {
                StreamElement::Record(record) => record.value().as_str(),
                _ => panic!("expected a record"),
            })
            .collect::<Vec<_>>();
        assert_eq!(values, ["a", "b", "c"]);
        assert_eq!(events[0].source_subtask(), 0);
        assert_eq!(events[1].source_subtask(), 1);
        assert_eq!(events[2].source_subtask(), 0);
        assert!(receivers[0].recv().unwrap().is_none());
    }

    #[test]
    fn blocks_a_producer_when_its_target_buffer_is_full() {
        let edge = new_edge(1, 1, 1, |_, _, _| Ok(TaskEdgeRoute::single(0))).unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        senders[0].send(&record("first")).unwrap();
        let (started_sender, started_receiver) = mpsc::channel();
        let (sent_sender, sent_receiver) = mpsc::channel();
        let mut sender = senders.remove(0);
        let worker = thread::spawn(move || {
            started_sender.send(()).unwrap();
            sender.send(&record("second")).unwrap();
            sent_sender.send(()).unwrap();
            sender.finish().unwrap();
        });

        started_receiver.recv().unwrap();
        let blocked_while_full = sent_receiver
            .recv_timeout(Duration::from_millis(100))
            .is_err();
        assert_eq!(
            receivers[0].recv().unwrap().unwrap().element(),
            &record("first")
        );
        sent_receiver.recv_timeout(Duration::from_secs(1)).unwrap();
        assert_eq!(
            receivers[0].recv().unwrap().unwrap().element(),
            &record("second")
        );
        assert!(receivers[0].recv().unwrap().is_none());
        worker.join().unwrap();
        assert!(blocked_while_full);
    }

    #[test]
    fn wakes_a_waiting_receiver_when_a_producer_disconnects() {
        let edge = new_edge(1, 1, 1, |_, _, _| Ok(TaskEdgeRoute::single(0))).unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        let mut receiver = receivers.remove(0);
        let (started_sender, started_receiver) = mpsc::channel();
        let (result_sender, result_receiver) = mpsc::channel();
        let worker = thread::spawn(move || {
            started_sender.send(()).unwrap();
            result_sender.send(receiver.recv()).unwrap();
        });

        started_receiver.recv().unwrap();
        drop(senders.remove(0));
        assert_eq!(
            result_receiver
                .recv_timeout(Duration::from_secs(1))
                .unwrap(),
            Err(TaskEdgeReceiveError::ProducerDisconnected { source_subtask: 0 })
        );
        worker.join().unwrap();
    }

    #[test]
    fn wakes_a_blocked_sender_when_its_receiver_closes() {
        let edge = new_edge(1, 1, 1, |_, _, _| Ok(TaskEdgeRoute::single(0))).unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        senders[0].send(&record("fills the queue")).unwrap();
        let (started_sender, started_receiver) = mpsc::channel();
        let (result_sender, result_receiver) = mpsc::channel();
        let mut sender = senders.remove(0);
        let worker = thread::spawn(move || {
            started_sender.send(()).unwrap();
            result_sender.send(sender.send(&record("blocked"))).unwrap();
        });

        started_receiver.recv().unwrap();
        let blocked_while_full = result_receiver
            .recv_timeout(Duration::from_millis(100))
            .is_err();
        drop(receivers.remove(0));
        assert_eq!(
            result_receiver
                .recv_timeout(Duration::from_secs(1))
                .unwrap(),
            Err(TaskEdgeSendError::ConsumerClosed { target_subtask: 0 })
        );
        worker.join().unwrap();
        assert!(blocked_while_full);
    }

    #[test]
    fn reports_a_producer_disconnect_after_draining_queued_events() {
        let edge = new_edge(1, 1, 2, |_, _, _| Ok(TaskEdgeRoute::single(0))).unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        senders[0].send(&record("queued")).unwrap();
        drop(senders.remove(0));

        assert_eq!(
            receivers[0].recv().unwrap().unwrap().element(),
            &record("queued")
        );
        assert_eq!(
            receivers[0].recv(),
            Err(TaskEdgeReceiveError::ProducerDisconnected { source_subtask: 0 })
        );
    }

    #[test]
    fn reports_a_disconnected_producer_while_other_producers_are_ready() {
        let edge = new_edge(2, 1, 2, |_, _, _| Ok(TaskEdgeRoute::single(0))).unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        senders[0]
            .send(&record("queued before disconnect"))
            .unwrap();
        drop(senders.remove(0));
        senders[0].send(&record("other producer 1")).unwrap();
        senders[0].send(&record("other producer 2")).unwrap();

        assert_eq!(
            receivers[0].recv().unwrap().unwrap().element(),
            &record("queued before disconnect")
        );
        assert_eq!(
            receivers[0].recv(),
            Err(TaskEdgeReceiveError::ProducerDisconnected { source_subtask: 0 })
        );
    }

    #[test]
    fn reports_closed_consumers_and_invalid_routes() {
        let edge = new_edge(1, 1, 1, |_, _, _| Ok(TaskEdgeRoute::single(0))).unwrap();
        let (mut senders, receivers) = edge.into_parts();
        drop(receivers);
        assert_eq!(
            senders[0].send(&record("value")),
            Err(TaskEdgeSendError::ConsumerClosed { target_subtask: 0 })
        );

        let edge = new_edge(1, 2, 1, |_, _, _| Ok(TaskEdgeRoute::single(2))).unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        assert_eq!(
            senders[0].send(&record("value")),
            Err(TaskEdgeSendError::InvalidTarget {
                target_subtask: 2,
                target_parallelism: 2,
            })
        );
        senders[0].finish().unwrap();
        assert!(receivers[0].recv().unwrap().is_none());
        assert!(receivers[1].recv().unwrap().is_none());
    }

    #[test]
    fn rejects_empty_and_duplicate_routes() {
        let edge = new_edge(1, 2, 1, |_, _, _| Ok(TaskEdgeRoute::new(Vec::new()))).unwrap();
        let (mut senders, _) = edge.into_parts();
        assert_eq!(
            senders[0].send(&record("value")),
            Err(TaskEdgeSendError::NoTargets)
        );

        let edge = TaskEdge::new(1, 2, 1, StringSerializer, |_, _, _| {
            Ok::<_, Infallible>(TaskEdgeRoute::new(vec![1, 1]))
        })
        .unwrap();
        let (mut senders, _) = edge.into_parts();
        assert_eq!(
            senders[0].send(&record("value")),
            Err(TaskEdgeSendError::DuplicateTarget { target_subtask: 1 })
        );
    }

    #[test]
    fn validates_sparse_routes_without_parallelism_sized_state() {
        assert_eq!(
            validate_route(&TaskEdgeRoute::single(0), usize::MAX),
            Ok(())
        );
        assert_eq!(
            validate_route(&TaskEdgeRoute::single(usize::MAX), usize::MAX),
            Err(TaskEdgeSendError::InvalidTarget {
                target_subtask: usize::MAX,
                target_parallelism: usize::MAX,
            })
        );
        assert_eq!(
            validate_route(&TaskEdgeRoute::new(vec![0, 1]), usize::MAX),
            Ok(())
        );
        assert_eq!(
            validate_route(&TaskEdgeRoute::new(vec![0, 0]), usize::MAX),
            Err(TaskEdgeSendError::DuplicateTarget { target_subtask: 0 })
        );
        assert_eq!(
            validate_route(&TaskEdgeRoute::new(vec![0, usize::MAX]), usize::MAX),
            Err(TaskEdgeSendError::InvalidTarget {
                target_subtask: usize::MAX,
                target_parallelism: usize::MAX,
            })
        );
    }

    #[test]
    fn transports_non_clone_values_through_the_value_serializer() {
        struct NonCloneValue(usize);
        struct NonCloneSerializer;

        impl ValueSerializer<NonCloneValue> for NonCloneSerializer {
            type Error = Infallible;

            fn serialize(
                &self,
                value: &NonCloneValue,
                output: &mut Vec<u8>,
            ) -> Result<(), Self::Error> {
                output.extend_from_slice(&value.0.to_le_bytes());
                Ok(())
            }

            fn deserialize(&self, bytes: &[u8]) -> Result<NonCloneValue, Self::Error> {
                Ok(NonCloneValue(usize::from_le_bytes(
                    bytes.try_into().expect("one usize"),
                )))
            }
        }

        let edge = TaskEdge::new(
            1,
            2,
            2,
            NonCloneSerializer,
            |_, value: &NonCloneValue, p| Ok::<_, Infallible>(TaskEdgeRoute::single(value.0 % p)),
        )
        .unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        senders[0]
            .send(&StreamElement::Record(StreamRecord::new(NonCloneValue(3))))
            .unwrap();
        senders[0].finish().unwrap();

        assert!(receivers[0].recv().unwrap().is_none());
        let event = receivers[1].recv().unwrap().unwrap();
        assert!(matches!(
            event.element(),
            StreamElement::Record(record) if record.value().0 == 3
        ));
        assert!(receivers[1].recv().unwrap().is_none());
    }

    #[test]
    fn reports_route_errors_without_sending_an_event() {
        let edge = TaskEdge::new(1, 2, 1, StringSerializer, |_, _, _| {
            Err::<TaskEdgeRoute, _>("cannot route")
        })
        .unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        assert_eq!(
            senders[0].send(&record("value")),
            Err(TaskEdgeSendError::Route("cannot route".to_owned()))
        );
        senders[0].finish().unwrap();
        assert!(receivers[0].recv().unwrap().is_none());
        assert!(receivers[1].recv().unwrap().is_none());
    }

    #[test]
    fn rejects_sends_after_completion() {
        let edge = new_edge(1, 1, 1, |_, _, _| Ok(TaskEdgeRoute::single(0))).unwrap();
        let (mut senders, mut receivers) = edge.into_parts();
        senders[0].finish().unwrap();
        assert_eq!(
            senders[0].finish(),
            Err(TaskEdgeSendError::ProducerFinished)
        );
        assert_eq!(
            senders[0].send(&record("late")),
            Err(TaskEdgeSendError::ProducerFinished)
        );
        assert!(receivers[0].recv().unwrap().is_none());
    }

    #[test]
    fn rejects_zero_parallelism_and_zero_capacity() {
        assert_eq!(
            new_edge(0, 1, 1, |_, _, _| Ok(TaskEdgeRoute::single(0)))
                .err()
                .unwrap(),
            TaskEdgeConfigurationError::ZeroSourceParallelism
        );
        assert_eq!(
            new_edge(1, 0, 1, |_, _, _| Ok(TaskEdgeRoute::single(0)))
                .err()
                .unwrap(),
            TaskEdgeConfigurationError::ZeroTargetParallelism
        );
        assert_eq!(
            new_edge(1, 1, 0, |_, _, _| Ok(TaskEdgeRoute::single(0)))
                .err()
                .unwrap(),
            TaskEdgeConfigurationError::ZeroBufferCapacity
        );
    }

    #[test]
    fn rejects_topologies_that_exceed_the_supported_size() {
        fn route(_: usize, _: &String, _: usize) -> Result<TaskEdgeRoute, Infallible> {
            Ok(TaskEdgeRoute::single(0))
        }

        assert_eq!(
            new_edge(usize::MAX, 1, 1, route).err().unwrap(),
            TaskEdgeConfigurationError::TopologyTooLarge
        );
        assert_eq!(
            new_edge(usize::MAX, 2, 1, route).err().unwrap(),
            TaskEdgeConfigurationError::TopologyTooLarge
        );
    }

    #[test]
    fn rejects_malformed_outer_frames() {
        for (frame, expected) in [
            (&[][..], TaskEdgeFrameError::Truncated),
            (
                &[2, EVENT_TAG][..],
                TaskEdgeFrameError::UnsupportedVersion { version: 2 },
            ),
            (
                &[FRAME_VERSION, 255][..],
                TaskEdgeFrameError::InvalidTag { tag: 255 },
            ),
            (
                &[FRAME_VERSION, EVENT_TAG, 2][..],
                TaskEdgeFrameError::InvalidFieldValue {
                    field: "key-group tag",
                    value: 2,
                },
            ),
            (
                &[FRAME_VERSION, END_OF_PARTITION_TAG, 0][..],
                TaskEdgeFrameError::TrailingBytes { count: 1 },
            ),
        ] {
            assert_eq!(decode_task_edge_frame(frame), Err(expected));
        }
    }
}

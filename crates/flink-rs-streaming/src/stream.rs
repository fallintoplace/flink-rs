// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed stream handles and graph-building APIs.

use std::any::type_name;
use std::convert::Infallible;
use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};

use flink_rs_core::StreamRecord;

use crate::ExecutionPlan;
use crate::graph::{
    FilterFn, FlatMapFn, GraphBuilder, MapFn, RuntimeRecord, SharedValue, SinkCloseFn, SinkFn,
    SinkOpenFn, SourceFn, StreamNodeId,
};
use crate::runtime::{ExecutionError, ExecutionReport, execute};

/// Builds typed stream graphs and executes them with the bounded local runtime.
#[derive(Clone)]
pub struct ExecutionEnvironment {
    graph: Arc<Mutex<GraphBuilder>>,
    execution_gate: Arc<Mutex<()>>,
}

impl Default for ExecutionEnvironment {
    fn default() -> Self {
        Self::new()
    }
}

impl ExecutionEnvironment {
    /// Creates an empty stream execution environment.
    pub fn new() -> Self {
        Self {
            graph: Arc::new(Mutex::new(GraphBuilder::new())),
            execution_gate: Arc::new(Mutex::new(())),
        }
    }

    /// Creates a bounded source from an owned collection.
    ///
    /// Values are retained by the source and can be processed again when the
    /// same environment is executed a second time. The collection itself does
    /// not require `T: Clone`.
    pub fn from_collection<T, I>(&self, values: I) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = T>,
    {
        let records = values
            .into_iter()
            .map(|value| RuntimeRecord::new(Arc::new(value), None))
            .collect::<Vec<_>>();
        self.add_collection_source(records)
    }

    /// Creates a bounded source from records with optional event-time timestamps.
    pub fn from_records<T, I>(&self, records: I) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = StreamRecord<T>>,
    {
        let records = records
            .into_iter()
            .map(|record| {
                let timestamp = record.timestamp();
                RuntimeRecord::new(Arc::new(record.into_value()), timestamp)
            })
            .collect::<Vec<_>>();
        self.add_collection_source(records)
    }

    fn add_collection_source<T>(&self, records: Vec<RuntimeRecord>) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let records = Arc::new(records);
        let source_records = Arc::clone(&records);
        let source: SourceFn = Arc::new(move || source_records.as_ref().clone());
        let node_id = self
            .lock_graph()
            .add_source::<T>("CollectionSource", source);
        DataStream {
            environment: self.clone(),
            node_id,
            value_type: PhantomData,
        }
    }

    /// Returns a validated plan for the part of the graph that reaches a sink.
    pub fn execution_plan(&self) -> Result<ExecutionPlan, ExecutionError> {
        let graph = self.lock_graph().executable_graph()?;
        Ok(graph.plan)
    }

    /// Executes every sink-reachable operator once over its bounded inputs.
    pub fn execute(&self) -> Result<ExecutionReport, ExecutionError> {
        let _execution_guard = self.try_lock_execution()?;
        let graph = self.lock_graph().executable_graph()?;
        execute(graph)
    }

    fn try_lock_execution(&self) -> Result<MutexGuard<'_, ()>, ExecutionError> {
        match self.execution_gate.try_lock() {
            Ok(guard) => Ok(guard),
            Err(TryLockError::WouldBlock) => Err(ExecutionError::ExecutionAlreadyRunning),
            Err(TryLockError::Poisoned(_)) => Err(ExecutionError::ExecutionLockPoisoned),
        }
    }

    fn lock_graph(&self) -> MutexGuard<'_, GraphBuilder> {
        // No user callback runs while this lock is held. Recovering a poisoned
        // lock preserves the graph that was built before the panic occurred.
        self.graph
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// A typed handle to one node in a stream execution environment.
pub struct DataStream<T> {
    environment: ExecutionEnvironment,
    node_id: StreamNodeId,
    value_type: PhantomData<fn() -> T>,
}

impl<T> Clone for DataStream<T> {
    fn clone(&self) -> Self {
        Self {
            environment: self.environment.clone(),
            node_id: self.node_id,
            value_type: PhantomData,
        }
    }
}

impl<T> DataStream<T>
where
    T: Send + Sync + 'static,
{
    /// Returns the graph node that produces this stream.
    pub const fn node_id(&self) -> StreamNodeId {
        self.node_id
    }

    /// Maps each input value to one output value and preserves its timestamp.
    ///
    /// A stream branch shares the record payload with its sibling branches, so
    /// callbacks should treat values as immutable even when they contain
    /// interior-mutable fields.
    pub fn map<U, F>(&self, mapper: F) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F: Fn(&T) -> U + Send + Sync + 'static,
    {
        let map: MapFn = Arc::new(move |record| {
            let input = typed_value::<T>(record)?;
            Ok(Arc::new(mapper(input)) as SharedValue)
        });
        self.add_map(map)
    }

    /// Maps each input value to one output value, returning an execution error
    /// if the mapper rejects a record.
    pub fn try_map<U, F, E>(&self, mapper: F) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F: Fn(&T) -> Result<U, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let map: MapFn = Arc::new(move |record| {
            let input = typed_value::<T>(record)?;
            mapper(input)
                .map(|value| Arc::new(value) as SharedValue)
                .map_err(|error| error.to_string())
        });
        self.add_map(map)
    }

    /// Maps each input value to zero or more output values and preserves the
    /// input timestamp on every emitted record.
    pub fn flat_map<U, F, I>(&self, mapper: F) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F: Fn(&T) -> I + Send + Sync + 'static,
        I: IntoIterator<Item = U>,
    {
        let flat_map: FlatMapFn = Arc::new(move |record| {
            let input = typed_value::<T>(record)?;
            Ok(mapper(input)
                .into_iter()
                .map(|value| Arc::new(value) as SharedValue)
                .collect())
        });
        let node_id = self
            .environment
            .lock_graph()
            .add_flat_map::<T, U>(self.node_id, flat_map);
        self.stream_for_node(node_id)
    }

    /// Keeps values for which the predicate returns `true`.
    pub fn filter<F>(&self, predicate: F) -> DataStream<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let filter: FilterFn = Arc::new(move |record| typed_value::<T>(record).map(&predicate));
        let node_id = self
            .environment
            .lock_graph()
            .add_filter::<T>(self.node_id, filter);
        self.stream_for_node(node_id)
    }

    /// Merges this stream with streams from the same environment.
    ///
    /// The runtime emits records in the order of the streams passed to this
    /// method. The source stream is first. Passing no other streams returns a
    /// clone of this handle without adding a graph node.
    pub fn union<I>(&self, others: I) -> Result<DataStream<T>, StreamBuildError>
    where
        I: IntoIterator<Item = DataStream<T>>,
    {
        let others = others.into_iter().collect::<Vec<_>>();
        if others.is_empty() {
            return Ok(self.clone());
        }

        if others
            .iter()
            .any(|other| !Arc::ptr_eq(&self.environment.graph, &other.environment.graph))
        {
            return Err(StreamBuildError::DifferentEnvironments);
        }

        let mut parents = Vec::with_capacity(others.len() + 1);
        parents.push(self.node_id);
        parents.extend(others.into_iter().map(|stream| stream.node_id));
        let node_id = self.environment.lock_graph().add_union::<T>(parents);
        Ok(self.stream_for_node(node_id))
    }

    /// Adds a terminal sink that runs once for each input value.
    pub fn sink<F, E>(&self, sink: F) -> DataStreamSink
    where
        F: Fn(&T) -> Result<(), E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let open: SinkOpenFn = Arc::new(|| Ok(()));
        let invoke: SinkFn = Arc::new(move |record| {
            sink(typed_value::<T>(record)?).map_err(|error| error.to_string())
        });
        let close: SinkCloseFn = Arc::new(|| Ok(()));
        let node_id =
            self.environment
                .lock_graph()
                .add_sink::<T>(self.node_id, open, invoke, close);
        DataStreamSink { node_id }
    }

    /// Adds a terminal sink that receives each value with its event-time
    /// timestamp, if one is present.
    pub fn sink_with_timestamp<F, E>(&self, sink: F) -> DataStreamSink
    where
        F: Fn(&T, Option<i64>) -> Result<(), E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let open: SinkOpenFn = Arc::new(|| Ok(()));
        let invoke: SinkFn = Arc::new(move |record| {
            sink(typed_value::<T>(record)?, record.timestamp).map_err(|error| error.to_string())
        });
        let close: SinkCloseFn = Arc::new(|| Ok(()));
        let node_id =
            self.environment
                .lock_graph()
                .add_sink::<T>(self.node_id, open, invoke, close);
        DataStreamSink { node_id }
    }

    /// Adds a stateful sink with `open`, per-record `invoke`, and `close`
    /// callbacks.
    pub fn sink_function<S>(&self, sink: S) -> DataStreamSink
    where
        S: SinkFunction<T>,
    {
        let sink = Arc::new(sink);
        let open_sink = Arc::clone(&sink);
        let open: SinkOpenFn = Arc::new(move || open_sink.open());
        let invoke_sink = Arc::clone(&sink);
        let invoke: SinkFn =
            Arc::new(move |record| invoke_sink.invoke(typed_value::<T>(record)?, record.timestamp));
        let close_sink = Arc::clone(&sink);
        let close: SinkCloseFn = Arc::new(move || close_sink.close());
        let node_id =
            self.environment
                .lock_graph()
                .add_sink::<T>(self.node_id, open, invoke, close);
        DataStreamSink { node_id }
    }

    /// Adds a terminal sink for a callback that cannot return an error.
    pub fn for_each<F>(&self, mut consumer: F) -> DataStreamSink
    where
        F: FnMut(&T) + Send + 'static,
    {
        // `FnMut` is protected by a mutex because graph operators are shared
        // between repeat executions and captured closures are type-erased.
        let consumer = Mutex::new(move |value: &T| {
            consumer(value);
            Ok::<(), Infallible>(())
        });
        self.sink(move |value| {
            consumer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)(value)
        })
    }

    /// Adds a collecting sink and returns a handle for reading its output after
    /// the environment executes.
    pub fn collect(&self) -> CollectionHandle<T>
    where
        T: Clone,
    {
        let values = Arc::new(Mutex::new(Vec::new()));
        let open_values = Arc::clone(&values);
        let open: SinkOpenFn = Arc::new(move || {
            open_values
                .lock()
                .map_err(|_| "collection result lock is poisoned".to_owned())?
                .clear();
            Ok(())
        });

        let sink_values = Arc::clone(&values);
        let invoke: SinkFn = Arc::new(move |record| {
            let value = typed_value::<T>(record)?.clone();
            sink_values
                .lock()
                .map_err(|_| "collection result lock is poisoned".to_owned())?
                .push(value);
            Ok(())
        });
        let close: SinkCloseFn = Arc::new(|| Ok(()));
        let node_id =
            self.environment
                .lock_graph()
                .add_sink::<T>(self.node_id, open, invoke, close);
        CollectionHandle { values, node_id }
    }

    /// Adds a collecting sink that retains each value and optional timestamp.
    pub fn collect_records(&self) -> CollectionHandle<StreamRecord<T>>
    where
        T: Clone,
    {
        let values = Arc::new(Mutex::new(Vec::new()));
        let open_values = Arc::clone(&values);
        let open: SinkOpenFn = Arc::new(move || {
            open_values
                .lock()
                .map_err(|_| "collection result lock is poisoned".to_owned())?
                .clear();
            Ok(())
        });

        let sink_values = Arc::clone(&values);
        let invoke: SinkFn = Arc::new(move |record| {
            let value = typed_value::<T>(record)?.clone();
            let output = match record.timestamp {
                Some(timestamp) => StreamRecord::with_timestamp(value, timestamp),
                None => StreamRecord::new(value),
            };
            sink_values
                .lock()
                .map_err(|_| "collection result lock is poisoned".to_owned())?
                .push(output);
            Ok(())
        });
        let close: SinkCloseFn = Arc::new(|| Ok(()));
        let node_id =
            self.environment
                .lock_graph()
                .add_sink::<T>(self.node_id, open, invoke, close);
        CollectionHandle { values, node_id }
    }

    fn add_map<U>(&self, map: MapFn) -> DataStream<U>
    where
        U: Send + Sync + 'static,
    {
        let node_id = self
            .environment
            .lock_graph()
            .add_map::<T, U>(self.node_id, map);
        self.stream_for_node(node_id)
    }

    fn stream_for_node<U>(&self, node_id: StreamNodeId) -> DataStream<U> {
        DataStream {
            environment: self.environment.clone(),
            node_id,
            value_type: PhantomData,
        }
    }
}

fn typed_value<T: Send + Sync + 'static>(record: &RuntimeRecord) -> Result<&T, String> {
    record.value.as_ref().downcast_ref::<T>().ok_or_else(|| {
        format!(
            "runtime value does not match expected type {}",
            type_name::<T>()
        )
    })
}

/// Handle for one terminal sink in the stream graph.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DataStreamSink {
    node_id: StreamNodeId,
}

impl DataStreamSink {
    /// Returns the graph node for this sink.
    pub const fn node_id(self) -> StreamNodeId {
        self.node_id
    }
}

/// Results produced by a [`DataStream::collect`] sink.
pub struct CollectionHandle<T> {
    values: Arc<Mutex<Vec<T>>>,
    node_id: StreamNodeId,
}

impl<T: Clone> CollectionHandle<T> {
    /// Returns a snapshot of collected values in record order.
    pub fn values(&self) -> Result<Vec<T>, CollectionError> {
        self.values
            .lock()
            .map(|values| values.clone())
            .map_err(|_| CollectionError::LockPoisoned)
    }

    /// Removes and returns the collected values.
    pub fn take(&self) -> Result<Vec<T>, CollectionError> {
        self.values
            .lock()
            .map(|mut values| std::mem::take(&mut *values))
            .map_err(|_| CollectionError::LockPoisoned)
    }

    /// Returns the number of collected values.
    pub fn len(&self) -> Result<usize, CollectionError> {
        self.values
            .lock()
            .map(|values| values.len())
            .map_err(|_| CollectionError::LockPoisoned)
    }

    /// Returns whether no values have been collected.
    pub fn is_empty(&self) -> Result<bool, CollectionError> {
        self.len().map(|length| length == 0)
    }

    /// Returns the node identifier of the collecting sink.
    pub const fn node_id(&self) -> StreamNodeId {
        self.node_id
    }
}

/// The collected-value handle could not access its result buffer.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CollectionError {
    /// The result buffer mutex was poisoned by a panic.
    LockPoisoned,
}

impl fmt::Display for CollectionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LockPoisoned => write!(formatter, "collection result lock is poisoned"),
        }
    }
}

impl std::error::Error for CollectionError {}

/// A graph-building operation is invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamBuildError {
    /// Streams from different environments cannot be merged.
    DifferentEnvironments,
}

impl fmt::Display for StreamBuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DifferentEnvironments => {
                write!(
                    formatter,
                    "streams from different environments cannot be merged"
                )
            }
        }
    }
}

impl std::error::Error for StreamBuildError {}

/// Stateful user sink callbacks for the bounded local runtime.
///
/// A sink instance is shared by one local sink node. `open` runs once before
/// that node consumes records, `invoke` runs once per input record, and `close`
/// runs after processing, including when `invoke` returns an error.
pub trait SinkFunction<T>: Send + Sync + 'static {
    /// Prepares the sink before its first record in one execution.
    fn open(&self) -> Result<(), String> {
        Ok(())
    }

    /// Consumes one record value and its optional event-time timestamp.
    fn invoke(&self, value: &T, timestamp: Option<i64>) -> Result<(), String>;

    /// Releases resources after processing.
    fn close(&self) -> Result<(), String> {
        Ok(())
    }
}

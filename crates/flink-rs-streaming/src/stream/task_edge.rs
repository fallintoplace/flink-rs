// SPDX-License-Identifier: MIT OR Apache-2.0
//! Keyed transformations that route records through serialized local task edges.

use std::any::Any;
use std::collections::HashMap;
use std::convert::Infallible;
use std::fmt;
use std::hash::Hash;
use std::marker::PhantomData;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use flink_rs_core::{StreamElement, StreamRecord, ValueSerializer};

use crate::graph::{
    BatchError, IncrementalFactoryFn, IncrementalOperator, IncrementalOutput, OperatorOutput,
    RuntimeEvent, RuntimeRecord, SharedValue,
};
use crate::partitioning::KeyGroupPartitioning;
use crate::task_edge::{
    TaskEdge, TaskEdgeConfigurationError, TaskEdgeReceiver, TaskEdgeRoute, TaskEdgeSender,
};

use super::{
    DataStream, KeyedStream, KeyedValue, ReducerFn, RichFilterFunction, RichFlatMapFunction,
    RichMapFunction, RichReduceFunction,
};

type TaskEdgeTransformFn<T> = Arc<dyn Fn(&T) -> Result<Vec<SharedValue>, String> + Send + Sync>;
type TaskEdgeFilterFn<T> = Arc<dyn Fn(&T) -> Result<bool, String> + Send + Sync>;
type TaskEdgeExtremumSelector<T, Order> = Arc<dyn Fn(&T) -> Result<Order, String> + Send + Sync>;

mod unkeyed;

impl<K, T> KeyedStream<K, T>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    /// Reduces each key after routing its serialized value to a logical local
    /// subtask.
    ///
    /// This adds key-group assignment using `partitioning` and `key_hash`.
    /// The supplied serializers encode keys and values on the local task edge.
    /// `key_hash` must return the same 32-bit hash for equal keys.
    /// Each destination subtask has independent keyed state. The current
    /// executor processes these subtasks on one thread; this does not start
    /// worker threads or provide network transport.
    ///
    /// `buffer_capacity` is the maximum number of frames held by each
    /// producer and consumer pair. It must be positive.
    pub fn reduce_with_task_edge<H, KS, VS, F>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        reducer: F,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T, &T) -> T + Send + Sync + 'static,
    {
        self.try_reduce_with_task_edge(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move |previous, current| Ok::<T, Infallible>(reducer(previous, current)),
        )
    }

    /// Reduces each key after routing its serialized value to a logical local
    /// subtask, returning an execution error when the reducer fails.
    ///
    /// This adds key-group assignment using `partitioning` and `key_hash`.
    /// Successful records emit an updated aggregate immediately and preserve
    /// their input timestamp. Reducer and serialization failures identify the
    /// zero-based record index.
    pub fn try_reduce_with_task_edge<H, KS, VS, F, E>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        reducer: F,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T, &T) -> Result<T, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let reducer: ReducerFn<T> = Arc::new(move |previous, current| {
            reducer(previous, current).map_err(|error| error.to_string())
        });
        let parallelism = partitioning.parallelism();
        self.add_task_edge_reduce(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move || {
                std::iter::repeat_with(|| SharedTaskEdgeReducer(Arc::clone(&reducer)))
                    .take(parallelism)
                    .collect()
            },
        )
    }

    /// Reduces each key through a serialized local task edge using one rich
    /// reducer instance per destination subtask.
    ///
    /// `key_hash` must return the same 32-bit hash for equal keys. The supplied
    /// serializers encode keys and values on the local task edge. The first
    /// value for each key starts its aggregate without calling `reduce`.
    /// `factory` is called once per destination subtask for every execution.
    /// Each instance has its own mutable state, shared across the keys assigned
    /// to that subtask, and its own `open`/`close` lifecycle. The buffer
    /// capacity must be positive. This still uses the single-threaded local
    /// executor and does not provide worker threads or network transport.
    pub fn reduce_rich_with_task_edge<H, KS, VS, Factory, Function>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        factory: Factory,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichReduceFunction<T>,
    {
        let parallelism = partitioning.parallelism();
        let factory = Arc::new(factory);
        self.add_task_edge_reduce(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move || {
                (0..parallelism)
                    .map(|_| RichTaskEdgeReducer(factory()))
                    .collect()
            },
        )
    }

    /// Emits the current minimum for each key after serialized task-edge
    /// routing.
    ///
    /// `first` keeps the earlier value when selected values compare equal;
    /// `false` keeps the latest. The selector is called for every record.
    /// Key hashing, serializers, buffer capacity, and local-executor behavior
    /// match [`reduce_with_task_edge`](Self::reduce_with_task_edge).
    #[allow(clippy::too_many_arguments)]
    pub fn min_by_with_task_edge<H, KS, VS, F, Order>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        selector: F,
        first: bool,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> Order + Send + Sync + 'static,
        Order: Ord + Send + 'static,
    {
        self.try_min_by_with_task_edge(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move |value| Ok::<Order, Infallible>(selector(value)),
            first,
        )
    }

    /// Emits the current maximum for each key after serialized task-edge
    /// routing.
    ///
    /// `first` keeps the earlier value when selected values compare equal;
    /// `false` keeps the latest. The selector is called for every record.
    /// Key hashing, serializers, buffer capacity, and local-executor behavior
    /// match [`reduce_with_task_edge`](Self::reduce_with_task_edge).
    #[allow(clippy::too_many_arguments)]
    pub fn max_by_with_task_edge<H, KS, VS, F, Order>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        selector: F,
        first: bool,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> Order + Send + Sync + 'static,
        Order: Ord + Send + 'static,
    {
        self.try_max_by_with_task_edge(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move |value| Ok::<Order, Infallible>(selector(value)),
            first,
        )
    }

    /// Emits the current minimum for each key after serialized routing,
    /// returning an execution error if the selector fails.
    ///
    /// Selector errors identify the input record index. `first` keeps the
    /// earlier value when selected values compare equal; `false` keeps the
    /// latest. Other routing options match [`reduce_with_task_edge`](Self::reduce_with_task_edge).
    #[allow(clippy::too_many_arguments)]
    pub fn try_min_by_with_task_edge<H, KS, VS, F, Order, E>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        selector: F,
        first: bool,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> Result<Order, E> + Send + Sync + 'static,
        Order: Ord + Send + 'static,
        E: fmt::Display,
    {
        let selector: TaskEdgeExtremumSelector<T, Order> =
            Arc::new(move |value| selector(value).map_err(|error| error.to_string()));
        self.extremum_by_with_task_edge(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            selector,
            first,
            false,
        )
    }

    /// Emits the current maximum for each key after serialized routing,
    /// returning an execution error if the selector fails.
    ///
    /// Selector errors identify the input record index. `first` keeps the
    /// earlier value when selected values compare equal; `false` keeps the
    /// latest. Other routing options match [`reduce_with_task_edge`](Self::reduce_with_task_edge).
    #[allow(clippy::too_many_arguments)]
    pub fn try_max_by_with_task_edge<H, KS, VS, F, Order, E>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        selector: F,
        first: bool,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> Result<Order, E> + Send + Sync + 'static,
        Order: Ord + Send + 'static,
        E: fmt::Display,
    {
        let selector: TaskEdgeExtremumSelector<T, Order> =
            Arc::new(move |value| selector(value).map_err(|error| error.to_string()));
        self.extremum_by_with_task_edge(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            selector,
            first,
            true,
        )
    }

    /// Maps each keyed value after routing it through a serialized local task
    /// edge. Returns an unkeyed stream of mapped values.
    ///
    /// `key_hash` must return the same 32-bit hash for equal keys. The supplied
    /// serializers encode keys and values on the edge. The mapper closure is
    /// shared across subtasks. Records keep their timestamps and control events
    /// pass through once. The buffer capacity must be positive. This uses the
    /// single-threaded local executor and does not provide network transport.
    pub fn map_with_task_edge<U, H, KS, VS, F>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        mapper: F,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> U + Send + Sync + 'static,
    {
        let mapper = Arc::new(mapper);
        let transform: TaskEdgeTransformFn<T> =
            Arc::new(move |value| Ok(vec![Arc::new(mapper(value)) as SharedValue]));
        let (partitioned, map) = self.build_shared_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            transform,
        )?;
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_task_edge_map::<KeyedValue<K, T>, U>(
                partitioned.stream.node_id,
                partitioning.parallelism(),
                map,
            );
        Ok(partitioned.stream.stream_for_node(node_id))
    }

    /// Maps each keyed value after serialized routing, returning an execution
    /// error if the mapper rejects a record.
    ///
    /// The `key_hash`, serializers, callback sharing, timestamps, controls,
    /// buffer capacity, and local-executor behavior match
    /// `map_with_task_edge`. Callback errors include the failing record index.
    pub fn try_map_with_task_edge<U, H, KS, VS, F, E>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        mapper: F,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> Result<U, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let mapper = Arc::new(mapper);
        let transform: TaskEdgeTransformFn<T> = Arc::new(move |value| {
            mapper(value)
                .map(|mapped| vec![Arc::new(mapped) as SharedValue])
                .map_err(|error| error.to_string())
        });
        let (partitioned, map) = self.build_shared_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            transform,
        )?;
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_task_edge_map::<KeyedValue<K, T>, U>(
                partitioned.stream.node_id,
                partitioning.parallelism(),
                map,
            );
        Ok(partitioned.stream.stream_for_node(node_id))
    }

    /// Maps each keyed value to zero or more outputs after serialized routing.
    /// Each output keeps the input timestamp, and the mapper closure is shared
    /// across subtasks. The key hash must be stable for equal keys, serializers
    /// encode keys and values, and buffer capacity must be positive. This uses
    /// the single-threaded local executor without network transport.
    pub fn flat_map_with_task_edge<U, H, KS, VS, F, I>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        mapper: F,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> I + Send + Sync + 'static,
        I: IntoIterator<Item = U>,
    {
        let mapper = Arc::new(mapper);
        let transform: TaskEdgeTransformFn<T> = Arc::new(move |value| {
            Ok(mapper(value)
                .into_iter()
                .map(|mapped| Arc::new(mapped) as SharedValue)
                .collect())
        });
        let (partitioned, flat_map) = self.build_shared_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            transform,
        )?;
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_task_edge_flat_map::<KeyedValue<K, T>, U>(
                partitioned.stream.node_id,
                partitioning.parallelism(),
                flat_map,
            );
        Ok(partitioned.stream.stream_for_node(node_id))
    }

    /// Maps each keyed value to zero or more outputs after serialized routing,
    /// returning an execution error if the mapper rejects a record.
    /// Every output keeps its input timestamp, and callback errors include the
    /// failing record index. Other routing options match
    /// `flat_map_with_task_edge`.
    pub fn try_flat_map_with_task_edge<U, H, KS, VS, F, I, E>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        mapper: F,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> Result<I, E> + Send + Sync + 'static,
        I: IntoIterator<Item = U>,
        E: fmt::Display,
    {
        let mapper = Arc::new(mapper);
        let transform: TaskEdgeTransformFn<T> = Arc::new(move |value| {
            mapper(value)
                .map(|values| {
                    values
                        .into_iter()
                        .map(|mapped| Arc::new(mapped) as SharedValue)
                        .collect()
                })
                .map_err(|error| error.to_string())
        });
        let (partitioned, flat_map) = self.build_shared_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            transform,
        )?;
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_task_edge_flat_map::<KeyedValue<K, T>, U>(
                partitioned.stream.node_id,
                partitioning.parallelism(),
                flat_map,
            );
        Ok(partitioned.stream.stream_for_node(node_id))
    }

    /// Keeps keyed values selected by a predicate after serialized routing,
    /// then returns an unkeyed stream. The key hash must be stable for equal
    /// keys, serializers encode keys and values, and buffer capacity must be
    /// positive. Records keep their timestamps, and control events pass
    /// through once. The predicate is shared across subtasks; execution remains
    /// single-threaded and local.
    pub fn filter_with_task_edge<H, KS, VS, F>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        predicate: F,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let predicate = Arc::new(predicate);
        let filter: TaskEdgeFilterFn<T> = Arc::new(move |value| Ok(predicate(value)));
        self.add_shared_task_edge_filter(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            filter,
        )
    }

    /// Keeps keyed values selected by a fallible predicate after serialized
    /// routing. `Ok(false)` drops a record, while `Err` stops execution with a
    /// record-indexed error. Kept records preserve timestamps. Other routing
    /// options match `filter_with_task_edge`.
    pub fn try_filter_with_task_edge<H, KS, VS, F, E>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        predicate: F,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        F: Fn(&T) -> Result<bool, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let predicate = Arc::new(predicate);
        let filter: TaskEdgeFilterFn<T> =
            Arc::new(move |value| predicate(value).map_err(|error| error.to_string()));
        self.add_shared_task_edge_filter(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            filter,
        )
    }

    /// Maps each keyed value after routing it through a serialized local task
    /// edge, using one rich mapper instance per destination subtask.
    ///
    /// `key_hash` must return the same 32-bit hash for equal keys. The supplied
    /// serializers encode keys and values on the local task edge. `factory`
    /// is called once per destination subtask for every execution. Each mapper
    /// has its own mutable state, shared across records routed to that
    /// subtask, and its own `open`/`close` lifecycle. The buffer capacity must
    /// be positive. Mapped records preserve their timestamps, and control
    /// events pass through the edge once. The local executor remains
    /// single-threaded and does not provide network transport.
    pub fn map_rich_with_task_edge<U, H, KS, VS, Factory, Function>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        factory: Factory,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichMapFunction<T, U>,
    {
        let parallelism = partitioning.parallelism();
        let factory = Arc::new(factory);
        let (partitioned, map) = self.build_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move || {
                (0..parallelism)
                    .map(|_| RichTaskEdgeMapper {
                        function: factory(),
                        _types: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_rich_map::<KeyedValue<K, T>, U>(partitioned.stream.node_id, map);
        Ok(partitioned.stream.stream_for_node(node_id))
    }

    /// Maps each keyed value to zero or more outputs after serialized routing.
    /// `key_hash` must return the same 32-bit hash for equal keys. The supplied
    /// serializers encode keys and values on the local task edge. `factory` is
    /// called once per destination subtask for every execution.
    /// Each destination subtask gets a fresh rich flat-map function for every
    /// execution, with independent mutable state and lifecycle hooks. Every
    /// output preserves its input timestamp, and control events pass through
    /// the edge once. The buffer capacity must be positive. The local executor
    /// remains single-threaded and does not provide network transport.
    pub fn flat_map_rich_with_task_edge<U, H, KS, VS, Factory, Function>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        factory: Factory,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichFlatMapFunction<T, U>,
    {
        let parallelism = partitioning.parallelism();
        let factory = Arc::new(factory);
        let (partitioned, flat_map) = self.build_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move || {
                (0..parallelism)
                    .map(|_| RichTaskEdgeFlatMapper {
                        function: factory(),
                        _types: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_rich_flat_map::<KeyedValue<K, T>, U>(partitioned.stream.node_id, flat_map);
        Ok(partitioned.stream.stream_for_node(node_id))
    }

    /// Keeps keyed values selected by a rich predicate on their destination
    /// subtask, then returns an unkeyed `DataStream<T>`. `key_hash` must return
    /// the same 32-bit hash for equal keys. The supplied serializers encode
    /// keys and values on the local task edge. Each subtask gets a fresh filter
    /// with independent mutable state and lifecycle hooks for every execution.
    /// Kept records preserve their timestamps, and control events pass through
    /// the edge once. The buffer capacity must be positive. The local executor
    /// remains single-threaded and does not provide network transport.
    pub fn filter_rich_with_task_edge<H, KS, VS, Factory, Function>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        factory: Factory,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichFilterFunction<T>,
    {
        let parallelism = partitioning.parallelism();
        let factory = Arc::new(factory);
        let (partitioned, filter) = self.build_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move || {
                (0..parallelism)
                    .map(|_| RichTaskEdgeFilter {
                        function: factory(),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_rich_filter::<KeyedValue<K, T>>(partitioned.stream.node_id, filter);
        Ok(partitioned
            .stream
            .stream_for_node(node_id)
            .map_shared(|keyed: &KeyedValue<K, T>| Arc::clone(&keyed.value)))
    }
}

impl<K, T> KeyedStream<K, T>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    /// Assigns key groups and routes keyed records through a serialized local
    /// task edge.
    ///
    /// The returned stream keeps each record's key and routes equal keys to
    /// the same destination subtask. `key_hash` must return the same 32-bit
    /// hash for equal keys. The supplied serializers encode keys and values
    /// on the edge. Timestamps and control events are preserved. Subtasks are
    /// logical in the current single-threaded executor; this does not start
    /// worker threads or provide network transport. `buffer_capacity` must be
    /// positive.
    pub fn partition_by_key_groups_with_task_edge<H, KS, VS>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
    ) -> Result<Self, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
    {
        let parallelism = partitioning.parallelism();
        let (partitioned, transform) = self.build_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move || {
                (0..parallelism)
                    .map(|_| KeyedTaskEdgeIdentity::<K, T>(PhantomData))
                    .collect()
            },
        )?;
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_task_edge_map::<KeyedValue<K, T>, KeyedValue<K, T>>(
                partitioned.stream.node_id,
                parallelism,
                transform,
            );
        Ok(Self {
            stream: partitioned.stream.stream_for_node(node_id),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn extremum_by_with_task_edge<H, KS, VS, Order>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        selector: TaskEdgeExtremumSelector<T, Order>,
        first: bool,
        maximum: bool,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        Order: Ord + Send + 'static,
    {
        if buffer_capacity == 0 {
            return Err(TaskEdgeConfigurationError::ZeroBufferCapacity);
        }

        let partitioned = self.partition_by_key_groups(partitioning, key_hash);
        let key_serializer = Arc::new(key_serializer);
        let value_serializer = Arc::new(value_serializer);
        let reduce: IncrementalFactoryFn = Arc::new(move || {
            Box::new(KeyedTaskEdgeExtremumOperator::<K, T, KS, VS, Order> {
                task_edge: KeyedTaskEdgeRuntime::new(
                    partitioning,
                    buffer_capacity,
                    Arc::clone(&key_serializer),
                    Arc::clone(&value_serializer),
                ),
                selector: Arc::clone(&selector),
                state: std::iter::repeat_with(HashMap::new)
                    .take(partitioning.parallelism())
                    .collect(),
                first,
                maximum,
                _order: PhantomData,
            })
        });
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_reduce::<KeyedValue<K, T>, T>(
                partitioned.stream.node_id,
                std::any::type_name::<KeyedValue<K, T>>(),
                reduce,
            );

        Ok(partitioned.stream.stream_for_node(node_id))
    }

    fn add_task_edge_reduce<H, KS, VS, Reducers, R>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        reducers: Reducers,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        Reducers: Fn() -> Vec<R> + Send + Sync + 'static,
        R: TaskEdgeReduceFunction<T> + 'static,
    {
        if buffer_capacity == 0 {
            return Err(TaskEdgeConfigurationError::ZeroBufferCapacity);
        }

        let partitioned = self.partition_by_key_groups(partitioning, key_hash);
        let key_serializer = Arc::new(key_serializer);
        let value_serializer = Arc::new(value_serializer);
        let reducers = Arc::new(reducers);
        let reduce: IncrementalFactoryFn = Arc::new(move || {
            Box::new(KeyedTaskEdgeReduceOperator::<K, T, KS, VS, R> {
                task_edge: KeyedTaskEdgeRuntime::new(
                    partitioning,
                    buffer_capacity,
                    Arc::clone(&key_serializer),
                    Arc::clone(&value_serializer),
                ),
                reducers: reducers(),
                state: std::iter::repeat_with(HashMap::new)
                    .take(partitioning.parallelism())
                    .collect(),
                opened_reducer_count: 0,
                _types: PhantomData,
            })
        });
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_reduce::<KeyedValue<K, T>, T>(
                partitioned.stream.node_id,
                std::any::type_name::<KeyedValue<K, T>>(),
                reduce,
            );

        Ok(partitioned.stream.stream_for_node(node_id))
    }

    fn build_shared_task_edge_transform<H, KS, VS>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        transform: TaskEdgeTransformFn<T>,
    ) -> Result<(Self, IncrementalFactoryFn), TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
    {
        let parallelism = partitioning.parallelism();
        self.build_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move || {
                (0..parallelism)
                    .map(|_| SharedTaskEdgeTransformer {
                        transform: Arc::clone(&transform),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )
    }

    fn add_shared_task_edge_filter<H, KS, VS>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        predicate: TaskEdgeFilterFn<T>,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
    {
        let parallelism = partitioning.parallelism();
        let (partitioned, filter) = self.build_task_edge_transform(
            partitioning,
            key_hash,
            buffer_capacity,
            key_serializer,
            value_serializer,
            move || {
                (0..parallelism)
                    .map(|_| SharedTaskEdgeFilter {
                        predicate: Arc::clone(&predicate),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = partitioned
            .stream
            .environment
            .lock_graph()
            .add_task_edge_filter::<KeyedValue<K, T>>(
                partitioned.stream.node_id,
                partitioning.parallelism(),
                filter,
            );
        Ok(partitioned
            .stream
            .stream_for_node(node_id)
            .map_shared(|keyed: &KeyedValue<K, T>| Arc::clone(&keyed.value)))
    }

    fn build_task_edge_transform<H, KS, VS, Transformers, F>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
        buffer_capacity: usize,
        key_serializer: KS,
        value_serializer: VS,
        transformers: Transformers,
    ) -> Result<(Self, IncrementalFactoryFn), TaskEdgeConfigurationError>
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
        KS: ValueSerializer<K> + Send + Sync + 'static,
        VS: ValueSerializer<T> + Send + Sync + 'static,
        Transformers: Fn() -> Vec<F> + Send + Sync + 'static,
        F: TaskEdgeTransformFunction<K, T> + 'static,
    {
        if buffer_capacity == 0 {
            return Err(TaskEdgeConfigurationError::ZeroBufferCapacity);
        }

        let partitioned = self.partition_by_key_groups(partitioning, key_hash);
        let key_serializer = Arc::new(key_serializer);
        let value_serializer = Arc::new(value_serializer);
        let transformers = Arc::new(transformers);
        let transform: IncrementalFactoryFn = Arc::new(move || {
            Box::new(KeyedTaskEdgeTransformOperator::<K, T, KS, VS, F> {
                task_edge: KeyedTaskEdgeRuntime::new(
                    partitioning,
                    buffer_capacity,
                    Arc::clone(&key_serializer),
                    Arc::clone(&value_serializer),
                ),
                transformers: transformers(),
                opened_transformer_count: 0,
                _types: PhantomData,
            })
        });
        Ok((partitioned, transform))
    }
}

struct KeyedTaskEdgeReduceOperator<K, T, KS, VS, R> {
    task_edge: KeyedTaskEdgeRuntime<K, T, KS, VS>,
    reducers: Vec<R>,
    state: Vec<HashMap<K, Arc<T>>>,
    opened_reducer_count: usize,
    _types: PhantomData<fn() -> (K, T)>,
}

type KeyedTaskEdgeSender<K, T, KS, VS> =
    TaskEdgeSender<KeyedValue<K, T>, KeyedValueSerializer<K, T, KS, VS>>;
type KeyedTaskEdgeReceiver<K, T, KS, VS> =
    TaskEdgeReceiver<KeyedValue<K, T>, KeyedValueSerializer<K, T, KS, VS>>;

struct RoutedKeyedTaskRecord<K, T> {
    keyed: KeyedValue<K, T>,
    key_group: usize,
    target_subtask: usize,
    timestamp: Option<i64>,
    record_index: usize,
}

struct KeyedTaskEdgeExtremumOperator<K, T, KS, VS, Order> {
    task_edge: KeyedTaskEdgeRuntime<K, T, KS, VS>,
    selector: TaskEdgeExtremumSelector<T, Order>,
    state: Vec<HashMap<K, (Arc<T>, Order)>>,
    first: bool,
    maximum: bool,
    _order: PhantomData<fn() -> Order>,
}

struct KeyedTaskEdgeRuntime<K, T, KS, VS> {
    partitioning: KeyGroupPartitioning,
    buffer_capacity: usize,
    key_serializer: Arc<KS>,
    value_serializer: Arc<VS>,
    senders: Vec<KeyedTaskEdgeSender<K, T, KS, VS>>,
    receivers: Vec<KeyedTaskEdgeReceiver<K, T, KS, VS>>,
    record_index: usize,
    finished: bool,
    _types: PhantomData<fn() -> (K, T)>,
}

impl<K, T, KS, VS> KeyedTaskEdgeRuntime<K, T, KS, VS>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    KS: ValueSerializer<K> + Send + Sync + 'static,
    VS: ValueSerializer<T> + Send + Sync + 'static,
{
    fn new(
        partitioning: KeyGroupPartitioning,
        buffer_capacity: usize,
        key_serializer: Arc<KS>,
        value_serializer: Arc<VS>,
    ) -> Self {
        Self {
            partitioning,
            buffer_capacity,
            key_serializer,
            value_serializer,
            senders: Vec::new(),
            receivers: Vec::new(),
            record_index: 0,
            finished: false,
            _types: PhantomData,
        }
    }

    fn open(&mut self) -> Result<(), String> {
        let partitioning = self.partitioning;
        let edge = TaskEdge::new(
            partitioning.parallelism(),
            partitioning.parallelism(),
            self.buffer_capacity,
            KeyedValueSerializer {
                key_serializer: Arc::clone(&self.key_serializer),
                value_serializer: Arc::clone(&self.value_serializer),
                _types: PhantomData,
            },
            move |source_subtask, keyed: &KeyedValue<K, T>, target_parallelism| {
                let key_group = keyed
                    .key_group
                    .ok_or_else(|| "keyed task-edge record has no key group".to_owned())?;
                let owner = partitioning
                    .subtask_for_key_group(key_group)
                    .map_err(|error| error.to_string())?;
                if target_parallelism != partitioning.parallelism()
                    || source_subtask != keyed.subtask
                    || keyed.subtask != owner
                {
                    return Err(format!(
                        "key group {key_group} is assigned to subtask {owner}, not {} from source {}",
                        keyed.subtask, source_subtask
                    ));
                }
                Ok(TaskEdgeRoute::single(owner).with_key_group(key_group))
            },
        )
        .map_err(|error| error.to_string())?;
        let (senders, receivers) = edge.into_parts();
        if senders.len() != partitioning.parallelism()
            || receivers.len() != partitioning.parallelism()
        {
            return Err("task-edge created an invalid local topology".to_owned());
        }
        self.senders = senders;
        self.receivers = receivers;
        Ok(())
    }

    fn receive_record(
        &mut self,
        record: &RuntimeRecord,
    ) -> Result<RoutedKeyedTaskRecord<K, T>, BatchError> {
        let index = self.record_index;
        let keyed = record
            .value
            .as_ref()
            .downcast_ref::<KeyedValue<K, T>>()
            .ok_or_else(|| {
                batch_error(
                    Some(index),
                    "runtime value does not match keyed task-edge stream type",
                )
            })?;
        let target_subtask = keyed.subtask;
        let expected_key_group = keyed.key_group;
        if record.subtask != target_subtask {
            return Err(batch_error(
                Some(index),
                "keyed record subtask does not match its runtime subtask",
            ));
        }
        let stream_record = match record.timestamp {
            Some(timestamp) => StreamRecord::with_timestamp(clone_keyed_value(keyed), timestamp),
            None => StreamRecord::new(clone_keyed_value(keyed)),
        };
        let source_parallelism = self.partitioning.parallelism();
        self.senders
            .get_mut(record.subtask)
            .ok_or_else(|| {
                batch_error(
                    Some(index),
                    format!(
                        "source subtask {} is outside task-edge parallelism {}",
                        record.subtask, source_parallelism
                    ),
                )
            })?
            .send(&StreamElement::Record(stream_record))
            .map_err(|error| batch_error(Some(index), format!("task-edge send failed: {error}")))?;

        let received = self
            .receivers
            .get_mut(target_subtask)
            .ok_or_else(|| batch_error(Some(index), "keyed subtask is outside task-edge topology"))?
            .recv()
            .map_err(|error| {
                batch_error(Some(index), format!("task-edge receive failed: {error}"))
            })?
            .ok_or_else(|| batch_error(Some(index), "task-edge ended before a routed record"))?;
        let received_source = received.source_subtask();
        let received_target = received.target_subtask();
        let received_key_group = received.key_group();
        let decoded = match received.into_element() {
            StreamElement::Record(record) => record,
            _ => {
                return Err(batch_error(
                    Some(index),
                    "task-edge returned a control event for a keyed record",
                ));
            }
        };
        if received_source != record.subtask
            || received_target != target_subtask
            || received_key_group != expected_key_group
        {
            return Err(batch_error(
                Some(index),
                "task-edge returned mismatched keyed routing metadata",
            ));
        }
        let key_group = received_key_group
            .ok_or_else(|| batch_error(Some(index), "task-edge record has no key group"))?;
        let timestamp = decoded.timestamp();
        Ok(RoutedKeyedTaskRecord {
            keyed: decoded.into_value(),
            key_group,
            target_subtask: received_target,
            timestamp,
            record_index: index,
        })
    }

    fn record_succeeded(&mut self) {
        self.record_index += 1;
    }

    fn process_control_event(
        &mut self,
        event: &RuntimeEvent,
        function_name: &str,
    ) -> Result<IncrementalOutput, BatchError> {
        let element = control_element(event).ok_or_else(|| {
            batch_error(
                None,
                format!("task-edge {function_name} received an unsupported runtime event"),
            )
        })?;
        self.senders
            .first_mut()
            .ok_or_else(|| batch_error(None, "keyed task-edge operator is not open"))?
            .send(&element)
            .map_err(|error| {
                batch_error(None, format!("task-edge control send failed: {error}"))
            })?;

        for (target_subtask, receiver) in self.receivers.iter_mut().enumerate() {
            let received = receiver
                .recv()
                .map_err(|error| {
                    batch_error(None, format!("task-edge control receive failed: {error}"))
                })?
                .ok_or_else(|| batch_error(None, "task-edge ended before a control event"))?;
            if received.target_subtask() != target_subtask
                || received.source_subtask() != 0
                || received.key_group().is_some()
                || !same_control_event(event, received.element())
            {
                return Err(batch_error(
                    None,
                    "task-edge returned mismatched control-event data",
                ));
            }
        }

        Ok(output(vec![event.clone()]))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        if self.finished {
            return Ok(empty_output());
        }
        if self.senders.len() != self.partitioning.parallelism() {
            return Err(batch_error(None, "keyed task-edge operator is not open"));
        }
        for sender in &mut self.senders {
            sender
                .finish()
                .map_err(|error| batch_error(None, format!("task-edge finish failed: {error}")))?;
        }

        for receiver in &mut self.receivers {
            match receiver
                .recv()
                .map_err(|error| batch_error(None, format!("task-edge drain failed: {error}")))?
            {
                None => {}
                Some(_) => {
                    return Err(batch_error(
                        None,
                        "task-edge receiver returned an event after producer completion",
                    ));
                }
            }
        }
        self.finished = true;
        Ok(empty_output())
    }
}

impl<K, T, KS, VS, R> IncrementalOperator for KeyedTaskEdgeReduceOperator<K, T, KS, VS, R>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    KS: ValueSerializer<K> + Send + Sync + 'static,
    VS: ValueSerializer<T> + Send + Sync + 'static,
    R: TaskEdgeReduceFunction<T> + 'static,
{
    fn open(&mut self) -> Result<(), String> {
        self.task_edge.open()?;
        if self.reducers.len() != self.task_edge.partitioning.parallelism() {
            return Err(format!(
                "task-edge reducer has {} instances for parallelism {}",
                self.reducers.len(),
                self.task_edge.partitioning.parallelism()
            ));
        }
        self.opened_reducer_count = open_task_edge_functions(&mut self.reducers)?;
        Ok(())
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        match event {
            RuntimeEvent::Record(record) => self.process_record(record),
            _ => self.process_control_event(event),
        }
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(empty_output())
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.task_edge.finish()
    }

    fn current_processing_time(&self) -> i64 {
        i64::MIN
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        None
    }

    fn close(&mut self) -> Result<(), String> {
        let opened_count = std::mem::replace(&mut self.opened_reducer_count, 0);
        let errors = close_task_edge_functions(&mut self.reducers[..opened_count]);
        if errors.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "task-edge reducer close failed: {}",
                errors.join("; ")
            ))
        }
    }
}

impl<K, T, KS, VS, Order> IncrementalOperator for KeyedTaskEdgeExtremumOperator<K, T, KS, VS, Order>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    KS: ValueSerializer<K> + Send + Sync + 'static,
    VS: ValueSerializer<T> + Send + Sync + 'static,
    Order: Ord + Send + 'static,
{
    fn open(&mut self) -> Result<(), String> {
        self.task_edge.open()?;
        if self.state.len() != self.task_edge.partitioning.parallelism() {
            return Err(format!(
                "task-edge extremum has {} state partitions for parallelism {}",
                self.state.len(),
                self.task_edge.partitioning.parallelism()
            ));
        }
        Ok(())
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        match event {
            RuntimeEvent::Record(record) => self.process_record(record),
            _ => self.task_edge.process_control_event(event, "extremum"),
        }
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(empty_output())
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.task_edge.finish()
    }

    fn current_processing_time(&self) -> i64 {
        i64::MIN
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        None
    }
}

impl<K, T, KS, VS, Order> KeyedTaskEdgeExtremumOperator<K, T, KS, VS, Order>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    KS: ValueSerializer<K> + Send + Sync + 'static,
    VS: ValueSerializer<T> + Send + Sync + 'static,
    Order: Ord + Send + 'static,
{
    fn process_record(&mut self, record: &RuntimeRecord) -> Result<IncrementalOutput, BatchError> {
        let RoutedKeyedTaskRecord {
            keyed,
            target_subtask,
            timestamp,
            record_index,
            ..
        } = self.task_edge.receive_record(record)?;
        let order = (self.selector)(keyed.value.as_ref())
            .map_err(|message| batch_error(Some(record_index), message))?;
        let state = self.state.get_mut(target_subtask).ok_or_else(|| {
            batch_error(Some(record_index), "keyed subtask has no state partition")
        })?;
        let value = match state.entry(keyed.key) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert((Arc::clone(&keyed.value), order));
                Arc::clone(&keyed.value)
            }
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let ordering = order.cmp(&entry.get().1);
                let select_current = if self.maximum {
                    ordering.is_gt() || (ordering.is_eq() && !self.first)
                } else {
                    ordering.is_lt() || (ordering.is_eq() && !self.first)
                };
                if select_current {
                    let value = Arc::clone(&keyed.value);
                    entry.insert((Arc::clone(&value), order));
                    value
                } else {
                    Arc::clone(&entry.get().0)
                }
            }
        };
        self.task_edge.record_succeeded();
        Ok(output(vec![RuntimeEvent::Record(
            RuntimeRecord::with_subtask(value, timestamp, target_subtask),
        )]))
    }
}

impl<K, T, KS, VS, R> KeyedTaskEdgeReduceOperator<K, T, KS, VS, R>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    KS: ValueSerializer<K> + Send + Sync + 'static,
    VS: ValueSerializer<T> + Send + Sync + 'static,
    R: TaskEdgeReduceFunction<T> + 'static,
{
    fn process_record(&mut self, record: &RuntimeRecord) -> Result<IncrementalOutput, BatchError> {
        let RoutedKeyedTaskRecord {
            keyed,
            key_group: _,
            target_subtask,
            timestamp,
            record_index: index,
        } = self.task_edge.receive_record(record)?;
        let target_state = self
            .state
            .get_mut(target_subtask)
            .ok_or_else(|| batch_error(Some(index), "keyed subtask has no state partition"))?;
        let reducer = self
            .reducers
            .get_mut(target_subtask)
            .ok_or_else(|| batch_error(Some(index), "keyed subtask has no reducer instance"))?;
        let aggregate = match target_state.entry(keyed.key) {
            std::collections::hash_map::Entry::Occupied(mut entry) => {
                let next = Arc::new(
                    reducer
                        .reduce(entry.get().as_ref(), keyed.value.as_ref())
                        .map_err(|message| batch_error(Some(index), message))?,
                );
                entry.insert(Arc::clone(&next));
                next
            }
            std::collections::hash_map::Entry::Vacant(entry) => {
                let initial = Arc::clone(&keyed.value);
                entry.insert(Arc::clone(&initial));
                initial
            }
        };
        self.task_edge.record_succeeded();
        Ok(output(vec![RuntimeEvent::Record(
            RuntimeRecord::with_subtask(aggregate, timestamp, target_subtask),
        )]))
    }

    fn process_control_event(
        &mut self,
        event: &RuntimeEvent,
    ) -> Result<IncrementalOutput, BatchError> {
        self.task_edge.process_control_event(event, "reducer")
    }
}

struct KeyedTaskEdgeTransformOperator<K, T, KS, VS, F> {
    task_edge: KeyedTaskEdgeRuntime<K, T, KS, VS>,
    transformers: Vec<F>,
    opened_transformer_count: usize,
    _types: PhantomData<fn() -> (K, T)>,
}

impl<K, T, KS, VS, F> IncrementalOperator for KeyedTaskEdgeTransformOperator<K, T, KS, VS, F>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    KS: ValueSerializer<K> + Send + Sync + 'static,
    VS: ValueSerializer<T> + Send + Sync + 'static,
    F: TaskEdgeTransformFunction<K, T> + 'static,
{
    fn open(&mut self) -> Result<(), String> {
        self.task_edge.open()?;
        if self.transformers.len() != self.task_edge.partitioning.parallelism() {
            return Err(format!(
                "task-edge transform has {} instances for parallelism {}",
                self.transformers.len(),
                self.task_edge.partitioning.parallelism()
            ));
        }
        self.opened_transformer_count = open_task_edge_functions(&mut self.transformers)?;
        Ok(())
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        match event {
            RuntimeEvent::Record(record) => self.process_record(record),
            _ => self.task_edge.process_control_event(event, "transform"),
        }
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(empty_output())
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.task_edge.finish()
    }

    fn close(&mut self) -> Result<(), String> {
        let opened_count = std::mem::replace(&mut self.opened_transformer_count, 0);
        let errors = close_task_edge_functions(&mut self.transformers[..opened_count]);
        if errors.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "task-edge transform close failed: {}",
                errors.join("; ")
            ))
        }
    }

    fn current_processing_time(&self) -> i64 {
        i64::MIN
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        None
    }
}

impl<K, T, KS, VS, F> KeyedTaskEdgeTransformOperator<K, T, KS, VS, F>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    KS: ValueSerializer<K> + Send + Sync + 'static,
    VS: ValueSerializer<T> + Send + Sync + 'static,
    F: TaskEdgeTransformFunction<K, T> + 'static,
{
    fn process_record(&mut self, record: &RuntimeRecord) -> Result<IncrementalOutput, BatchError> {
        let RoutedKeyedTaskRecord {
            mut keyed,
            key_group,
            target_subtask,
            timestamp,
            record_index: index,
        } = self.task_edge.receive_record(record)?;
        keyed.key_group = Some(key_group);
        keyed.subtask = target_subtask;
        let transformer = self
            .transformers
            .get_mut(target_subtask)
            .ok_or_else(|| batch_error(Some(index), "keyed subtask has no transform instance"))?;
        let transformed = transformer
            .transform(&keyed)
            .map_err(|message| batch_error(Some(index), message))?;
        self.task_edge.record_succeeded();
        Ok(output(
            transformed
                .into_iter()
                .map(|value| {
                    RuntimeEvent::Record(RuntimeRecord::with_subtask(
                        value,
                        timestamp,
                        target_subtask,
                    ))
                })
                .collect(),
        ))
    }
}

trait TaskEdgeFunctionLifecycle<T>: Send {
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

trait TaskEdgeReduceFunction<T>: TaskEdgeFunctionLifecycle<T> {
    fn reduce(&mut self, previous: &T, current: &T) -> Result<T, String>;
}

trait TaskEdgeTransformFunction<K, T>: TaskEdgeFunctionLifecycle<T> {
    fn transform(&mut self, keyed: &KeyedValue<K, T>) -> Result<Vec<SharedValue>, String>;
}

struct KeyedTaskEdgeIdentity<K, T>(PhantomData<fn() -> (K, T)>);

impl<K, T> TaskEdgeFunctionLifecycle<T> for KeyedTaskEdgeIdentity<K, T>
where
    K: Clone + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
}

impl<K, T> TaskEdgeTransformFunction<K, T> for KeyedTaskEdgeIdentity<K, T>
where
    K: Clone + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    fn transform(&mut self, keyed: &KeyedValue<K, T>) -> Result<Vec<SharedValue>, String> {
        Ok(vec![Arc::new(clone_keyed_value(keyed))])
    }
}

struct SharedTaskEdgeTransformer<T> {
    transform: TaskEdgeTransformFn<T>,
    _value_type: PhantomData<fn(&T)>,
}

impl<T> TaskEdgeFunctionLifecycle<T> for SharedTaskEdgeTransformer<T> where T: Send + Sync + 'static {}

impl<K, T> TaskEdgeTransformFunction<K, T> for SharedTaskEdgeTransformer<T>
where
    K: Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    fn transform(&mut self, keyed: &KeyedValue<K, T>) -> Result<Vec<SharedValue>, String> {
        (self.transform)(keyed.value.as_ref())
    }
}

struct SharedTaskEdgeFilter<T> {
    predicate: TaskEdgeFilterFn<T>,
    _value_type: PhantomData<fn(&T)>,
}

impl<T> TaskEdgeFunctionLifecycle<T> for SharedTaskEdgeFilter<T> where T: Send + Sync + 'static {}

impl<K, T> TaskEdgeTransformFunction<K, T> for SharedTaskEdgeFilter<T>
where
    K: Clone + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    fn transform(&mut self, keyed: &KeyedValue<K, T>) -> Result<Vec<SharedValue>, String> {
        if (self.predicate)(keyed.value.as_ref())? {
            Ok(vec![Arc::new(clone_keyed_value(keyed)) as SharedValue])
        } else {
            Ok(Vec::new())
        }
    }
}

struct SharedTaskEdgeReducer<T>(ReducerFn<T>);

impl<T> TaskEdgeFunctionLifecycle<T> for SharedTaskEdgeReducer<T> where T: Send + Sync + 'static {}

impl<T> TaskEdgeReduceFunction<T> for SharedTaskEdgeReducer<T>
where
    T: Send + Sync + 'static,
{
    fn reduce(&mut self, previous: &T, current: &T) -> Result<T, String> {
        (self.0)(previous, current)
    }
}

struct RichTaskEdgeReducer<F>(F);

impl<T, F> TaskEdgeFunctionLifecycle<T> for RichTaskEdgeReducer<F>
where
    T: Send + Sync + 'static,
    F: RichReduceFunction<T>,
{
    fn open(&mut self) -> Result<(), String> {
        self.0.open()
    }

    fn close(&mut self) -> Result<(), String> {
        self.0.close()
    }
}

impl<T, F> TaskEdgeReduceFunction<T> for RichTaskEdgeReducer<F>
where
    T: Send + Sync + 'static,
    F: RichReduceFunction<T>,
{
    fn reduce(&mut self, previous: &T, current: &T) -> Result<T, String> {
        self.0.reduce(previous, current)
    }
}

struct RichTaskEdgeMapper<T, U, F> {
    function: F,
    _types: PhantomData<fn(&T) -> U>,
}

impl<T, U, F> TaskEdgeFunctionLifecycle<T> for RichTaskEdgeMapper<T, U, F>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: RichMapFunction<T, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }
}

impl<K, T, U, F> TaskEdgeTransformFunction<K, T> for RichTaskEdgeMapper<T, U, F>
where
    K: Send + Sync + 'static,
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: RichMapFunction<T, U>,
{
    fn transform(&mut self, keyed: &KeyedValue<K, T>) -> Result<Vec<SharedValue>, String> {
        self.function
            .map(keyed.value.as_ref())
            .map(|value| vec![Arc::new(value) as SharedValue])
    }
}

struct RichTaskEdgeFlatMapper<T, U, F> {
    function: F,
    _types: PhantomData<fn(&T) -> U>,
}

impl<T, U, F> TaskEdgeFunctionLifecycle<T> for RichTaskEdgeFlatMapper<T, U, F>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: RichFlatMapFunction<T, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }
}

impl<K, T, U, F> TaskEdgeTransformFunction<K, T> for RichTaskEdgeFlatMapper<T, U, F>
where
    K: Send + Sync + 'static,
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: RichFlatMapFunction<T, U>,
{
    fn transform(&mut self, keyed: &KeyedValue<K, T>) -> Result<Vec<SharedValue>, String> {
        self.function.flat_map(keyed.value.as_ref()).map(|values| {
            values
                .into_iter()
                .map(|value| Arc::new(value) as SharedValue)
                .collect()
        })
    }
}

struct RichTaskEdgeFilter<T, F> {
    function: F,
    _value_type: PhantomData<fn(&T)>,
}

impl<T, F> TaskEdgeFunctionLifecycle<T> for RichTaskEdgeFilter<T, F>
where
    T: Send + Sync + 'static,
    F: RichFilterFunction<T>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }
}

impl<K, T, F> TaskEdgeTransformFunction<K, T> for RichTaskEdgeFilter<T, F>
where
    K: Clone + Send + Sync + 'static,
    T: Send + Sync + 'static,
    F: RichFilterFunction<T>,
{
    fn transform(&mut self, keyed: &KeyedValue<K, T>) -> Result<Vec<SharedValue>, String> {
        if self.function.filter(keyed.value.as_ref())? {
            Ok(vec![Arc::new(clone_keyed_value(keyed)) as SharedValue])
        } else {
            Ok(Vec::new())
        }
    }
}

fn open_task_edge_functions<T, R>(functions: &mut [R]) -> Result<usize, String>
where
    R: TaskEdgeFunctionLifecycle<T>,
{
    for index in 0..functions.len() {
        let result = catch_unwind(AssertUnwindSafe(|| functions[index].open()));
        let failure = match result {
            Ok(Ok(())) => continue,
            Ok(Err(message)) => format!("subtask {index} open failed: {message}"),
            Err(payload) => format!(
                "subtask {index} open panicked: {}",
                panic_payload_message(payload.as_ref())
            ),
        };
        let cleanup_errors = close_task_edge_functions(&mut functions[..=index]);
        return if cleanup_errors.is_empty() {
            Err(failure)
        } else {
            Err(format!(
                "{failure}; cleanup failed: {}",
                cleanup_errors.join("; ")
            ))
        };
    }
    Ok(functions.len())
}

fn close_task_edge_functions<T, R>(functions: &mut [R]) -> Vec<String>
where
    R: TaskEdgeFunctionLifecycle<T>,
{
    let mut errors = Vec::new();
    for (index, function) in functions.iter_mut().enumerate().rev() {
        match catch_unwind(AssertUnwindSafe(|| function.close())) {
            Ok(Ok(())) => {}
            Ok(Err(message)) => errors.push(format!("subtask {index}: {message}")),
            Err(payload) => errors.push(format!(
                "subtask {index} panicked: {}",
                panic_payload_message(payload.as_ref())
            )),
        }
    }
    errors
}

fn panic_payload_message(payload: &(dyn Any + Send)) -> String {
    if let Some(message) = payload.downcast_ref::<String>() {
        message.clone()
    } else if let Some(message) = payload.downcast_ref::<&'static str>() {
        (*message).to_owned()
    } else {
        "non-string panic payload".to_owned()
    }
}

fn clone_keyed_value<K, T>(keyed: &KeyedValue<K, T>) -> KeyedValue<K, T>
where
    K: Clone,
{
    KeyedValue {
        key: keyed.key.clone(),
        value: Arc::clone(&keyed.value),
        key_group: keyed.key_group,
        subtask: keyed.subtask,
    }
}

fn control_element<T>(event: &RuntimeEvent) -> Option<StreamElement<T>> {
    match event {
        RuntimeEvent::LatencyMarker(marker) => Some(StreamElement::LatencyMarker(*marker)),
        RuntimeEvent::RecordAttributes(attributes) => {
            Some(StreamElement::RecordAttributes(*attributes))
        }
        RuntimeEvent::Watermark(watermark) => Some(StreamElement::Watermark(*watermark)),
        RuntimeEvent::WatermarkStatus(status) => Some(StreamElement::WatermarkStatus(*status)),
        RuntimeEvent::Record(_) => None,
    }
}

fn same_control_event<T>(expected: &RuntimeEvent, actual: &StreamElement<T>) -> bool {
    match (expected, actual) {
        (RuntimeEvent::LatencyMarker(left), StreamElement::LatencyMarker(right)) => left == right,
        (RuntimeEvent::RecordAttributes(left), StreamElement::RecordAttributes(right)) => {
            left == right
        }
        (RuntimeEvent::Watermark(left), StreamElement::Watermark(right)) => left == right,
        (RuntimeEvent::WatermarkStatus(left), StreamElement::WatermarkStatus(right)) => {
            left == right
        }
        _ => false,
    }
}

fn output(events: Vec<RuntimeEvent>) -> IncrementalOutput {
    IncrementalOutput {
        output: OperatorOutput::main(events),
        current_processing_time: i64::MIN,
        next_processing_time_timer: None,
    }
}

fn empty_output() -> IncrementalOutput {
    output(Vec::new())
}

fn batch_error(record_index: Option<usize>, message: impl Into<String>) -> BatchError {
    BatchError {
        record_index,
        message: message.into(),
    }
}

struct KeyedValueSerializer<K, T, KS, VS> {
    key_serializer: Arc<KS>,
    value_serializer: Arc<VS>,
    _types: PhantomData<fn() -> (K, T)>,
}

impl<K, T, KS, VS> ValueSerializer<KeyedValue<K, T>> for KeyedValueSerializer<K, T, KS, VS>
where
    KS: ValueSerializer<K>,
    VS: ValueSerializer<T>,
{
    type Error = String;

    fn serialize(&self, value: &KeyedValue<K, T>, output: &mut Vec<u8>) -> Result<(), Self::Error> {
        let mut key = Vec::new();
        self.key_serializer
            .serialize(&value.key, &mut key)
            .map_err(|error| format!("key serializer failed: {error}"))?;
        let mut payload = Vec::new();
        self.value_serializer
            .serialize(value.value.as_ref(), &mut payload)
            .map_err(|error| format!("value serializer failed: {error}"))?;
        append_length(output, key.len())?;
        output.extend_from_slice(&key);
        append_length(output, payload.len())?;
        output.extend_from_slice(&payload);
        Ok(())
    }

    fn deserialize(&self, bytes: &[u8]) -> Result<KeyedValue<K, T>, Self::Error> {
        let mut reader = KeyedPayloadReader::new(bytes);
        let key_bytes = reader.read_field()?;
        let value_bytes = reader.read_field()?;
        reader.finish()?;
        let key = self
            .key_serializer
            .deserialize(key_bytes)
            .map_err(|error| format!("key deserializer failed: {error}"))?;
        let value = self
            .value_serializer
            .deserialize(value_bytes)
            .map_err(|error| format!("value deserializer failed: {error}"))?;
        Ok(KeyedValue {
            key,
            value: Arc::new(value),
            key_group: None,
            subtask: 0,
        })
    }
}

fn append_length(output: &mut Vec<u8>, length: usize) -> Result<(), String> {
    let length = u64::try_from(length).map_err(|_| "task-edge value is too large".to_owned())?;
    output.extend_from_slice(&length.to_le_bytes());
    Ok(())
}

struct KeyedPayloadReader<'a> {
    bytes: &'a [u8],
    offset: usize,
}

impl<'a> KeyedPayloadReader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, offset: 0 }
    }

    fn read_field(&mut self) -> Result<&'a [u8], String> {
        let length_end = self
            .offset
            .checked_add(8)
            .ok_or_else(|| "truncated keyed task-edge payload".to_owned())?;
        let length_bytes = self
            .bytes
            .get(self.offset..length_end)
            .ok_or_else(|| "truncated keyed task-edge payload".to_owned())?;
        let length = u64::from_le_bytes(
            length_bytes
                .try_into()
                .map_err(|_| "truncated keyed task-edge payload".to_owned())?,
        );
        let length =
            usize::try_from(length).map_err(|_| "keyed task-edge field is too large".to_owned())?;
        let field_end = length_end
            .checked_add(length)
            .ok_or_else(|| "truncated keyed task-edge payload".to_owned())?;
        let field = self
            .bytes
            .get(length_end..field_end)
            .ok_or_else(|| "truncated keyed task-edge payload".to_owned())?;
        self.offset = field_end;
        Ok(field)
    }

    fn finish(self) -> Result<(), String> {
        if self.offset == self.bytes.len() {
            Ok(())
        } else {
            Err("keyed task-edge payload has trailing bytes".to_owned())
        }
    }
}

#[cfg(test)]
mod tests {
    use flink_rs_core::{LatencyMarker, RecordAttributes, Watermark, WatermarkStatus};

    use super::*;

    #[derive(Clone, Copy)]
    struct I32Serializer;

    impl ValueSerializer<i32> for I32Serializer {
        type Error = String;

        fn serialize(&self, value: &i32, output: &mut Vec<u8>) -> Result<(), Self::Error> {
            output.extend_from_slice(&value.to_le_bytes());
            Ok(())
        }

        fn deserialize(&self, bytes: &[u8]) -> Result<i32, Self::Error> {
            let bytes: [u8; 4] = bytes
                .try_into()
                .map_err(|_| "expected four bytes".to_owned())?;
            Ok(i32::from_le_bytes(bytes))
        }
    }

    fn operator() -> KeyedTaskEdgeReduceOperator<
        i32,
        i32,
        I32Serializer,
        I32Serializer,
        SharedTaskEdgeReducer<i32>,
    > {
        let partitioning = KeyGroupPartitioning::new(3, 12).unwrap();
        KeyedTaskEdgeReduceOperator {
            task_edge: KeyedTaskEdgeRuntime::new(
                partitioning,
                1,
                Arc::new(I32Serializer),
                Arc::new(I32Serializer),
            ),
            reducers: std::iter::repeat_with(|| {
                SharedTaskEdgeReducer(Arc::new(|previous, current| {
                    Ok::<i32, String>(previous + current)
                }))
            })
            .take(partitioning.parallelism())
            .collect(),
            state: std::iter::repeat_with(HashMap::new)
                .take(partitioning.parallelism())
                .collect(),
            opened_reducer_count: 0,
            _types: PhantomData,
        }
    }

    #[test]
    fn broadcasts_each_control_event_to_every_subtask_and_emits_it_once() {
        let mut operator = operator();
        operator.open().unwrap();
        let events = [
            RuntimeEvent::LatencyMarker(LatencyMarker::new(12, 34, 2)),
            RuntimeEvent::RecordAttributes(RecordAttributes::new(true)),
            RuntimeEvent::Watermark(Watermark::new(56)),
            RuntimeEvent::WatermarkStatus(WatermarkStatus::Idle),
        ];

        for event in &events {
            let output = operator
                .process_event(event)
                .unwrap_or_else(|error| panic!("{}", error.message));
            assert_eq!(output.output.main.len(), 1);
            assert!(same_control_event(
                event,
                &control_from_runtime(&output.output.main[0])
            ));
        }

        operator
            .finish()
            .unwrap_or_else(|error| panic!("{}", error.message));
    }

    fn control_from_runtime(event: &RuntimeEvent) -> StreamElement<KeyedValue<i32, i32>> {
        control_element(event).expect("test event is a control event")
    }

    #[test]
    fn keyed_payload_round_trip_excludes_routing_metadata() {
        let serializer = KeyedValueSerializer::<i32, i32, _, _> {
            key_serializer: Arc::new(I32Serializer),
            value_serializer: Arc::new(I32Serializer),
            _types: PhantomData,
        };
        let value = KeyedValue {
            key: 17,
            value: Arc::new(23),
            key_group: Some(4),
            subtask: 1,
        };
        let mut bytes = Vec::new();
        serializer.serialize(&value, &mut bytes).unwrap();

        let decoded = serializer.deserialize(&bytes).unwrap();
        assert_eq!(decoded.key, 17);
        assert_eq!(*decoded.value, 23);
        assert_eq!(decoded.key_group, None);
        assert_eq!(decoded.subtask, 0);
    }

    #[test]
    fn keyed_payload_rejects_truncation_and_trailing_bytes() {
        let serializer = KeyedValueSerializer::<i32, i32, _, _> {
            key_serializer: Arc::new(I32Serializer),
            value_serializer: Arc::new(I32Serializer),
            _types: PhantomData,
        };
        let value = KeyedValue {
            key: 17,
            value: Arc::new(23),
            key_group: None,
            subtask: 0,
        };
        let mut bytes = Vec::new();
        serializer.serialize(&value, &mut bytes).unwrap();

        assert!(serializer.deserialize(&bytes[..bytes.len() - 1]).is_err());
        bytes.push(0);
        assert!(serializer.deserialize(&bytes).is_err());
        assert!(serializer.deserialize(&[u8::MAX; 8]).is_err());
    }
}

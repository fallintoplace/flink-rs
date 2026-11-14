// SPDX-License-Identifier: MIT OR Apache-2.0
//! Task-edge transformations for streams that do not carry a key.

use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use flink_rs_core::{StreamElement, StreamRecord, ValueSerializer};

use crate::graph::{
    BatchError, IncrementalFactoryFn, IncrementalOperator, IncrementalOutput, RuntimeEvent,
    RuntimeRecord, SharedValue,
};
use crate::task_edge::{
    TaskEdge, TaskEdgeConfigurationError, TaskEdgeReceiver, TaskEdgeRoute, TaskEdgeSender,
};

use super::{
    DataStream, RichFilterFunction, RichFlatMapFunction, RichMapFunction, TaskEdgeFunctionLifecycle,
};

type RouteFn<T> = dyn Fn(usize, &T, usize) -> Result<TaskEdgeRoute, String> + Send + Sync;
type TransformFn<T> = Arc<dyn Fn(&T) -> Result<Vec<SharedValue>, String> + Send + Sync>;
type FilterFn<T> = Arc<dyn Fn(&T) -> Result<bool, String> + Send + Sync>;

impl<T> DataStream<T>
where
    T: Send + Sync + 'static,
{
    /// Maps values through a serialized local task edge.
    ///
    /// `route` receives the input record's source subtask, value, and target
    /// parallelism. Source records start at subtask `0`; records from an
    /// upstream task-edge transform retain the destination subtask assigned
    /// by that edge. Returned targets are processed in route order, so a
    /// route to multiple targets emits one mapped value per target. Control
    /// events are sent to every target and passed downstream once. The
    /// serializer encodes only input values. The buffer capacity must be
    /// positive. This uses the single-threaded local executor and does not
    /// provide network transport.
    pub fn map_with_task_edge<U, S, Route, RouteError, Mapper>(
        &self,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: S,
        route: Route,
        mapper: Mapper,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        S: ValueSerializer<T> + Send + Sync + 'static,
        Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
        RouteError: fmt::Display,
        Mapper: Fn(&T) -> U + Send + Sync + 'static,
    {
        let mapper = Arc::new(mapper);
        let transform: TransformFn<T> =
            Arc::new(move |value| Ok(vec![Arc::new(mapper(value)) as SharedValue]));
        let operator = build_task_edge_transform(
            self.output_parallelism(),
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            move || {
                (0..target_parallelism)
                    .map(|_| SharedTransformer {
                        transform: Arc::clone(&transform),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = self.environment.lock_graph().add_task_edge_map::<T, U>(
            self.node_id,
            target_parallelism,
            operator,
        );
        Ok(self.stream_for_node(node_id))
    }

    /// Maps values through a serialized local task edge, returning an
    /// execution error if the mapper or edge fails.
    ///
    /// Routing, timestamps, control events, buffering, and local-executor
    /// behavior match [`map_with_task_edge`](Self::map_with_task_edge).
    /// Mapper and serializer errors identify the zero-based input record.
    pub fn try_map_with_task_edge<U, S, Route, RouteError, Mapper, MapError>(
        &self,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: S,
        route: Route,
        mapper: Mapper,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        S: ValueSerializer<T> + Send + Sync + 'static,
        Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
        RouteError: fmt::Display,
        Mapper: Fn(&T) -> Result<U, MapError> + Send + Sync + 'static,
        MapError: fmt::Display,
    {
        let mapper = Arc::new(mapper);
        let transform: TransformFn<T> = Arc::new(move |value| {
            mapper(value)
                .map(|mapped| vec![Arc::new(mapped) as SharedValue])
                .map_err(|error| error.to_string())
        });
        let operator = build_task_edge_transform(
            self.output_parallelism(),
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            move || {
                (0..target_parallelism)
                    .map(|_| SharedTransformer {
                        transform: Arc::clone(&transform),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = self.environment.lock_graph().add_task_edge_map::<T, U>(
            self.node_id,
            target_parallelism,
            operator,
        );
        Ok(self.stream_for_node(node_id))
    }

    /// Maps values to zero or more outputs through a serialized local task
    /// edge. Each output retains the input timestamp.
    ///
    /// Routing, control events, buffering, and local-executor behavior match
    /// [`map_with_task_edge`](Self::map_with_task_edge). A route to multiple
    /// targets runs the mapper independently at each target.
    pub fn flat_map_with_task_edge<U, S, Route, RouteError, Mapper, Items>(
        &self,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: S,
        route: Route,
        mapper: Mapper,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        S: ValueSerializer<T> + Send + Sync + 'static,
        Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
        RouteError: fmt::Display,
        Mapper: Fn(&T) -> Items + Send + Sync + 'static,
        Items: IntoIterator<Item = U>,
    {
        let mapper = Arc::new(mapper);
        let transform: TransformFn<T> = Arc::new(move |value| {
            Ok(mapper(value)
                .into_iter()
                .map(|mapped| Arc::new(mapped) as SharedValue)
                .collect())
        });
        let operator = build_task_edge_transform(
            self.output_parallelism(),
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            move || {
                (0..target_parallelism)
                    .map(|_| SharedTransformer {
                        transform: Arc::clone(&transform),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = self
            .environment
            .lock_graph()
            .add_task_edge_flat_map::<T, U>(self.node_id, target_parallelism, operator);
        Ok(self.stream_for_node(node_id))
    }

    /// Maps values to zero or more outputs through a serialized local task
    /// edge, returning an execution error if the mapper or edge fails.
    /// Every output retains the input timestamp.
    ///
    /// Routing, control events, buffering, and local-executor behavior match
    /// [`map_with_task_edge`](Self::map_with_task_edge). Errors identify the
    /// zero-based input record.
    pub fn try_flat_map_with_task_edge<U, S, Route, RouteError, Mapper, Items, MapError>(
        &self,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: S,
        route: Route,
        mapper: Mapper,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        S: ValueSerializer<T> + Send + Sync + 'static,
        Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
        RouteError: fmt::Display,
        Mapper: Fn(&T) -> Result<Items, MapError> + Send + Sync + 'static,
        Items: IntoIterator<Item = U>,
        MapError: fmt::Display,
    {
        let mapper = Arc::new(mapper);
        let transform: TransformFn<T> = Arc::new(move |value| {
            mapper(value)
                .map(|items| {
                    items
                        .into_iter()
                        .map(|mapped| Arc::new(mapped) as SharedValue)
                        .collect()
                })
                .map_err(|error| error.to_string())
        });
        let operator = build_task_edge_transform(
            self.output_parallelism(),
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            move || {
                (0..target_parallelism)
                    .map(|_| SharedTransformer {
                        transform: Arc::clone(&transform),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = self
            .environment
            .lock_graph()
            .add_task_edge_flat_map::<T, U>(self.node_id, target_parallelism, operator);
        Ok(self.stream_for_node(node_id))
    }

    /// Keeps values selected by a predicate after serialized local task-edge
    /// routing.
    ///
    /// Routing, timestamps, control events, buffering, and local-executor
    /// behavior match [`map_with_task_edge`](Self::map_with_task_edge). A
    /// route to multiple targets evaluates the predicate independently at
    /// every target.
    pub fn filter_with_task_edge<S, Route, RouteError, Predicate>(
        &self,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: S,
        route: Route,
        predicate: Predicate,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        S: ValueSerializer<T> + Send + Sync + 'static,
        Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
        RouteError: fmt::Display,
        Predicate: Fn(&T) -> bool + Send + Sync + 'static,
    {
        let predicate = Arc::new(predicate);
        let predicate: FilterFn<T> = Arc::new(move |value| Ok(predicate(value)));
        let operator = build_task_edge_transform(
            self.output_parallelism(),
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            move || {
                (0..target_parallelism)
                    .map(|_| SharedFilter {
                        predicate: Arc::clone(&predicate),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = self.environment.lock_graph().add_task_edge_filter::<T>(
            self.node_id,
            target_parallelism,
            operator,
        );
        Ok(self.stream_for_node(node_id))
    }

    /// Keeps values selected by a fallible predicate after serialized local
    /// task-edge routing.
    ///
    /// Routing, timestamps, control events, buffering, and local-executor
    /// behavior match [`map_with_task_edge`](Self::map_with_task_edge).
    /// Predicate and serializer errors identify the zero-based input record.
    pub fn try_filter_with_task_edge<S, Route, RouteError, Predicate, PredicateError>(
        &self,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: S,
        route: Route,
        predicate: Predicate,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        S: ValueSerializer<T> + Send + Sync + 'static,
        Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
        RouteError: fmt::Display,
        Predicate: Fn(&T) -> Result<bool, PredicateError> + Send + Sync + 'static,
        PredicateError: fmt::Display,
    {
        let predicate = Arc::new(predicate);
        let fallible: FilterFn<T> =
            Arc::new(move |value| predicate(value).map_err(|error| error.to_string()));
        let operator = build_task_edge_transform(
            self.output_parallelism(),
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            move || {
                (0..target_parallelism)
                    .map(|_| SharedFilter {
                        predicate: Arc::clone(&fallible),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = self.environment.lock_graph().add_task_edge_filter::<T>(
            self.node_id,
            target_parallelism,
            operator,
        );
        Ok(self.stream_for_node(node_id))
    }

    /// Maps values through a serialized local task edge using one rich mapper
    /// per destination subtask.
    ///
    /// `factory` is called once per destination for each execution. Every
    /// mapper has independent state and `open`/`close` lifecycle hooks. Other
    /// routing and local-executor behavior matches
    /// [`map_with_task_edge`](Self::map_with_task_edge).
    pub fn map_rich_with_task_edge<U, S, Route, RouteError, Factory, Function>(
        &self,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: S,
        route: Route,
        factory: Factory,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        S: ValueSerializer<T> + Send + Sync + 'static,
        Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
        RouteError: fmt::Display,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichMapFunction<T, U>,
    {
        let factory = Arc::new(factory);
        let operator = build_task_edge_transform(
            self.output_parallelism(),
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            move || {
                (0..target_parallelism)
                    .map(|_| RichMapper {
                        function: factory(),
                        _types: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = self.environment.lock_graph().add_task_edge_map::<T, U>(
            self.node_id,
            target_parallelism,
            operator,
        );
        Ok(self.stream_for_node(node_id))
    }

    /// Maps values to zero or more outputs through a serialized local task
    /// edge using one rich flat-map function per destination subtask.
    /// Every output retains its input timestamp.
    ///
    /// `factory` is called once per destination for each execution. Each
    /// function has independent state and `open`/`close` lifecycle hooks.
    pub fn flat_map_rich_with_task_edge<U, S, Route, RouteError, Factory, Function>(
        &self,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: S,
        route: Route,
        factory: Factory,
    ) -> Result<DataStream<U>, TaskEdgeConfigurationError>
    where
        U: Send + Sync + 'static,
        S: ValueSerializer<T> + Send + Sync + 'static,
        Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
        RouteError: fmt::Display,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichFlatMapFunction<T, U>,
    {
        let factory = Arc::new(factory);
        let operator = build_task_edge_transform(
            self.output_parallelism(),
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            move || {
                (0..target_parallelism)
                    .map(|_| RichFlatMapper {
                        function: factory(),
                        _types: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = self
            .environment
            .lock_graph()
            .add_task_edge_flat_map::<T, U>(self.node_id, target_parallelism, operator);
        Ok(self.stream_for_node(node_id))
    }

    /// Keeps values selected by one rich predicate per destination subtask
    /// after serialized local task-edge routing.
    ///
    /// `factory` is called once per destination for each execution. Each
    /// predicate has independent state and `open`/`close` lifecycle hooks.
    pub fn filter_rich_with_task_edge<S, Route, RouteError, Factory, Function>(
        &self,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: S,
        route: Route,
        factory: Factory,
    ) -> Result<DataStream<T>, TaskEdgeConfigurationError>
    where
        S: ValueSerializer<T> + Send + Sync + 'static,
        Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
        RouteError: fmt::Display,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichFilterFunction<T>,
    {
        let factory = Arc::new(factory);
        let operator = build_task_edge_transform(
            self.output_parallelism(),
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            move || {
                (0..target_parallelism)
                    .map(|_| RichFilter {
                        function: factory(),
                        _value_type: PhantomData,
                    })
                    .collect()
            },
        )?;
        let node_id = self.environment.lock_graph().add_task_edge_filter::<T>(
            self.node_id,
            target_parallelism,
            operator,
        );
        Ok(self.stream_for_node(node_id))
    }
}

fn build_task_edge_transform<T, S, Route, RouteError, Factory, Function>(
    source_parallelism: usize,
    target_parallelism: usize,
    buffer_capacity: usize,
    serializer: S,
    route: Route,
    factory: Factory,
) -> Result<IncrementalFactoryFn, TaskEdgeConfigurationError>
where
    T: Send + Sync + 'static,
    S: ValueSerializer<T> + Send + Sync + 'static,
    Route: Fn(usize, &T, usize) -> Result<TaskEdgeRoute, RouteError> + Send + Sync + 'static,
    RouteError: fmt::Display,
    Factory: Fn() -> Vec<Function> + Send + Sync + 'static,
    Function: DataTaskEdgeFunction<T> + 'static,
{
    if target_parallelism == 0 {
        return Err(TaskEdgeConfigurationError::ZeroTargetParallelism);
    }
    if buffer_capacity == 0 {
        return Err(TaskEdgeConfigurationError::ZeroBufferCapacity);
    }

    let serializer = Arc::new(serializer);
    let route: Arc<RouteFn<T>> = Arc::new(move |source, value, parallelism| {
        let route = route(source, value, parallelism).map_err(|error| error.to_string())?;
        if route.key_group().is_some() {
            return Err("unkeyed task-edge routes cannot carry key-group metadata".to_owned());
        }
        Ok(route)
    });
    let factory = Arc::new(factory);
    Ok(Arc::new(move || {
        Box::new(DataTaskEdgeTransformOperator {
            runtime: DataTaskEdgeRuntime::new(
                source_parallelism,
                target_parallelism,
                buffer_capacity,
                Arc::clone(&serializer),
                Arc::clone(&route),
            ),
            functions: factory(),
            opened_function_count: 0,
            _value_type: PhantomData,
        })
    }))
}

struct DataTaskEdgeTransformOperator<T, S, Function> {
    runtime: DataTaskEdgeRuntime<T, S>,
    functions: Vec<Function>,
    opened_function_count: usize,
    _value_type: PhantomData<fn() -> T>,
}

impl<T, S, Function> IncrementalOperator for DataTaskEdgeTransformOperator<T, S, Function>
where
    T: Send + Sync + 'static,
    S: ValueSerializer<T> + Send + Sync + 'static,
    Function: DataTaskEdgeFunction<T> + 'static,
{
    fn open(&mut self) -> Result<(), String> {
        self.runtime.open()?;
        if self.functions.len() != self.runtime.target_parallelism {
            return Err(format!(
                "task-edge transform has {} instances for parallelism {}",
                self.functions.len(),
                self.runtime.target_parallelism
            ));
        }
        self.opened_function_count = super::open_task_edge_functions(&mut self.functions)?;
        Ok(())
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        match event {
            RuntimeEvent::Record(record) => {
                let received = self.runtime.receive_record(record)?;
                let mut output = Vec::new();
                for routed in received {
                    let function =
                        self.functions
                            .get_mut(routed.target_subtask)
                            .ok_or_else(|| {
                                super::batch_error(
                                    Some(routed.record_index),
                                    "task-edge target has no transform instance",
                                )
                            })?;
                    let transformed = function.transform(&routed.value).map_err(|message| {
                        super::batch_error(Some(routed.record_index), message)
                    })?;
                    output.extend(transformed.into_iter().map(|value| {
                        RuntimeEvent::Record(RuntimeRecord::with_subtask(
                            value,
                            routed.timestamp,
                            routed.target_subtask,
                        ))
                    }));
                }
                self.runtime.record_succeeded();
                Ok(super::output(output))
            }
            _ => self.runtime.process_control_event(event),
        }
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(super::empty_output())
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        self.runtime.finish()
    }

    fn close(&mut self) -> Result<(), String> {
        let opened_count = std::mem::replace(&mut self.opened_function_count, 0);
        let errors = super::close_task_edge_functions::<T, _>(&mut self.functions[..opened_count]);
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

trait DataTaskEdgeFunction<T>: TaskEdgeFunctionLifecycle<T> {
    fn transform(&mut self, value: &Arc<T>) -> Result<Vec<SharedValue>, String>;
}

struct SharedTransformer<T> {
    transform: TransformFn<T>,
    _value_type: PhantomData<fn(&T)>,
}

impl<T> TaskEdgeFunctionLifecycle<T> for SharedTransformer<T> where T: Send + Sync + 'static {}

impl<T> DataTaskEdgeFunction<T> for SharedTransformer<T>
where
    T: Send + Sync + 'static,
{
    fn transform(&mut self, value: &Arc<T>) -> Result<Vec<SharedValue>, String> {
        (self.transform)(value.as_ref())
    }
}

struct SharedFilter<T> {
    predicate: FilterFn<T>,
    _value_type: PhantomData<fn(&T)>,
}

impl<T> TaskEdgeFunctionLifecycle<T> for SharedFilter<T> where T: Send + Sync + 'static {}

impl<T> DataTaskEdgeFunction<T> for SharedFilter<T>
where
    T: Send + Sync + 'static,
{
    fn transform(&mut self, value: &Arc<T>) -> Result<Vec<SharedValue>, String> {
        if (self.predicate)(value.as_ref())? {
            Ok(vec![Arc::clone(value) as SharedValue])
        } else {
            Ok(Vec::new())
        }
    }
}

struct RichMapper<T, U, Function> {
    function: Function,
    _types: PhantomData<fn(&T) -> U>,
}

impl<T, U, Function> TaskEdgeFunctionLifecycle<T> for RichMapper<T, U, Function>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    Function: RichMapFunction<T, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }
}

impl<T, U, Function> DataTaskEdgeFunction<T> for RichMapper<T, U, Function>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    Function: RichMapFunction<T, U>,
{
    fn transform(&mut self, value: &Arc<T>) -> Result<Vec<SharedValue>, String> {
        self.function
            .map(value.as_ref())
            .map(|mapped| vec![Arc::new(mapped) as SharedValue])
    }
}

struct RichFlatMapper<T, U, Function> {
    function: Function,
    _types: PhantomData<fn(&T) -> U>,
}

impl<T, U, Function> TaskEdgeFunctionLifecycle<T> for RichFlatMapper<T, U, Function>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    Function: RichFlatMapFunction<T, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }
}

impl<T, U, Function> DataTaskEdgeFunction<T> for RichFlatMapper<T, U, Function>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    Function: RichFlatMapFunction<T, U>,
{
    fn transform(&mut self, value: &Arc<T>) -> Result<Vec<SharedValue>, String> {
        self.function.flat_map(value.as_ref()).map(|values| {
            values
                .into_iter()
                .map(|mapped| Arc::new(mapped) as SharedValue)
                .collect()
        })
    }
}

struct RichFilter<T, Function> {
    function: Function,
    _value_type: PhantomData<fn(&T)>,
}

impl<T, Function> TaskEdgeFunctionLifecycle<T> for RichFilter<T, Function>
where
    T: Send + Sync + 'static,
    Function: RichFilterFunction<T>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }
}

impl<T, Function> DataTaskEdgeFunction<T> for RichFilter<T, Function>
where
    T: Send + Sync + 'static,
    Function: RichFilterFunction<T>,
{
    fn transform(&mut self, value: &Arc<T>) -> Result<Vec<SharedValue>, String> {
        if self.function.filter(value.as_ref())? {
            Ok(vec![Arc::clone(value) as SharedValue])
        } else {
            Ok(Vec::new())
        }
    }
}

struct ArcValueSerializer<T, Serializer> {
    serializer: Arc<Serializer>,
    _value_type: PhantomData<fn() -> T>,
}

impl<T, Serializer> ValueSerializer<Arc<T>> for ArcValueSerializer<T, Serializer>
where
    Serializer: ValueSerializer<T>,
{
    type Error = String;

    fn serialize(&self, value: &Arc<T>, output: &mut Vec<u8>) -> Result<(), Self::Error> {
        self.serializer
            .serialize(value.as_ref(), output)
            .map_err(|error| format!("value serializer failed: {error}"))
    }

    fn deserialize(&self, bytes: &[u8]) -> Result<Arc<T>, Self::Error> {
        self.serializer
            .deserialize(bytes)
            .map(Arc::new)
            .map_err(|error| format!("value deserializer failed: {error}"))
    }
}

type EdgeSender<T, S> = TaskEdgeSender<Arc<T>, ArcValueSerializer<T, S>>;
type EdgeReceiver<T, S> = TaskEdgeReceiver<Arc<T>, ArcValueSerializer<T, S>>;

struct RoutedRecord<T> {
    target_subtask: usize,
    value: Arc<T>,
    timestamp: Option<i64>,
    record_index: usize,
}

struct DataTaskEdgeRuntime<T, S> {
    source_parallelism: usize,
    target_parallelism: usize,
    buffer_capacity: usize,
    serializer: Arc<S>,
    route: Arc<RouteFn<T>>,
    senders: Vec<EdgeSender<T, S>>,
    receivers: Vec<EdgeReceiver<T, S>>,
    record_index: usize,
    finished: bool,
}

impl<T, S> DataTaskEdgeRuntime<T, S>
where
    T: Send + Sync + 'static,
    S: ValueSerializer<T> + Send + Sync + 'static,
{
    fn new(
        source_parallelism: usize,
        target_parallelism: usize,
        buffer_capacity: usize,
        serializer: Arc<S>,
        route: Arc<RouteFn<T>>,
    ) -> Self {
        Self {
            source_parallelism,
            target_parallelism,
            buffer_capacity,
            serializer,
            route,
            senders: Vec::new(),
            receivers: Vec::new(),
            record_index: 0,
            finished: false,
        }
    }

    fn open(&mut self) -> Result<(), String> {
        let route = Arc::clone(&self.route);
        let edge = TaskEdge::new(
            self.source_parallelism,
            self.target_parallelism,
            self.buffer_capacity,
            ArcValueSerializer {
                serializer: Arc::clone(&self.serializer),
                _value_type: PhantomData,
            },
            move |source_subtask, value: &Arc<T>, target_parallelism| {
                route(source_subtask, value.as_ref(), target_parallelism)
            },
        )
        .map_err(|error| error.to_string())?;
        let (senders, receivers) = edge.into_parts();
        if senders.len() != self.source_parallelism || receivers.len() != self.target_parallelism {
            return Err("task-edge created an invalid local topology".to_owned());
        }
        self.senders = senders;
        self.receivers = receivers;
        Ok(())
    }

    fn receive_record(
        &mut self,
        record: &RuntimeRecord,
    ) -> Result<Vec<RoutedRecord<T>>, BatchError> {
        let index = self.record_index;
        let value = Arc::clone(&record.value).downcast::<T>().map_err(|_| {
            super::batch_error(
                Some(index),
                "runtime value does not match task-edge stream type",
            )
        })?;
        let stream_record = match record.timestamp {
            Some(timestamp) => StreamRecord::with_timestamp(Arc::clone(&value), timestamp),
            None => StreamRecord::new(Arc::clone(&value)),
        };
        let source_parallelism = self.source_parallelism;
        let sender = self.senders.get_mut(record.subtask).ok_or_else(|| {
            super::batch_error(
                Some(index),
                format!(
                    "source subtask {} is outside task-edge parallelism {}",
                    record.subtask, source_parallelism
                ),
            )
        })?;
        let targets = sender
            .send_with_targets(&StreamElement::Record(stream_record))
            .map_err(|error| {
                super::batch_error(Some(index), format!("task-edge send failed: {error}"))
            })?;

        let mut routed = Vec::with_capacity(targets.len());
        for target_subtask in targets {
            let received = self
                .receivers
                .get_mut(target_subtask)
                .ok_or_else(|| {
                    super::batch_error(Some(index), "task-edge target is outside its topology")
                })?
                .recv()
                .map_err(|error| {
                    super::batch_error(Some(index), format!("task-edge receive failed: {error}"))
                })?
                .ok_or_else(|| {
                    super::batch_error(Some(index), "task-edge ended before a routed record")
                })?;
            let received_source = received.source_subtask();
            let received_target = received.target_subtask();
            let key_group = received.key_group();
            let decoded = match received.into_element() {
                StreamElement::Record(record) => record,
                _ => {
                    return Err(super::batch_error(
                        Some(index),
                        "task-edge returned a control event for a record",
                    ));
                }
            };
            if received_source != record.subtask
                || received_target != target_subtask
                || key_group.is_some()
                || decoded.timestamp() != record.timestamp
            {
                return Err(super::batch_error(
                    Some(index),
                    "task-edge returned mismatched routing metadata",
                ));
            }
            routed.push(RoutedRecord {
                target_subtask,
                value: decoded.into_value(),
                timestamp: record.timestamp,
                record_index: index,
            });
        }
        Ok(routed)
    }

    fn record_succeeded(&mut self) {
        self.record_index += 1;
    }

    fn process_control_event(
        &mut self,
        event: &RuntimeEvent,
    ) -> Result<IncrementalOutput, BatchError> {
        let element = super::control_element(event).ok_or_else(|| {
            super::batch_error(None, "task-edge received an unsupported runtime event")
        })?;
        let targets = self
            .senders
            .first_mut()
            .ok_or_else(|| super::batch_error(None, "task-edge operator is not open"))?
            .send_with_targets(&element)
            .map_err(|error| {
                super::batch_error(None, format!("task-edge control send failed: {error}"))
            })?;

        for target_subtask in targets {
            let received = self
                .receivers
                .get_mut(target_subtask)
                .ok_or_else(|| {
                    super::batch_error(None, "task-edge control target is outside its topology")
                })?
                .recv()
                .map_err(|error| {
                    super::batch_error(None, format!("task-edge control receive failed: {error}"))
                })?
                .ok_or_else(|| {
                    super::batch_error(None, "task-edge ended before a control event")
                })?;
            if received.source_subtask() != 0
                || received.target_subtask() != target_subtask
                || received.key_group().is_some()
                || !super::same_control_event(event, received.element())
            {
                return Err(super::batch_error(
                    None,
                    "task-edge returned mismatched control-event data",
                ));
            }
        }
        Ok(super::output(vec![event.clone()]))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        if self.finished {
            return Ok(super::empty_output());
        }
        if self.senders.len() != self.source_parallelism {
            return Err(super::batch_error(None, "task-edge operator is not open"));
        }
        for sender in &mut self.senders {
            sender.finish().map_err(|error| {
                super::batch_error(None, format!("task-edge finish failed: {error}"))
            })?;
        }
        for receiver in &mut self.receivers {
            match receiver.recv().map_err(|error| {
                super::batch_error(None, format!("task-edge drain failed: {error}"))
            })? {
                None => {}
                Some(_) => {
                    return Err(super::batch_error(
                        None,
                        "task-edge receiver returned an event after producer completion",
                    ));
                }
            }
        }
        self.finished = true;
        Ok(super::empty_output())
    }
}

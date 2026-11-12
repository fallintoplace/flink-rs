// SPDX-License-Identifier: MIT OR Apache-2.0
//! Build operators that consume two typed stream inputs.

use super::*;

/// Two streams that keep their input types while sharing a downstream operator.
pub struct ConnectedStreams<T1, T2> {
    first: DataStream<T1>,
    second: DataStream<T2>,
}

impl<T1, T2> ConnectedStreams<T1, T2>
where
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
{
    pub(super) fn new(first: DataStream<T1>, second: DataStream<T2>) -> Self {
        Self { first, second }
    }

    /// Maps records from either input to one output value.
    ///
    /// Each input has its own callback because the input types can differ.
    /// Record timestamps and merged input watermarks are preserved.
    pub fn map<U, F1, F2>(self, first_mapper: F1, second_mapper: F2) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F1: Fn(&T1) -> U + Send + Sync + 'static,
        F2: Fn(&T2) -> U + Send + Sync + 'static,
    {
        let first: MapFn = Arc::new(move |record| {
            let value = typed_value::<T1>(record)?;
            Ok(Arc::new(first_mapper(value)) as SharedValue)
        });
        let second: MapFn = Arc::new(move |record| {
            let value = typed_value::<T2>(record)?;
            Ok(Arc::new(second_mapper(value)) as SharedValue)
        });
        self.add_co_map(first, second)
    }

    /// Maps records from either input to one output, with fallible callbacks.
    ///
    /// A callback error stops execution and reports the connected operator's
    /// input record index. Record timestamps and merged input watermarks are
    /// preserved.
    pub fn try_map<U, F1, F2, E1, E2>(self, first_mapper: F1, second_mapper: F2) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F1: Fn(&T1) -> Result<U, E1> + Send + Sync + 'static,
        F2: Fn(&T2) -> Result<U, E2> + Send + Sync + 'static,
        E1: fmt::Display,
        E2: fmt::Display,
    {
        let first: MapFn = Arc::new(move |record| {
            let value = typed_value::<T1>(record)?;
            first_mapper(value)
                .map(|value| Arc::new(value) as SharedValue)
                .map_err(|error| error.to_string())
        });
        let second: MapFn = Arc::new(move |record| {
            let value = typed_value::<T2>(record)?;
            second_mapper(value)
                .map(|value| Arc::new(value) as SharedValue)
                .map_err(|error| error.to_string())
        });
        self.add_co_map(first, second)
    }

    /// Maps records from either input to zero or more output values.
    ///
    /// Each input has its own callback because the input types can differ.
    /// Every emitted record keeps its input timestamp.
    pub fn flat_map<U, F1, F2, I1, I2>(self, first_mapper: F1, second_mapper: F2) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F1: Fn(&T1) -> I1 + Send + Sync + 'static,
        F2: Fn(&T2) -> I2 + Send + Sync + 'static,
        I1: IntoIterator<Item = U>,
        I2: IntoIterator<Item = U>,
    {
        let first: FlatMapFn = Arc::new(move |record| {
            let value = typed_value::<T1>(record)?;
            Ok(first_mapper(value)
                .into_iter()
                .map(|value| Arc::new(value) as SharedValue)
                .collect())
        });
        let second: FlatMapFn = Arc::new(move |record| {
            let value = typed_value::<T2>(record)?;
            Ok(second_mapper(value)
                .into_iter()
                .map(|value| Arc::new(value) as SharedValue)
                .collect())
        });
        self.add_co_flat_map(first, second)
    }

    /// Maps records from either input to zero or more outputs, with fallible callbacks.
    ///
    /// A callback error stops execution and reports the connected operator's
    /// input record index. Every emitted record keeps its input timestamp.
    pub fn try_flat_map<U, F1, F2, I1, I2, E1, E2>(
        self,
        first_mapper: F1,
        second_mapper: F2,
    ) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F1: Fn(&T1) -> Result<I1, E1> + Send + Sync + 'static,
        F2: Fn(&T2) -> Result<I2, E2> + Send + Sync + 'static,
        I1: IntoIterator<Item = U>,
        I2: IntoIterator<Item = U>,
        E1: fmt::Display,
        E2: fmt::Display,
    {
        let first: FlatMapFn = Arc::new(move |record| {
            let value = typed_value::<T1>(record)?;
            first_mapper(value)
                .map(|values| {
                    values
                        .into_iter()
                        .map(|value| Arc::new(value) as SharedValue)
                        .collect()
                })
                .map_err(|error| error.to_string())
        });
        let second: FlatMapFn = Arc::new(move |record| {
            let value = typed_value::<T2>(record)?;
            second_mapper(value)
                .map(|values| {
                    values
                        .into_iter()
                        .map(|value| Arc::new(value) as SharedValue)
                        .collect()
                })
                .map_err(|error| error.to_string())
        });
        self.add_co_flat_map(first, second)
    }

    fn add_co_map<U>(&self, first: MapFn, second: MapFn) -> DataStream<U>
    where
        U: Send + Sync + 'static,
    {
        let node_id = self.first.environment.lock_graph().add_co_map::<T1, T2, U>(
            self.first.node_id,
            self.second.node_id,
            first,
            second,
        );
        self.first.stream_for_node(node_id)
    }

    fn add_co_flat_map<U>(&self, first: FlatMapFn, second: FlatMapFn) -> DataStream<U>
    where
        U: Send + Sync + 'static,
    {
        let node_id = self
            .first
            .environment
            .lock_graph()
            .add_co_flat_map::<T1, T2, U>(self.first.node_id, self.second.node_id, first, second);
        self.first.stream_for_node(node_id)
    }

    /// Processes both input streams with operator-scoped timers and side outputs.
    ///
    /// The factory creates a fresh function and timer service for each local
    /// execution. Event-time timers follow the combined input watermark. Use
    /// [`Self::key_by`] first when timers and state should be scoped per key.
    pub fn process<U, Factory, Function>(&self, factory: Factory) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: CoProcessFunction<T1, T2, U>,
    {
        let processing_time = Arc::clone(&self.first.environment.processing_time);
        let factory = Arc::new(factory);
        let process: IncrementalFactoryFn = Arc::new(move || {
            Box::new(CoProcessOperator::<T1, T2, U, Function>::new(
                factory(),
                Arc::clone(&processing_time),
            ))
        });
        let node_id = self
            .first
            .environment
            .lock_graph()
            .add_co_process::<T1, T2, U>(self.first.node_id, self.second.node_id, process);
        self.first.stream_for_node(node_id)
    }

    /// Selects a common key independently from each input stream.
    ///
    /// Equal keys from either input share the same state and timer scope.
    pub fn key_by<K, F1, F2>(
        self,
        first_selector: F1,
        second_selector: F2,
    ) -> KeyedConnectedStreams<K, T1, T2>
    where
        K: Send + Sync + 'static,
        F1: Fn(&T1) -> K + Send + Sync + 'static,
        F2: Fn(&T2) -> K + Send + Sync + 'static,
    {
        KeyedConnectedStreams {
            first: self.first.key_by(first_selector),
            second: self.second.key_by(second_selector),
        }
    }

    /// Selects a common key with fallible selectors for the two input streams.
    ///
    /// A selector error stops execution and reports which input record failed.
    pub fn try_key_by<K, F1, F2, E1, E2>(
        self,
        first_selector: F1,
        second_selector: F2,
    ) -> KeyedConnectedStreams<K, T1, T2>
    where
        K: Send + Sync + 'static,
        F1: Fn(&T1) -> Result<K, E1> + Send + Sync + 'static,
        F2: Fn(&T2) -> Result<K, E2> + Send + Sync + 'static,
        E1: fmt::Display,
        E2: fmt::Display,
    {
        KeyedConnectedStreams {
            first: self.first.try_key_by(first_selector),
            second: self.second.try_key_by(second_selector),
        }
    }
}

/// Connected streams keyed independently with selectors that return the same key type.
pub struct KeyedConnectedStreams<K, T1, T2> {
    first: KeyedStream<K, T1>,
    second: KeyedStream<K, T2>,
}

impl<K, T1, T2> KeyedConnectedStreams<K, T1, T2>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
{
    /// Processes both inputs with shared per-key state, timers, and side outputs.
    ///
    /// The factory creates a fresh function and in-memory state store for each
    /// local execution. Records from the two inputs are handled as the local
    /// runtime receives them; event-time progress follows the minimum active
    /// input watermark.
    pub fn process<U, Factory, Function>(&self, factory: Factory) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: KeyedCoProcessFunction<K, T1, T2, U>,
    {
        let first_stream = &self.first.stream;
        let second_stream = &self.second.stream;
        let processing_time = Arc::clone(&first_stream.environment.processing_time);
        let factory = Arc::new(factory);
        let process: IncrementalFactoryFn = Arc::new(move || {
            Box::new(KeyedCoProcessOperator::<K, T1, T2, U, Function>::new(
                factory(),
                Arc::clone(&processing_time),
            ))
        });
        let node_id = first_stream
            .environment
            .lock_graph()
            .add_keyed_co_process::<KeyedValue<K, T1>, KeyedValue<K, T2>, U>(
                first_stream.node_id,
                second_stream.node_id,
                type_name::<KeyedValue<K, T1>>(),
                type_name::<KeyedValue<K, T2>>(),
                process,
            );
        first_stream.stream_for_node(node_id)
    }
}

/// A pair of keyed streams ready to configure an event-time interval join.
pub struct KeyedIntervalJoin<K, T1, T2> {
    first: KeyedStream<K, T1>,
    second: KeyedStream<K, T2>,
}

/// A keyed interval join with its time bounds and late-data outputs configured.
pub struct KeyedIntervalJoinBuilder<K, T1, T2> {
    first: KeyedStream<K, T1>,
    second: KeyedStream<K, T2>,
    lower_bound_ms: i64,
    upper_bound_ms: i64,
    lower_bound_inclusive: bool,
    upper_bound_inclusive: bool,
    left_late_data_tag: Option<String>,
    right_late_data_tag: Option<String>,
}

/// An invalid keyed interval join configuration.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IntervalJoinError {
    /// The lower time bound is greater than the upper time bound.
    LowerBoundAfterUpperBound {
        /// Configured lower bound in milliseconds.
        lower_bound_ms: i64,
        /// Configured upper bound in milliseconds.
        upper_bound_ms: i64,
    },
}

impl fmt::Display for IntervalJoinError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LowerBoundAfterUpperBound {
                lower_bound_ms,
                upper_bound_ms,
            } => write!(
                formatter,
                "interval join lower bound {lower_bound_ms}ms is greater than upper bound {upper_bound_ms}ms"
            ),
        }
    }
}

impl std::error::Error for IntervalJoinError {}

impl<K, T> KeyedStream<K, T>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    /// Starts an event-time interval join with another stream keyed the same way.
    ///
    /// Both streams must belong to the same execution environment and use the
    /// same key type. Use [`KeyedIntervalJoin::between`] to configure the
    /// inclusive time bounds.
    pub fn interval_join<T2>(
        &self,
        other: &KeyedStream<K, T2>,
    ) -> Result<KeyedIntervalJoin<K, T, T2>, StreamBuildError>
    where
        T2: Send + Sync + 'static,
    {
        self.stream.connect(&other.stream)?;
        Ok(KeyedIntervalJoin {
            first: self.clone(),
            second: other.clone(),
        })
    }
}

impl<K, T1, T2> KeyedIntervalJoin<K, T1, T2>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
{
    /// Sets signed millisecond bounds for matching right timestamps.
    ///
    /// A right record matches a left record at timestamp `t` when its
    /// timestamp is within `[t + lower_bound_ms, t + upper_bound_ms]`.
    /// Both bounds are inclusive unless the corresponding builder method
    /// makes one exclusive.
    pub fn between(
        self,
        lower_bound_ms: i64,
        upper_bound_ms: i64,
    ) -> Result<KeyedIntervalJoinBuilder<K, T1, T2>, IntervalJoinError> {
        if lower_bound_ms > upper_bound_ms {
            return Err(IntervalJoinError::LowerBoundAfterUpperBound {
                lower_bound_ms,
                upper_bound_ms,
            });
        }
        Ok(KeyedIntervalJoinBuilder {
            first: self.first,
            second: self.second,
            lower_bound_ms,
            upper_bound_ms,
            lower_bound_inclusive: true,
            upper_bound_inclusive: true,
            left_late_data_tag: None,
            right_late_data_tag: None,
        })
    }
}

impl<K, T1, T2> KeyedIntervalJoinBuilder<K, T1, T2>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T1: Send + Sync + 'static,
    T2: Send + Sync + 'static,
{
    /// Excludes records exactly on the lower time bound.
    pub fn lower_bound_exclusive(mut self) -> Self {
        self.lower_bound_inclusive = false;
        self
    }

    /// Excludes records exactly on the upper time bound.
    pub fn upper_bound_exclusive(mut self) -> Self {
        self.upper_bound_inclusive = false;
        self
    }

    /// Sends late records from the left input to `output_tag`.
    pub fn left_late_data_output(mut self, output_tag: &OutputTag<T1>) -> Self {
        self.left_late_data_tag = Some(output_tag.id().to_owned());
        self
    }

    /// Sends late records from the right input to `output_tag`.
    pub fn right_late_data_output(mut self, output_tag: &OutputTag<T2>) -> Self {
        self.right_late_data_tag = Some(output_tag.id().to_owned());
        self
    }

    /// Joins matching pairs and returns zero or more output values per pair.
    ///
    /// Each output record receives the greater timestamp from its input pair.
    /// The function and interval buffers are local to one execution.
    pub fn process<U, Factory, Function>(self, factory: Factory) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: IntervalJoinFunction<T1, T2, U>,
    {
        let factory = Arc::new(factory);
        let lower_bound_ms = self.lower_bound_ms;
        let upper_bound_ms = self.upper_bound_ms;
        let lower_bound_inclusive = self.lower_bound_inclusive;
        let upper_bound_inclusive = self.upper_bound_inclusive;
        let left_late_data_tag = self.left_late_data_tag;
        let right_late_data_tag = self.right_late_data_tag;
        let registered_left_late_data_tag = left_late_data_tag.clone();
        let registered_right_late_data_tag = right_late_data_tag.clone();
        let process: IncrementalFactoryFn = Arc::new(move || {
            Box::new(IntervalJoinOperator::<K, T1, T2, U, Function>::new(
                factory(),
                lower_bound_ms,
                upper_bound_ms,
                lower_bound_inclusive,
                upper_bound_inclusive,
                left_late_data_tag.clone(),
                right_late_data_tag.clone(),
            ))
        });
        let first_stream = &self.first.stream;
        let second_stream = &self.second.stream;
        let node_id = {
            let mut graph = first_stream.environment.lock_graph();
            let node_id = graph.add_interval_join::<KeyedValue<K, T1>, KeyedValue<K, T2>, U>(
                first_stream.node_id,
                second_stream.node_id,
                type_name::<KeyedValue<K, T1>>(),
                type_name::<KeyedValue<K, T2>>(),
                process,
            );
            if let Some(tag_id) = registered_left_late_data_tag {
                graph.register_side_output::<T1>(node_id, tag_id);
            }
            if let Some(tag_id) = registered_right_late_data_tag {
                graph.register_side_output::<T2>(node_id, tag_id);
            }
            node_id
        };
        first_stream.stream_for_node(node_id)
    }
}

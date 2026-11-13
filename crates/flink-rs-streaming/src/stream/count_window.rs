// SPDX-License-Identifier: MIT OR Apache-2.0
//! Count-based keyed windows.

use super::*;

/// A count-window size or slide is invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CountWindowConfigurationError {
    /// The number of records in the window must be greater than zero.
    InvalidWindowSize,
    /// The number of records between firings must be greater than zero.
    InvalidSlide,
}

impl fmt::Display for CountWindowConfigurationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidWindowSize => {
                write!(formatter, "count window size must be greater than zero")
            }
            Self::InvalidSlide => write!(formatter, "count window slide must be greater than zero"),
        }
    }
}

impl std::error::Error for CountWindowConfigurationError {}

/// A keyed stream configured to group records into count windows.
///
/// Each key keeps at most `size` values. A window fires after every `slide`
/// records for that key. Sliding windows may fire with fewer than `size`
/// values during startup. They do not emit a final partial window when the
/// input finishes. Emitted records use the global window timestamp
/// (`i64::MAX`).
pub struct CountWindowedStream<K, T> {
    stream: DataStream<KeyedValue<K, T>>,
    size: usize,
    slide: usize,
}

struct CountWindowState<T> {
    values: VecDeque<Arc<T>>,
    records_since_fire: usize,
}

impl<T> Default for CountWindowState<T> {
    fn default() -> Self {
        Self {
            values: VecDeque::new(),
            records_since_fire: 0,
        }
    }
}

impl<K, T> KeyedStream<K, T>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    /// Groups each key's records into non-overlapping windows of `size`.
    ///
    /// A final partial window is not emitted. Use [`Self::count_window_with_slide`]
    /// to configure overlapping windows.
    pub fn count_window(
        &self,
        size: usize,
    ) -> Result<CountWindowedStream<K, T>, CountWindowConfigurationError> {
        self.count_window_with_slide(size, size)
    }

    /// Groups each key's records into windows of `size`, firing every `slide`
    /// records.
    ///
    /// When `slide < size`, windows overlap and early firings may contain fewer
    /// than `size` values. When `slide > size`, records between windows are
    /// ignored by the window result, matching a count trigger followed by count
    /// eviction.
    pub fn count_window_with_slide(
        &self,
        size: usize,
        slide: usize,
    ) -> Result<CountWindowedStream<K, T>, CountWindowConfigurationError> {
        if size == 0 {
            return Err(CountWindowConfigurationError::InvalidWindowSize);
        }
        if slide == 0 {
            return Err(CountWindowConfigurationError::InvalidSlide);
        }

        Ok(CountWindowedStream {
            stream: self.stream.clone(),
            size,
            slide,
        })
    }
}

impl<K, T> CountWindowedStream<K, T>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    /// Returns the maximum number of values retained for each key.
    pub const fn size(&self) -> usize {
        self.size
    }

    /// Returns the number of records between firings for each key.
    pub const fn slide(&self) -> usize {
        self.slide
    }

    /// Reduces each key's count window when its count trigger fires.
    pub fn reduce<F>(&self, reducer: F) -> DataStream<T>
    where
        F: Fn(&T, &T) -> T + Send + Sync + 'static,
    {
        self.try_reduce(move |previous, current| {
            Ok::<T, std::convert::Infallible>(reducer(previous, current))
        })
    }

    /// Reduces each key's count window with a fallible function.
    ///
    /// Callback errors fail the operator and include the index of the record
    /// that caused the firing.
    pub fn try_reduce<F, E>(&self, reducer: F) -> DataStream<T>
    where
        F: Fn(&T, &T) -> Result<T, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let reducer: ReducerFn<T> = Arc::new(move |previous, current| {
            reducer(previous, current).map_err(|error| error.to_string())
        });
        self.window_with_operation_factory(
            move || {
                Box::new(ReduceWindowOperation {
                    reducer: WindowReducer::Stateless(Arc::clone(&reducer)),
                })
            },
            StreamNodeKind::WindowReduce,
        )
    }

    /// Reduces each key's count window with a stateful function.
    ///
    /// The factory creates one reducer for each execution. Its lifecycle hooks
    /// run around count-window processing.
    pub fn reduce_rich<Factory, Function>(&self, factory: Factory) -> DataStream<T>
    where
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichReduceFunction<T>,
    {
        self.window_with_operation_factory(
            move || {
                let function: Box<dyn RichReduceFunction<T>> = Box::new(factory());
                Box::new(ReduceWindowOperation {
                    reducer: WindowReducer::Rich(Arc::new(Mutex::new(function))),
                })
            },
            StreamNodeKind::WindowReduce,
        )
    }

    /// Aggregates each key's count window with a separate accumulator and
    /// result type.
    pub fn aggregate<ACC, OUT, Function>(&self, function: Function) -> DataStream<OUT>
    where
        ACC: Send + 'static,
        OUT: Send + Sync + 'static,
        Function: AggregateFunction<T, ACC, OUT>,
    {
        let function = Arc::new(function);
        self.window_with_operation_factory(
            move || {
                Box::new(AggregateWindowOperation {
                    function: Arc::clone(&function),
                    _input_accumulator: PhantomData,
                    _output: PhantomData,
                })
            },
            StreamNodeKind::WindowAggregate,
        )
    }

    /// Fallibly aggregates each key's count window with a separate accumulator
    /// and result type.
    pub fn try_aggregate<ACC, OUT, Function>(&self, function: Function) -> DataStream<OUT>
    where
        ACC: Send + 'static,
        OUT: Send + Sync + 'static,
        Function: TryAggregateFunction<T, ACC, OUT>,
    {
        let function = Arc::new(function);
        self.window_with_operation_factory(
            move || {
                Box::new(TryAggregateWindowOperation {
                    function: Arc::clone(&function),
                    _input_accumulator: PhantomData,
                    _output: PhantomData,
                })
            },
            StreamNodeKind::WindowAggregate,
        )
    }

    /// Aggregates each key's count window with a stateful function.
    ///
    /// The factory creates one function for each execution. Its lifecycle
    /// hooks run around count-window processing.
    pub fn aggregate_rich<ACC, OUT, Factory, Function>(&self, factory: Factory) -> DataStream<OUT>
    where
        ACC: Send + 'static,
        OUT: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichAggregateFunction<T, ACC, OUT>,
    {
        let factory = Arc::new(factory);
        self.window_with_operation_factory(
            move || {
                let function: Box<dyn RichAggregateFunction<T, ACC, OUT>> = Box::new(factory());
                Box::new(RichAggregateWindowOperation {
                    function: Mutex::new(function),
                    _input_accumulator: PhantomData,
                    _output: PhantomData,
                })
            },
            StreamNodeKind::WindowAggregate,
        )
    }

    fn window_with_operation_factory<ACC, OUT, Factory>(
        &self,
        operation_factory: Factory,
        node_kind: StreamNodeKind,
    ) -> DataStream<OUT>
    where
        ACC: Send + 'static,
        OUT: Send + Sync + 'static,
        Factory: Fn() -> Box<dyn WindowOperation<T, ACC, OUT>> + Send + Sync + 'static,
    {
        let size = self.size;
        let slide = self.slide;
        let operation_factory = Arc::new(operation_factory);
        let count_window: IncrementalFactoryFn = Arc::new(move || {
            let operation: Arc<dyn WindowOperation<T, ACC, OUT>> = Arc::from(operation_factory());
            let has_lifecycle = operation.has_lifecycle();
            let process_operation = Arc::clone(&operation);
            let open_operation = Arc::clone(&operation);
            let close_operation = Arc::clone(&operation);
            let mut state = HashMap::<(usize, Option<usize>, K), CountWindowState<T>>::new();
            let mut record_index = 0usize;

            let process = move |command: IncrementalCommand<'_>| {
                let mut output = Vec::new();
                if let IncrementalCommand::Event(event) = command {
                    match event {
                        RuntimeEvent::Record(record) => {
                            let keyed = record
                                .value
                                .as_ref()
                                .downcast_ref::<KeyedValue<K, T>>()
                                .ok_or_else(|| BatchError {
                                    record_index: Some(record_index),
                                    message: "runtime value does not match keyed stream type"
                                        .to_owned(),
                                })?;
                            let state_key = (keyed.subtask, keyed.key_group, keyed.key.clone());
                            let window = state.entry(state_key).or_default();
                            window.values.push_back(Arc::clone(&keyed.value));
                            if window.values.len() > size {
                                window.values.pop_front();
                            }
                            window.records_since_fire += 1;

                            if window.records_since_fire == slide {
                                let mut accumulator = None;
                                for value in &window.values {
                                    accumulator =
                                        Some(process_operation.add(accumulator, value).map_err(
                                            |message| BatchError {
                                                record_index: Some(record_index),
                                                message,
                                            },
                                        )?);
                                }
                                let accumulator = accumulator.ok_or_else(|| BatchError {
                                    record_index: Some(record_index),
                                    message: "count window fired without any values".to_owned(),
                                })?;
                                let result = process_operation.get_result(&accumulator).map_err(
                                    |message| BatchError {
                                        record_index: Some(record_index),
                                        message,
                                    },
                                )?;
                                output.push(RuntimeEvent::Record(RuntimeRecord::new(
                                    result,
                                    Some(i64::MAX),
                                )));
                                window.records_since_fire = 0;
                            }
                            record_index += 1;
                        }
                        event => output.push(event.clone()),
                    }
                }

                Ok(IncrementalOutput {
                    output: OperatorOutput::main(output),
                    current_processing_time: i64::MIN,
                    next_processing_time_timer: None,
                })
            };

            if has_lifecycle {
                Box::new(ClosureIncrementalOperator::with_lifecycle(
                    process,
                    move || open_operation.open(),
                    move || close_operation.close(),
                ))
            } else {
                Box::new(ClosureIncrementalOperator::new(process))
            }
        });

        let node_id = {
            let mut graph = self.stream.environment.lock_graph();
            match node_kind {
                StreamNodeKind::WindowReduce => graph.add_window_reduce::<KeyedValue<K, T>, OUT>(
                    self.stream.node_id,
                    type_name::<KeyedValue<K, T>>(),
                    count_window,
                ),
                StreamNodeKind::WindowAggregate => graph
                    .add_window_aggregate::<KeyedValue<K, T>, OUT>(
                        self.stream.node_id,
                        type_name::<KeyedValue<K, T>>(),
                        count_window,
                    ),
                _ => unreachable!("count-window operation must use a window node kind"),
            }
        };
        self.stream.stream_for_node(node_id)
    }
}

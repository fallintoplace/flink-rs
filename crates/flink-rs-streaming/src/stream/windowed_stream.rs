// SPDX-License-Identifier: MIT OR Apache-2.0
//! Separate the windowed aggregation pipeline from core DataStream declarations.

use super::*;

impl<K, T> WindowedStream<K, T, TumblingEventTimeWindows> {
    /// Sets how tumbling event-time windows shift their alignment.
    ///
    /// The default is [`WindowStagger::Aligned`]. Random and natural offsets
    /// are chosen once when the operator receives its first valid record in an
    /// execution and are reused for the rest of that execution.
    pub fn stagger(mut self, stagger: WindowStagger) -> Self {
        self.stagger = stagger;
        self
    }
}

impl<K, T> WindowedStream<K, T, TumblingProcessingTimeWindows> {
    /// Sets how tumbling processing-time windows shift their alignment.
    ///
    /// The default is [`WindowStagger::Aligned`]. Random and natural offsets
    /// are chosen once when the operator receives its first record and are
    /// reused for the rest of that execution.
    pub fn stagger(mut self, stagger: WindowStagger) -> Self {
        self.stagger = stagger;
        self
    }
}

impl<K, T, A> WindowedStream<K, T, A>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    /// Replaces the default trigger for this assigner's time domain.
    ///
    /// Triggers used with session windows must opt into merging and implement
    /// [`WindowTrigger::on_merge`].
    pub fn trigger<G>(mut self, trigger: G) -> Result<Self, WindowConfigurationError>
    where
        G: WindowTrigger<T>,
    {
        if self.assigner.is_merging() && !trigger.can_merge() {
            return Err(WindowConfigurationError::CustomTriggerOnMergingAssigner);
        }
        self.trigger = Arc::new(trigger);
        Ok(self)
    }

    /// Sets how long a window accepts records after its maximum timestamp.
    ///
    /// Durations are converted to whole milliseconds, truncating sub-millisecond
    /// precision. The value affects event-time windows only. Processing-time
    /// windows clean up at their maximum timestamp.
    pub fn allowed_lateness(
        mut self,
        lateness: Duration,
    ) -> Result<Self, WindowConfigurationError> {
        let milliseconds = lateness.as_millis();
        self.allowed_lateness = i64::try_from(milliseconds)
            .map_err(|_| WindowConfigurationError::AllowedLatenessOutOfRange { milliseconds })?;
        Ok(self)
    }

    /// Sends event-time records that are late for every assigned window to `output_tag`.
    pub fn side_output_late_data(mut self, output_tag: &OutputTag<T>) -> Self {
        self.late_output_tag = Some(output_tag.id().to_owned());
        self
    }

    /// Reduces each key and window, emitting results when its
    /// configured trigger fires. Window state is local to one execution.
    pub fn reduce<F>(&self, reducer: F) -> DataStream<T>
    where
        F: Fn(&T, &T) -> T + Send + Sync + 'static,
    {
        self.try_reduce(move |previous, current| Ok::<T, Infallible>(reducer(previous, current)))
    }

    /// Reduces each key and window with a stateful function.
    ///
    /// The factory creates a fresh reducer for every execution. The same
    /// reducer instance handles all windows in that execution, and its
    /// lifecycle hooks run around window processing in bounded and polling
    /// graphs.
    pub fn reduce_rich<Factory, Function>(&self, factory: Factory) -> DataStream<T>
    where
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichReduceFunction<T>,
    {
        self.reduce_with_factory(move || {
            WindowReducer::Rich(Arc::new(Mutex::new(Box::new(factory()))))
        })
    }

    /// Fallibly reduces each key and window.
    ///
    /// With the default zero allowed lateness, event-time records assigned to
    /// windows whose cleanup watermark has passed are dropped. For sliding
    /// event-time windows, a record can still update a later, unexpired
    /// window. Processing-time windows use the processing clock and do not
    /// emit late-record side outputs.
    pub fn try_reduce<F, E>(&self, reducer: F) -> DataStream<T>
    where
        F: Fn(&T, &T) -> Result<T, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let reducer: ReducerFn<T> = Arc::new(move |previous, current| {
            reducer(previous, current).map_err(|error| error.to_string())
        });
        self.reduce_with_factory(move || WindowReducer::Stateless(Arc::clone(&reducer)))
    }

    /// Selects the minimum value for each key and window using `selector`.
    ///
    /// When selector values tie, `first` keeps the earliest input record and
    /// `false` keeps the latest. This tie order is preserved when sessions merge.
    pub fn min_by<F, Order>(&self, selector: F, first: bool) -> DataStream<T>
    where
        Order: Ord + Send + 'static,
        F: Fn(&T) -> Order + Send + Sync + 'static,
    {
        self.extremum_by(
            move |value| Ok::<Order, Infallible>(selector(value)),
            first,
            false,
        )
    }

    /// Selects the maximum value for each key and window using `selector`.
    ///
    /// When selector values tie, `first` keeps the earliest input record and
    /// `false` keeps the latest. This tie order is preserved when sessions merge.
    pub fn max_by<F, Order>(&self, selector: F, first: bool) -> DataStream<T>
    where
        Order: Ord + Send + 'static,
        F: Fn(&T) -> Order + Send + Sync + 'static,
    {
        self.extremum_by(
            move |value| Ok::<Order, Infallible>(selector(value)),
            first,
            true,
        )
    }

    /// Fallibly selects the minimum value for each key and window.
    ///
    /// Selector errors fail the operator and include the input record index.
    /// When selector values tie, `first` keeps the earliest input record and
    /// `false` keeps the latest.
    pub fn try_min_by<F, Order, E>(&self, selector: F, first: bool) -> DataStream<T>
    where
        Order: Ord + Send + 'static,
        E: fmt::Display,
        F: Fn(&T) -> Result<Order, E> + Send + Sync + 'static,
    {
        self.extremum_by(selector, first, false)
    }

    /// Fallibly selects the maximum value for each key and window.
    ///
    /// Selector errors fail the operator and include the input record index.
    /// When selector values tie, `first` keeps the earliest input record and
    /// `false` keeps the latest.
    pub fn try_max_by<F, Order, E>(&self, selector: F, first: bool) -> DataStream<T>
    where
        Order: Ord + Send + 'static,
        E: fmt::Display,
        F: Fn(&T) -> Result<Order, E> + Send + Sync + 'static,
    {
        self.extremum_by(selector, first, true)
    }

    /// Aggregates each key and window with a separate accumulator and result
    /// type.
    ///
    /// The accumulator is created for the first record in each window. The
    /// result is emitted when the configured trigger fires. Merging assigners,
    /// such as event-time sessions, combine accumulators with merge.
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

    /// Fallibly aggregates each key and window with a separate accumulator and
    /// result type.
    ///
    /// Callback errors are reported as operator failures. Record callbacks
    /// include the input record index; timer callbacks do not.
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

    /// Aggregates each key and window with a mutable function per execution.
    ///
    /// The factory creates one function for each execution. Lifecycle hooks
    /// run in bounded and polling graphs, and callback errors identify their
    /// input record when they occur during record processing.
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

    fn reduce_with_factory<Factory>(&self, reducer_factory: Factory) -> DataStream<T>
    where
        Factory: Fn() -> WindowReducer<T> + Send + Sync + 'static,
    {
        self.window_with_operation_factory(
            move || {
                Box::new(ReduceWindowOperation {
                    reducer: reducer_factory(),
                })
            },
            StreamNodeKind::WindowReduce,
        )
    }

    fn extremum_by<F, Order, E>(&self, selector: F, first: bool, maximum: bool) -> DataStream<T>
    where
        Order: Ord + Send + 'static,
        E: fmt::Display,
        F: Fn(&T) -> Result<Order, E> + Send + Sync + 'static,
    {
        let selector: WindowExtremumSelector<T, Order> =
            Arc::new(move |value: &T| selector(value).map_err(|error| error.to_string()));
        self.window_with_operation_factory(
            move || {
                Box::new(WindowExtremumOperation::<T, Order> {
                    selector: Arc::clone(&selector),
                    sequence: AtomicUsize::new(0),
                    first,
                    maximum,
                })
            },
            StreamNodeKind::WindowReduce,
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
        let assigner = Arc::clone(&self.assigner);
        let trigger = Arc::clone(&self.trigger);
        let stagger = self.stagger;
        let processing_time = Arc::clone(&self.stream.environment.processing_time);
        let time_domain = self.assigner.time_domain();
        let requires_processing_time_updates = trigger.requires_processing_time_updates()
            || time_domain == WindowTimeDomain::ProcessingTime
            || stagger != WindowStagger::Aligned;
        let allowed_lateness = self.allowed_lateness;
        let late_output_tag = self.late_output_tag.clone();
        let operation_factory = Arc::new(operation_factory);
        let window_reduce: IncrementalFactoryFn = Arc::new(move || {
            let assigner = Arc::clone(&assigner);
            let trigger = Arc::clone(&trigger);
            let processing_time = Arc::clone(&processing_time);
            let operation: Arc<dyn WindowOperation<T, ACC, OUT>> = Arc::from(operation_factory());
            let has_lifecycle = operation.has_lifecycle();
            let process_operation = Arc::clone(&operation);
            let open_operation = Arc::clone(&operation);
            let close_operation = Arc::clone(&operation);
            let late_output_tag = late_output_tag.clone();
            let merging_assigner = assigner.is_merging();
            let mut state =
                HashMap::<((usize, Option<usize>, K), TimeWindow), WindowAccumulator<ACC>>::new();
            let mut windows_by_key =
                HashMap::<(usize, Option<usize>, K), HashSet<TimeWindow>>::new();
            let mut output = Vec::new();
            let mut late_output = Vec::new();
            let mut late_records_dropped = 0usize;
            let mut current_watermark = i64::MIN;
            let mut current_processing_time = i64::MIN;
            let mut processing_time_timer_index = ProcessingTimeTimerIndex::default();
            let mut insertion_order = 0usize;
            let mut record_index = 0usize;
            let mut stagger_context = None::<(i64, u64)>;

            let process = move |command: IncrementalCommand<'_>| {
                match command {
                    IncrementalCommand::Event(event) => {
                        if requires_processing_time_updates {
                            current_processing_time =
                                current_processing_time.max(processing_time());
                            let mut timer_context = WindowTimerContext {
                                trigger: trigger.as_ref(),
                                operation: process_operation.as_ref(),
                                current_watermark,
                                current_processing_time,
                                processing_time_timer_index: &mut processing_time_timer_index,
                            };
                            fire_due_processing_time_timers_with_index(
                                &mut state,
                                Some(&mut windows_by_key),
                                &mut timer_context,
                                &mut output,
                            )?;
                        }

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
                                let (stagger_processing_time, random_sample) = if stagger
                                    != WindowStagger::Aligned
                                    && (time_domain == WindowTimeDomain::ProcessingTime
                                        || matches!(record.timestamp, Some(timestamp) if timestamp != i64::MIN))
                                {
                                    *stagger_context.get_or_insert_with(|| {
                                        (current_processing_time, random_stagger_sample())
                                    })
                                } else {
                                    (current_processing_time, 0)
                                };
                                let windows = match assigner.assign_single_window_at(
                                    keyed.value.as_ref(),
                                    record.timestamp,
                                    current_processing_time,
                                    stagger_processing_time,
                                    stagger,
                                    random_sample,
                                ) {
                                    Some(Ok(window)) => AssignedWindowIter::Single(Some(window)),
                                    Some(Err(error)) => {
                                        return Err(BatchError {
                                            record_index: Some(record_index),
                                            message: error.to_string(),
                                        });
                                    }
                                    None => {
                                        let windows = assigner
                                            .assign_windows_at(
                                                keyed.value.as_ref(),
                                                record.timestamp,
                                                current_processing_time,
                                                stagger_processing_time,
                                                stagger,
                                                random_sample,
                                            )
                                            .map_err(|error| BatchError {
                                                record_index: Some(record_index),
                                                message: error.to_string(),
                                            })?;
                                        AssignedWindowIter::Many(windows.into_iter())
                                    }
                                };
                                let keyed_key = (keyed.subtask, keyed.key_group, keyed.key.clone());
                                let mut is_skipped_element = true;
                                for window in windows {
                                    if !merging_assigner {
                                        let cleanup_time = window_cleanup_time(
                                            window,
                                            allowed_lateness,
                                            time_domain,
                                        );
                                        // Processing-time records can arrive at max_timestamp;
                                        // add them before the due timer fires and cleans up.
                                        if time_domain == WindowTimeDomain::EventTime
                                            && cleanup_time <= current_watermark
                                        {
                                            continue;
                                        }
                                        is_skipped_element = false;

                                        let key = (keyed_key.clone(), window);
                                        let accumulator = match state.entry(key) {
                                            std::collections::hash_map::Entry::Occupied(entry) => {
                                                entry.into_mut()
                                            }
                                            std::collections::hash_map::Entry::Vacant(entry) => {
                                                let insertion_order_for_window = insertion_order;
                                                insertion_order = insertion_order
                                                    .checked_add(1)
                                                    .ok_or_else(|| BatchError {
                                                        record_index: Some(record_index),
                                                        message:
                                                            "window insertion order overflowed"
                                                                .to_owned(),
                                                    })?;
                                                entry.insert(WindowAccumulator {
                                                    value: None,
                                                    insertion_order: insertion_order_for_window,
                                                    trigger_state: WindowTriggerState::default(),
                                                    processing_time_cleanup_timer: None,
                                                })
                                            }
                                        };
                                        accumulator.value = Some(
                                            process_operation
                                                .add(accumulator.value.take(), &keyed.value)
                                                .map_err(|message| BatchError {
                                                    record_index: Some(record_index),
                                                    message,
                                                })?,
                                        );
                                        if time_domain == WindowTimeDomain::ProcessingTime
                                            && accumulator.processing_time_cleanup_timer.is_none()
                                        {
                                            let cleanup_time = window_cleanup_time(
                                                window,
                                                allowed_lateness,
                                                time_domain,
                                            );
                                            if cleanup_time != i64::MAX {
                                                accumulator.processing_time_cleanup_timer =
                                                    Some(cleanup_time);
                                                processing_time_timer_index.register(cleanup_time);
                                            }
                                        }
                                        let result = {
                                            let mut context = TriggerContext {
                                                window,
                                                current_watermark,
                                                current_processing_time,
                                                state: &mut accumulator.trigger_state,
                                                merge_states: None,
                                                processing_time_timer_index:
                                                    &mut processing_time_timer_index,
                                            };
                                            trigger
                                                .on_element(
                                                    keyed.value.as_ref(),
                                                    record.timestamp,
                                                    window,
                                                    &mut context,
                                                )
                                                .map_err(|message| BatchError {
                                                    record_index: Some(record_index),
                                                    message,
                                                })?
                                        };
                                        apply_trigger_result(
                                            accumulator,
                                            result,
                                            window,
                                            process_operation.as_ref(),
                                            Some(record_index),
                                            &mut output,
                                        )?;
                                        continue;
                                    }

                                    let mut merged_windows = Vec::new();
                                    let mut merged_window = window;
                                    if merging_assigner {
                                        loop {
                                            let mut existing_windows: Vec<TimeWindow> =
                                                windows_by_key
                                                    .get(&keyed_key)
                                                    .map(|windows| {
                                                        windows
                                                            .iter()
                                                            .copied()
                                                            .filter(|window| {
                                                                !merged_windows.contains(window)
                                                            })
                                                            .collect()
                                                    })
                                                    .unwrap_or_default();
                                            existing_windows.sort_by_key(|window| {
                                                (window.start(), window.end())
                                            });

                                            let mut did_merge = false;
                                            for existing_window in existing_windows {
                                                if let Some(result) = assigner
                                                    .merge_window(merged_window, existing_window)
                                                {
                                                    merged_window = result;
                                                    merged_windows.push(existing_window);
                                                    did_merge = true;
                                                } else if existing_window == merged_window {
                                                    // Equal bounds share one state namespace even
                                                    // when the custom policy excludes equality.
                                                    merged_windows.push(existing_window);
                                                    did_merge = true;
                                                }
                                            }
                                            if !did_merge {
                                                break;
                                            }
                                        }
                                        merged_windows
                                            .sort_by_key(|window| (window.start(), window.end()));
                                    } else if state.contains_key(&(keyed_key.clone(), window)) {
                                        merged_windows.push(window);
                                    }
                                    let preserves_existing_window =
                                        merged_windows.as_slice() == [merged_window];

                                    let current_time = match time_domain {
                                        WindowTimeDomain::EventTime => current_watermark,
                                        WindowTimeDomain::ProcessingTime => current_processing_time,
                                    };
                                    let cleanup_time = window_cleanup_time(
                                        merged_window,
                                        allowed_lateness,
                                        time_domain,
                                    );
                                    if cleanup_time <= current_time {
                                        if !merged_windows.is_empty()
                                            && !preserves_existing_window
                                            && (time_domain == WindowTimeDomain::ProcessingTime
                                                || window_cleanup_time(
                                                    window,
                                                    allowed_lateness,
                                                    time_domain,
                                                ) > current_time)
                                        {
                                            let message = match time_domain {
                                                WindowTimeDomain::EventTime => format!(
                                                    "merged event-time window {merged_window:?} has cleanup time {cleanup_time}, which is not after current watermark {current_time}"
                                                ),
                                                WindowTimeDomain::ProcessingTime => format!(
                                                    "merged processing-time window {merged_window:?} has cleanup time {cleanup_time}, which is not after current processing time {current_time}"
                                                ),
                                            };
                                            return Err(BatchError {
                                                record_index: Some(record_index),
                                                message,
                                            });
                                        }

                                        if time_domain == WindowTimeDomain::EventTime {
                                            // Late elements leave existing sessions intact.
                                            continue;
                                        }
                                    }
                                    is_skipped_element = false;

                                    let mut value = None::<ACC>;
                                    let mut trigger_state = WindowTriggerState::default();
                                    let mut merged_trigger_states = Vec::new();
                                    let mut window_insertion_order = None::<usize>;
                                    let mut processing_time_cleanup_timer = None;
                                    for merged_window in merged_windows {
                                        let state_key = (keyed_key.clone(), merged_window);
                                        let Some(mut accumulator) = state.remove(&state_key) else {
                                            if merging_assigner {
                                                remove_window_from_index(
                                                    &mut windows_by_key,
                                                    &keyed_key,
                                                    merged_window,
                                                );
                                            }
                                            continue;
                                        };
                                        if merging_assigner {
                                            remove_window_from_index(
                                                &mut windows_by_key,
                                                &keyed_key,
                                                merged_window,
                                            );
                                        }
                                        window_insertion_order = Some(
                                            window_insertion_order
                                                .map_or(accumulator.insertion_order, |order| {
                                                    order.min(accumulator.insertion_order)
                                                }),
                                        );
                                        if merging_assigner && !preserves_existing_window {
                                            if let Some(timestamp) =
                                                accumulator.processing_time_cleanup_timer
                                            {
                                                processing_time_timer_index.delete(timestamp);
                                            }
                                            merged_trigger_states.push((
                                                merged_window,
                                                std::mem::take(&mut accumulator.trigger_state),
                                            ));
                                        } else {
                                            trigger_state =
                                                std::mem::take(&mut accumulator.trigger_state);
                                            processing_time_cleanup_timer =
                                                accumulator.processing_time_cleanup_timer;
                                        }
                                        let Some(accumulator_value) = accumulator.value else {
                                            continue;
                                        };
                                        value = Some(match value {
                                            Some(previous) => process_operation
                                                .merge(previous, accumulator_value)
                                                .map_err(|message| BatchError {
                                                    record_index: Some(record_index),
                                                    message,
                                                })?,
                                            None => accumulator_value,
                                        });
                                    }
                                    if !merged_trigger_states.is_empty() {
                                        trigger_state = merge_trigger_states(
                                            trigger.as_ref(),
                                            merged_window,
                                            &mut merged_trigger_states,
                                            current_watermark,
                                            current_processing_time,
                                            &mut processing_time_timer_index,
                                            record_index,
                                        )?;
                                    }

                                    let value = process_operation
                                        .add(value, &keyed.value)
                                        .map_err(|message| BatchError {
                                            record_index: Some(record_index),
                                            message,
                                        })?;
                                    let insertion_order = match window_insertion_order {
                                        Some(order) => order,
                                        None => {
                                            let order = insertion_order;
                                            insertion_order = insertion_order
                                                .checked_add(1)
                                                .ok_or_else(|| BatchError {
                                                    record_index: Some(record_index),
                                                    message: "window insertion order overflowed"
                                                        .to_owned(),
                                                })?;
                                            order
                                        }
                                    };
                                    let key = (keyed_key.clone(), merged_window);
                                    state.insert(
                                        key.clone(),
                                        WindowAccumulator {
                                            value: Some(value),
                                            insertion_order,
                                            trigger_state,
                                            processing_time_cleanup_timer,
                                        },
                                    );
                                    if merging_assigner {
                                        windows_by_key
                                            .entry(keyed_key.clone())
                                            .or_default()
                                            .insert(merged_window);
                                    }
                                    if time_domain == WindowTimeDomain::ProcessingTime
                                        && processing_time_cleanup_timer.is_none()
                                    {
                                        let cleanup_time = window_cleanup_time(
                                            merged_window,
                                            allowed_lateness,
                                            time_domain,
                                        );
                                        if cleanup_time != i64::MAX {
                                            if let Some(accumulator) = state.get_mut(&key) {
                                                accumulator.processing_time_cleanup_timer =
                                                    Some(cleanup_time);
                                            }
                                            processing_time_timer_index.register(cleanup_time);
                                        }
                                    }
                                    let result = {
                                        let Some(accumulator) = state.get_mut(&key) else {
                                            continue;
                                        };
                                        let mut context = TriggerContext {
                                            window: merged_window,
                                            current_watermark,
                                            current_processing_time,
                                            state: &mut accumulator.trigger_state,
                                            merge_states: None,
                                            processing_time_timer_index:
                                                &mut processing_time_timer_index,
                                        };
                                        trigger
                                            .on_element(
                                                keyed.value.as_ref(),
                                                record.timestamp,
                                                merged_window,
                                                &mut context,
                                            )
                                            .map_err(|message| BatchError {
                                                record_index: Some(record_index),
                                                message,
                                            })?
                                    };
                                    if let Some(accumulator) = state.get_mut(&key) {
                                        apply_trigger_result(
                                            accumulator,
                                            result,
                                            merged_window,
                                            process_operation.as_ref(),
                                            Some(record_index),
                                            &mut output,
                                        )?;
                                    }
                                }
                                if time_domain == WindowTimeDomain::EventTime && is_skipped_element
                                {
                                    if let Some(timestamp) = record.timestamp {
                                        if timestamp.saturating_add(allowed_lateness)
                                            <= current_watermark
                                        {
                                            if late_output_tag.is_some() {
                                                late_output.push(RuntimeEvent::Record(
                                                    RuntimeRecord::new(
                                                        Arc::clone(&keyed.value) as SharedValue,
                                                        record.timestamp,
                                                    ),
                                                ));
                                            } else {
                                                late_records_dropped =
                                                    late_records_dropped.saturating_add(1);
                                            }
                                        }
                                    }
                                }
                                record_index += 1;
                            }
                            RuntimeEvent::Watermark(watermark) => {
                                let timestamp = watermark.timestamp();
                                if timestamp >= current_watermark {
                                    let advanced = timestamp > current_watermark;
                                    if advanced {
                                        current_watermark = timestamp;
                                    }
                                    {
                                        let mut timer_context = WindowTimerContext {
                                            trigger: trigger.as_ref(),
                                            operation: process_operation.as_ref(),
                                            current_watermark,
                                            current_processing_time,
                                            processing_time_timer_index:
                                                &mut processing_time_timer_index,
                                        };
                                        fire_due_window_timers_with_index(
                                            &mut state,
                                            Some(&mut windows_by_key),
                                            &mut timer_context,
                                            WindowCleanupConfig {
                                                allowed_lateness,
                                                time_domain,
                                            },
                                            &mut output,
                                        )?;
                                    }

                                    if advanced {
                                        output.push(event.clone());
                                        late_output.push(event.clone());
                                    }
                                }
                            }
                            RuntimeEvent::LatencyMarker(_)
                            | RuntimeEvent::RecordAttributes(_)
                            | RuntimeEvent::WatermarkStatus(_) => {
                                output.push(event.clone());
                                late_output.push(event.clone());
                            }
                        }

                        if requires_processing_time_updates {
                            current_processing_time =
                                current_processing_time.max(processing_time());
                            let mut timer_context = WindowTimerContext {
                                trigger: trigger.as_ref(),
                                operation: process_operation.as_ref(),
                                current_watermark,
                                current_processing_time,
                                processing_time_timer_index: &mut processing_time_timer_index,
                            };
                            fire_due_processing_time_timers_with_index(
                                &mut state,
                                Some(&mut windows_by_key),
                                &mut timer_context,
                                &mut output,
                            )?;
                        }
                    }
                    IncrementalCommand::ProcessingTime | IncrementalCommand::Finish => {
                        current_processing_time = current_processing_time.max(processing_time());
                        {
                            let mut timer_context = WindowTimerContext {
                                trigger: trigger.as_ref(),
                                operation: process_operation.as_ref(),
                                current_watermark,
                                current_processing_time,
                                processing_time_timer_index: &mut processing_time_timer_index,
                            };
                            fire_due_processing_time_timers_with_index(
                                &mut state,
                                Some(&mut windows_by_key),
                                &mut timer_context,
                                &mut output,
                            )?;
                        }
                    }
                }

                let mut side_outputs = HashMap::new();
                if let Some(tag_id) = &late_output_tag {
                    side_outputs.insert(tag_id.clone(), std::mem::take(&mut late_output));
                }
                Ok(IncrementalOutput {
                    output: OperatorOutput {
                        main: std::mem::take(&mut output),
                        side_outputs,
                        late_records_dropped: std::mem::take(&mut late_records_dropped),
                    },
                    current_processing_time,
                    next_processing_time_timer: processing_time_timer_index.next_timestamp(),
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
                    window_reduce,
                ),
                StreamNodeKind::WindowAggregate => graph
                    .add_window_aggregate::<KeyedValue<K, T>, OUT>(
                        self.stream.node_id,
                        type_name::<KeyedValue<K, T>>(),
                        window_reduce,
                    ),
                _ => unreachable!("window operation must use a window node kind"),
            }
        };
        self.stream.stream_for_node(node_id)
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Windowed stream operators and assignment-specific helpers.

use super::*;

fn new_window_accumulator<K, W, A>(
    retired: &mut HashMap<(K, W), WindowAccumulator<A>, ahash::RandomState>,
    key: &(K, W),
    insertion_order: &mut usize,
    record_index: usize,
) -> Result<WindowAccumulator<A>, BatchError>
where
    K: Eq + Hash,
    W: Window,
{
    if !retired.is_empty() {
        if let Some(accumulator) = retired.remove(key) {
            return Ok(accumulator);
        }
    }

    let insertion_order_for_window = *insertion_order;
    *insertion_order = (*insertion_order)
        .checked_add(1)
        .ok_or_else(|| BatchError {
            record_index: Some(record_index),
            message: "window insertion order overflowed".to_owned(),
        })?;
    Ok(WindowAccumulator {
        value: None,
        insertion_order: insertion_order_for_window,
        trigger_state: WindowTriggerState::default(),
    })
}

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

impl<K, T, A, W: Window> WindowedStream<K, T, A, W>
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
        G: WindowTrigger<T, W>,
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
    /// windows clean up at their maximum timestamp. Global windows retain
    /// their contents regardless of this value.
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

    /// Processes all records in each keyed window when its trigger fires.
    ///
    /// The callback receives the key, window context, and borrowed records in
    /// input order. It can return zero or more output values. Each output is
    /// timestamped with the window's maximum timestamp. Window processing
    /// buffers every record until a trigger fires.
    pub fn process<OUT, F>(&self, function: F) -> DataStream<OUT>
    where
        OUT: Send + Sync + 'static,
        F: for<'a> Fn(&K, WindowProcessContext<'a, W>, WindowContents<'a, T>) -> Vec<OUT>
            + Send
            + Sync
            + 'static,
    {
        let function: Arc<ProcessWindowFn<K, T, W, OUT>> =
            Arc::new(move |key, context, contents| Ok(function(key, context, contents)));
        self.process_with_function(function)
    }

    /// Fallibly processes all records in each keyed window when its trigger fires.
    ///
    /// Callback errors fail the operator. Errors from a trigger firing on an
    /// input record include that input's record index; timer callback errors do
    /// not. Each output is timestamped with the window's maximum timestamp.
    pub fn try_process<OUT, F, E>(&self, function: F) -> DataStream<OUT>
    where
        OUT: Send + Sync + 'static,
        E: fmt::Display,
        F: for<'a> Fn(
                &K,
                WindowProcessContext<'a, W>,
                WindowContents<'a, T>,
            ) -> Result<Vec<OUT>, E>
            + Send
            + Sync
            + 'static,
    {
        let function: Arc<ProcessWindowFn<K, T, W, OUT>> =
            Arc::new(move |key, context, contents| {
                function(key, context, contents).map_err(|error| error.to_string())
            });
        self.process_with_function(function)
    }

    /// Processes each keyed window with a mutable function created per execution.
    ///
    /// The same function instance handles all windows in one execution. Its
    /// `open` and `close` hooks run around processing in bounded and polling
    /// graphs. Callback errors fail the operator; timer callback errors do not
    /// have an input record index.
    pub fn process_rich<OUT, Factory, Function>(&self, factory: Factory) -> DataStream<OUT>
    where
        OUT: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichWindowProcessFunction<K, T, W, OUT>,
    {
        let factory = Arc::new(factory);
        self.window_with_operation_factory(
            move || {
                Box::new(ProcessWindowOperation {
                    function: ProcessWindowFunction::Rich(Mutex::new(Box::new(factory()))),
                    sequence: AtomicUsize::new(0),
                    side_outputs: Mutex::new(HashMap::new()),
                })
            },
            StreamNodeKind::WindowProcess,
        )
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

    fn process_with_function<OUT>(
        &self,
        function: Arc<ProcessWindowFn<K, T, W, OUT>>,
    ) -> DataStream<OUT>
    where
        OUT: Send + Sync + 'static,
    {
        self.window_with_operation_factory(
            move || {
                Box::new(ProcessWindowOperation {
                    function: ProcessWindowFunction::Stateless(Arc::clone(&function)),
                    sequence: AtomicUsize::new(0),
                    side_outputs: Mutex::new(HashMap::new()),
                })
            },
            StreamNodeKind::WindowProcess,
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
        Factory: Fn() -> Box<dyn WindowOperation<K, T, W, ACC, OUT>> + Send + Sync + 'static,
    {
        let assigner = Arc::clone(&self.assigner);
        let trigger = Arc::clone(&self.trigger);
        let stagger = self.stagger;
        let processing_time = Arc::clone(&self.stream.environment.processing_time);
        let time_domain = self.assigner.time_domain();
        let trigger_requires_processing_time_updates = trigger.requires_processing_time_updates()
            || time_domain == WindowTimeDomain::ProcessingTime
            || stagger != WindowStagger::Aligned;
        let allowed_lateness = self.allowed_lateness;
        let late_output_tag = self.late_output_tag.clone();
        let operation_factory = Arc::new(operation_factory);
        let window_reduce: IncrementalFactoryFn = Arc::new(move || {
            let assigner = Arc::clone(&assigner);
            let trigger = Arc::clone(&trigger);
            let processing_time = Arc::clone(&processing_time);
            let operation: Arc<dyn WindowOperation<K, T, W, ACC, OUT>> =
                Arc::from(operation_factory());
            let requires_processing_time_updates = trigger_requires_processing_time_updates
                || operation.needs_processing_time_context();
            let has_lifecycle = operation.has_lifecycle();
            let process_operation = Arc::clone(&operation);
            let open_operation = Arc::clone(&operation);
            let close_operation = Arc::clone(&operation);
            let late_output_tag = late_output_tag.clone();
            let merging_assigner = assigner.is_merging();
            let mut state = WindowNamespaces::<(usize, Option<usize>, K), W, ACC>::with_fast_active(
                !merging_assigner && assigner.assigns_multiple_windows(),
            );
            let mut windows_by_key = WindowsByKey::<(usize, Option<usize>, K), W>::with_hasher(
                ahash::RandomState::new(),
            );
            let mut output = Vec::new();
            let mut late_output = Vec::new();
            let mut late_records_dropped = 0usize;
            let mut current_watermark = i64::MIN;
            let mut current_processing_time = i64::MIN;
            let mut processing_time_timer_index = ProcessingTimeTimerIndex::default();
            let mut insertion_order = 0usize;
            let mut record_index = 0usize;
            let mut stagger_context = None::<(i64, u64)>;
            let mut assigned_windows = Vec::<W>::new();

            let process = move |command: IncrementalCommand<'_>| {
                match command {
                    IncrementalCommand::Event(event) => {
                        if requires_processing_time_updates {
                            current_processing_time =
                                current_processing_time.max(processing_time());
                            let mut timer_context = WindowTimerContext {
                                is_merging: merging_assigner,
                                time_domain,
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
                                        assigner
                                            .assign_windows_into_at(
                                                keyed.value.as_ref(),
                                                record.timestamp,
                                                current_processing_time,
                                                stagger_processing_time,
                                                stagger,
                                                random_sample,
                                                &mut assigned_windows,
                                            )
                                            .map_err(|error| BatchError {
                                                record_index: Some(record_index),
                                                message: error.to_string(),
                                            })?;
                                        AssignedWindowIter::Many(assigned_windows.drain(..))
                                    }
                                };
                                let mut is_skipped_element = true;
                                for window in windows {
                                    if !merging_assigner {
                                        let cleanup_time = window_cleanup_time(
                                            &window,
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

                                        let accumulator = if let Some(active) =
                                            state.fast_active.as_mut()
                                        {
                                            // Hash the borrowed tuple so occupied windows do not
                                            // clone their key; misses use the same nested tuple.
                                            let hash = active.hasher().hash_one((
                                                (&keyed.subtask, &keyed.key_group, &keyed.key),
                                                &window,
                                            ));
                                            match active.raw_entry_mut().from_hash(
                                                hash,
                                                |(
                                                    (active_subtask, active_key_group, active_key),
                                                    active_window,
                                                )| {
                                                    active_subtask == &keyed.subtask
                                                        && active_key_group == &keyed.key_group
                                                        && active_key == &keyed.key
                                                        && active_window == &window
                                                },
                                            ) {
                                                hashbrown::hash_map::RawEntryMut::Occupied(
                                                    entry,
                                                ) => entry.into_mut(),
                                                hashbrown::hash_map::RawEntryMut::Vacant(entry) => {
                                                    let key = (
                                                        (
                                                            keyed.subtask,
                                                            keyed.key_group,
                                                            keyed.key.clone(),
                                                        ),
                                                        window.clone(),
                                                    );
                                                    let accumulator = new_window_accumulator(
                                                        &mut state.retired,
                                                        &key,
                                                        &mut insertion_order,
                                                        record_index,
                                                    )?;
                                                    entry
                                                        .insert_hashed_nocheck(
                                                            hash,
                                                            key,
                                                            accumulator,
                                                        )
                                                        .1
                                                }
                                            }
                                        } else {
                                            let key = (
                                                (keyed.subtask, keyed.key_group, keyed.key.clone()),
                                                window.clone(),
                                            );
                                            match state.active.entry(key) {
                                                std::collections::hash_map::Entry::Occupied(
                                                    entry,
                                                ) => entry.into_mut(),
                                                std::collections::hash_map::Entry::Vacant(
                                                    entry,
                                                ) => {
                                                    let accumulator = new_window_accumulator(
                                                        &mut state.retired,
                                                        entry.key(),
                                                        &mut insertion_order,
                                                        record_index,
                                                    )?;
                                                    entry.insert(accumulator)
                                                }
                                            }
                                        };
                                        accumulator.value = Some(
                                            process_operation
                                                .add(
                                                    accumulator.value.take(),
                                                    &keyed.key,
                                                    &keyed.value,
                                                )
                                                .map_err(|message| BatchError {
                                                    record_index: Some(record_index),
                                                    message,
                                                })?,
                                        );

                                        let result = {
                                            let mut context = TriggerContext {
                                                window: &window,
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
                                                    window.clone(),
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
                                            WindowProcessContext {
                                                window: &window,
                                                current_watermark,
                                                current_processing_time,
                                                side_outputs: None,
                                            },
                                            process_operation.as_ref(),
                                            Some(record_index),
                                            &mut output,
                                        )?;
                                        register_window_cleanup_timer(
                                            &mut accumulator.trigger_state,
                                            &window,
                                            WindowCleanupConfig {
                                                allowed_lateness,
                                                time_domain,
                                            },
                                            &mut processing_time_timer_index,
                                        );
                                        continue;
                                    }

                                    let keyed_key =
                                        (keyed.subtask, keyed.key_group, keyed.key.clone());
                                    let mut merged_windows = Vec::new();
                                    let mut merged_window = window.clone();
                                    if merging_assigner {
                                        loop {
                                            let mut existing_windows: Vec<W> = windows_by_key
                                                .get(&keyed_key)
                                                .map(|windows| {
                                                    windows
                                                        .iter()
                                                        .filter(|window| {
                                                            !merged_windows.contains(*window)
                                                        })
                                                        .cloned()
                                                        .collect()
                                                })
                                                .unwrap_or_default();
                                            existing_windows.sort();

                                            let mut did_merge = false;
                                            for existing_window in existing_windows {
                                                if let Some(result) = assigner.merge_window(
                                                    merged_window.clone(),
                                                    existing_window.clone(),
                                                ) {
                                                    merged_window = result;
                                                    merged_windows.push(existing_window);
                                                    did_merge = true;
                                                } else if existing_window == merged_window {
                                                    // Equal identities share one state namespace even
                                                    // when the custom policy excludes equality.
                                                    merged_windows.push(existing_window);
                                                    did_merge = true;
                                                }
                                            }
                                            if !did_merge {
                                                break;
                                            }
                                        }
                                        merged_windows.sort();
                                    } else if state
                                        .active
                                        .contains_key(&(keyed_key.clone(), window.clone()))
                                    {
                                        merged_windows.push(window.clone());
                                    }
                                    let preserves_existing_window = merged_windows.len() == 1
                                        && merged_windows[0] == merged_window;

                                    let current_time = match time_domain {
                                        WindowTimeDomain::EventTime => current_watermark,
                                        WindowTimeDomain::ProcessingTime => current_processing_time,
                                        WindowTimeDomain::Global => i64::MIN,
                                    };
                                    let cleanup_time = window_cleanup_time(
                                        &merged_window,
                                        allowed_lateness,
                                        time_domain,
                                    );
                                    if cleanup_time <= current_time {
                                        if !merged_windows.is_empty()
                                            && !preserves_existing_window
                                            && (time_domain == WindowTimeDomain::ProcessingTime
                                                || window_cleanup_time(
                                                    &window,
                                                    allowed_lateness,
                                                    time_domain,
                                                ) > current_time)
                                        {
                                            let message = match time_domain {
                                                WindowTimeDomain::Global => {
                                                    unreachable!("global windows do not expire")
                                                }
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
                                    // A target namespace can already exist even after its pane
                                    // was retired. Keep its trigger state separate from the
                                    // source namespaces that on_merge consumes and clears.
                                    let target_key = (keyed_key.clone(), merged_window.clone());
                                    let active_target = merged_windows.contains(&merged_window);
                                    let retired_target = if state.retired.is_empty() {
                                        None
                                    } else {
                                        state.retired.remove(&target_key)
                                    };
                                    let (mut trigger_state, mut window_insertion_order) =
                                        match retired_target {
                                            Some(accumulator) => (
                                                accumulator.trigger_state,
                                                Some(accumulator.insertion_order),
                                            ),
                                            // The merge index already identifies active source
                                            // namespaces. A new target needs no map lookup.
                                            None if active_target => match state
                                                .active
                                                .get_mut(&target_key)
                                            {
                                                Some(accumulator) => (
                                                    std::mem::take(&mut accumulator.trigger_state),
                                                    Some(accumulator.insertion_order),
                                                ),
                                                None => (WindowTriggerState::default(), None),
                                            },
                                            None => (WindowTriggerState::default(), None),
                                        };
                                    let clear_target = !preserves_existing_window && active_target;
                                    let mut merged_trigger_states = Vec::new();
                                    for source_window in merged_windows {
                                        let state_key = (keyed_key.clone(), source_window.clone());
                                        let Some(mut accumulator) = state.active.remove(&state_key)
                                        else {
                                            if merging_assigner {
                                                remove_window_from_index(
                                                    &mut windows_by_key,
                                                    &keyed_key,
                                                    &source_window,
                                                );
                                            }
                                            continue;
                                        };
                                        if merging_assigner {
                                            remove_window_from_index(
                                                &mut windows_by_key,
                                                &keyed_key,
                                                &source_window,
                                            );
                                        }
                                        window_insertion_order = Some(
                                            window_insertion_order
                                                .map_or(accumulator.insertion_order, |order| {
                                                    order.min(accumulator.insertion_order)
                                                }),
                                        );
                                        if merging_assigner && source_window != merged_window {
                                            merged_trigger_states.push((
                                                source_window,
                                                std::mem::take(&mut accumulator.trigger_state),
                                                accumulator.insertion_order,
                                            ));
                                        } else if !merging_assigner {
                                            trigger_state =
                                                std::mem::take(&mut accumulator.trigger_state);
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
                                            &merged_window,
                                            trigger_state,
                                            &mut merged_trigger_states,
                                            &mut WindowMergeContext {
                                                current_watermark,
                                                current_processing_time,
                                                processing_time_timer_index:
                                                    &mut processing_time_timer_index,
                                                record_index,
                                                clear_target,
                                                cleanup: WindowCleanupConfig {
                                                    allowed_lateness,
                                                    time_domain,
                                                },
                                            },
                                        )?;
                                    }
                                    for (source_window, trigger_state, insertion_order) in
                                        merged_trigger_states
                                    {
                                        let retired = WindowAccumulator {
                                            value: None,
                                            insertion_order,
                                            trigger_state,
                                        };
                                        if !retired.is_empty() {
                                            state.retired.insert(
                                                (keyed_key.clone(), source_window),
                                                retired,
                                            );
                                        }
                                    }

                                    let value = process_operation
                                        .add(value, &keyed.key, &keyed.value)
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
                                    let key = (keyed_key.clone(), merged_window.clone());
                                    state.active.insert(
                                        key.clone(),
                                        WindowAccumulator {
                                            value: Some(value),
                                            insertion_order,
                                            trigger_state,
                                        },
                                    );
                                    if merging_assigner {
                                        windows_by_key
                                            .entry(keyed_key.clone())
                                            .or_default()
                                            .insert(merged_window.clone());
                                    }

                                    let result = {
                                        let Some(accumulator) = state.active.get_mut(&key) else {
                                            continue;
                                        };
                                        let mut context = TriggerContext {
                                            window: &merged_window,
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
                                                merged_window.clone(),
                                                &mut context,
                                            )
                                            .map_err(|message| BatchError {
                                                record_index: Some(record_index),
                                                message,
                                            })?
                                    };
                                    if let Some(accumulator) = state.active.get_mut(&key) {
                                        apply_trigger_result(
                                            accumulator,
                                            result,
                                            WindowProcessContext {
                                                window: &merged_window,
                                                current_watermark,
                                                current_processing_time,
                                                side_outputs: None,
                                            },
                                            process_operation.as_ref(),
                                            Some(record_index),
                                            &mut output,
                                        )?;
                                        register_window_cleanup_timer(
                                            &mut accumulator.trigger_state,
                                            &merged_window,
                                            WindowCleanupConfig {
                                                allowed_lateness,
                                                time_domain,
                                            },
                                            &mut processing_time_timer_index,
                                        );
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
                                            is_merging: merging_assigner,
                                            time_domain,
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
                                    }
                                }
                            }
                            RuntimeEvent::LatencyMarker(_)
                            | RuntimeEvent::RecordAttributes(_)
                            | RuntimeEvent::WatermarkStatus(_) => {
                                output.push(event.clone());
                            }
                        }

                        if requires_processing_time_updates {
                            current_processing_time =
                                current_processing_time.max(processing_time());
                            let mut timer_context = WindowTimerContext {
                                is_merging: merging_assigner,
                                time_domain,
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
                        if requires_processing_time_updates {
                            current_processing_time =
                                current_processing_time.max(processing_time());
                            {
                                let mut timer_context = WindowTimerContext {
                                    is_merging: merging_assigner,
                                    time_domain,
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
                }

                let mut side_outputs = process_operation.take_side_outputs();
                if let Some(tag_id) = &late_output_tag {
                    side_outputs
                        .entry(tag_id.clone())
                        .or_default()
                        .append(&mut late_output);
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
            let node_id = match node_kind {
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
                StreamNodeKind::WindowProcess => graph.add_window_process::<KeyedValue<K, T>, OUT>(
                    self.stream.node_id,
                    type_name::<KeyedValue<K, T>>(),
                    window_reduce,
                ),
                _ => unreachable!("window operation must use a window node kind"),
            };
            if let Some(tag_id) = &self.late_output_tag {
                graph.register_side_output::<T>(node_id, tag_id.clone());
            }
            node_id
        };
        self.stream.stream_for_node(node_id)
    }
}

// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed stream handles and graph-building APIs.

use std::any::{Any, type_name};
use std::cmp::Reverse;
use std::collections::hash_map::{Entry, RandomState};
use std::collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap, HashSet};
use std::convert::Infallible;
use std::fmt;
use std::hash::{BuildHasher, Hash, Hasher};
use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use flink_rs_core::{
    GlobalWindow, SlidingEventTimeWindows, SlidingProcessingTimeWindows, StatusWatermarkValve,
    StreamElement, StreamRecord, TimeWindow, TumblingEventTimeWindows,
    TumblingProcessingTimeWindows, Watermark, WatermarkStatus, WatermarkValveError,
    WatermarkValveOutput, Window, WindowError, WindowStagger,
};

use crate::ExecutionPlan;
use crate::graph::{
    BatchError, ClosureIncrementalOperator, FilterFn, FlatMapFn, GraphBuilder, IncrementalCommand,
    IncrementalFactoryFn, IncrementalOperator, IncrementalOutput, IteratorSourceFn, MapFn,
    OperatorOutput, PollingSourceFn, RichSourceFn, RuntimeEvent, RuntimePollingSource,
    RuntimeRecord, RuntimeRichBoundedSource, RuntimeSourcePoll, SharedValue, SinkCloseFn, SinkFn,
    SinkOpenFn, SourceFn, StreamNodeId, StreamNodeKind,
};
use crate::partitioning::KeyGroupPartitioning;
use crate::runtime::{ExecutionError, ExecutionReport, execute};

type ReducerFn<T> = Arc<dyn Fn(&T, &T) -> Result<T, String> + Send + Sync>;
type WindowExtremumSelector<T, Order> = Arc<dyn Fn(&T) -> Result<Order, String> + Send + Sync>;

/// Result of polling a source for one stream element.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PollingSourcePoll<T> {
    /// A record or control event is ready.
    Event(StreamElement<T>),
    /// The requested wait elapsed without an event.
    Pending,
    /// The polling source has completed.
    Finished,
}

/// A stateful one-to-one mapping function with per-execution lifecycle hooks.
pub trait RichMapFunction<T, U>: Send + 'static {
    /// Prepares this function before it receives records in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Maps one input value to an output value.
    fn map(&mut self, value: &T) -> Result<U, String>;

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// A stateful zero-to-many mapping function with per-execution lifecycle hooks.
pub trait RichFlatMapFunction<T, U>: Send + 'static {
    /// Prepares this function before it receives records in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Maps one input value to zero or more output values.
    fn flat_map(&mut self, value: &T) -> Result<Vec<U>, String>;

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// A stateful record predicate with per-execution lifecycle hooks.
pub trait RichFilterFunction<T>: Send + 'static {
    /// Prepares this function before it receives records in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Returns whether the input value should be kept.
    fn filter(&mut self, value: &T) -> Result<bool, String>;

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// A stateful reducer with per-execution lifecycle hooks.
pub trait RichReduceFunction<T>: Send + 'static {
    /// Prepares this reducer before it receives records in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Combines the previous aggregate and the current value.
    fn reduce(&mut self, previous: &T, current: &T) -> Result<T, String>;

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// Adds values in a keyed window using a separate accumulator and result type.
///
/// The runtime calls add for each record. Merging window assigners also call
/// merge when sessions or other windows combine. Results are produced when
/// the configured window trigger fires. Implementations should make merge
/// associative and commutative because Flink may combine accumulators in
/// different orders. Keep per-window data in ACC; function implementations
/// may be shared by multiple executions.
///
///     use flink_rs_streaming::AggregateFunction;
///
///     #[derive(Default)]
///     struct Average {
///         sum: i64,
///         count: usize,
///     }
///
///     struct AverageFunction;
///
///     impl AggregateFunction<i64, Average, f64> for AverageFunction {
///         fn create_accumulator(&self) -> Average {
///             Average::default()
///         }
///
///         fn add(&self, value: &i64, mut accumulator: Average) -> Average {
///             accumulator.sum += *value;
///             accumulator.count += 1;
///             accumulator
///         }
///
///         fn get_result(&self, accumulator: &Average) -> f64 {
///             accumulator.sum as f64 / accumulator.count as f64
///         }
///
///         fn merge(&self, left: Average, right: Average) -> Average {
///             Average {
///                 sum: left.sum + right.sum,
///                 count: left.count + right.count,
///             }
///         }
///     }
///
///     let function = AverageFunction;
///     let accumulator = function.add(&2, function.create_accumulator());
///     let accumulator = function.add(&4, accumulator);
///     assert_eq!(function.get_result(&accumulator), 3.0);
pub trait AggregateFunction<T, ACC, OUT>: Send + Sync + 'static {
    /// Creates the initial accumulator for a key and window.
    fn create_accumulator(&self) -> ACC;

    /// Adds one input value and returns the updated accumulator.
    fn add(&self, value: &T, accumulator: ACC) -> ACC;

    /// Converts an accumulator to the emitted result.
    fn get_result(&self, accumulator: &ACC) -> OUT;

    /// Combines accumulators when windows merge.
    fn merge(&self, left: ACC, right: ACC) -> ACC;
}

/// A fallible window aggregate with a separate accumulator and result type.
///
/// Callback errors become operator failures. Errors raised while processing a
/// record include that record's index; errors raised while firing a timer do
/// not have a record index. Implementations should make `merge` associative
/// and commutative because Flink may combine accumulators in different orders.
pub trait TryAggregateFunction<T, ACC, OUT>: Send + Sync + 'static {
    /// The error returned by this aggregate's callbacks.
    type Error: fmt::Display;

    /// Creates the initial accumulator for a key and window.
    fn create_accumulator(&self) -> Result<ACC, Self::Error>;

    /// Adds one input value and returns the updated accumulator.
    fn add(&self, value: &T, accumulator: ACC) -> Result<ACC, Self::Error>;

    /// Converts an accumulator to the emitted result.
    fn get_result(&self, accumulator: &ACC) -> Result<OUT, Self::Error>;

    /// Combines accumulators when windows merge. This operation should be
    /// associative and commutative because Flink may combine accumulators in
    /// different orders.
    fn merge(&self, left: ACC, right: ACC) -> Result<ACC, Self::Error>;
}

/// A window aggregate with mutable per-execution state and lifecycle hooks.
///
/// The factory passed to WindowedStream::aggregate_rich creates one function
/// for each execution. Keep key and window state in ACC; the same function
/// instance handles all windows in that execution. Implement merge as an
/// associative and commutative operation because Flink may combine
/// accumulators in different orders.
pub trait RichAggregateFunction<T, ACC, OUT>: Send + 'static {
    /// Prepares this function before it receives records in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Creates the initial accumulator for a key and window.
    fn create_accumulator(&mut self) -> Result<ACC, String>;

    /// Adds one input value and returns the updated accumulator.
    fn add(&mut self, value: &T, accumulator: ACC) -> Result<ACC, String>;

    /// Converts an accumulator to the emitted result.
    fn get_result(&mut self, accumulator: &ACC) -> Result<OUT, String>;

    /// Combines accumulators when windows merge.
    fn merge(&mut self, left: ACC, right: ACC) -> Result<ACC, String>;

    /// Releases resources after processing, including when processing fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

enum WindowReducer<T> {
    Stateless(ReducerFn<T>),
    Rich(Arc<Mutex<Box<dyn RichReduceFunction<T>>>>),
}

impl<T> Clone for WindowReducer<T> {
    fn clone(&self) -> Self {
        match self {
            Self::Stateless(reducer) => Self::Stateless(Arc::clone(reducer)),
            Self::Rich(reducer) => Self::Rich(Arc::clone(reducer)),
        }
    }
}

impl<T: 'static> WindowReducer<T> {
    fn reduce(&self, previous: &T, current: &T) -> Result<T, String> {
        match self {
            Self::Stateless(reducer) => reducer(previous, current),
            Self::Rich(reducer) => lock_rich_function(reducer).reduce(previous, current),
        }
    }

    fn open(&self) -> Result<(), String> {
        match self {
            Self::Stateless(_) => Ok(()),
            Self::Rich(reducer) => lock_rich_function(reducer).open(),
        }
    }

    fn close(&self) -> Result<(), String> {
        match self {
            Self::Stateless(_) => Ok(()),
            Self::Rich(reducer) => lock_rich_function(reducer).close(),
        }
    }

    fn has_lifecycle(&self) -> bool {
        matches!(self, Self::Rich(_))
    }
}

trait WindowOperation<T, ACC, OUT>: Send + Sync + 'static {
    fn add(&self, accumulator: Option<ACC>, value: &Arc<T>) -> Result<ACC, String>;
    fn merge(&self, left: ACC, right: ACC) -> Result<ACC, String>;
    fn get_result(&self, accumulator: &ACC) -> Result<Arc<OUT>, String>;

    fn open(&self) -> Result<(), String> {
        Ok(())
    }

    fn close(&self) -> Result<(), String> {
        Ok(())
    }

    fn has_lifecycle(&self) -> bool {
        false
    }
}

struct ReduceWindowOperation<T> {
    reducer: WindowReducer<T>,
}

impl<T> WindowOperation<T, Arc<T>, T> for ReduceWindowOperation<T>
where
    T: Send + Sync + 'static,
{
    fn add(&self, accumulator: Option<Arc<T>>, value: &Arc<T>) -> Result<Arc<T>, String> {
        match accumulator {
            Some(mut previous) => {
                let reduced = self.reducer.reduce(previous.as_ref(), value.as_ref())?;
                if let Some(previous_value) = Arc::get_mut(&mut previous) {
                    *previous_value = reduced;
                    Ok(previous)
                } else {
                    Ok(Arc::new(reduced))
                }
            }
            None => Ok(Arc::clone(value)),
        }
    }

    fn merge(&self, mut left: Arc<T>, right: Arc<T>) -> Result<Arc<T>, String> {
        let reduced = self.reducer.reduce(left.as_ref(), right.as_ref())?;
        if let Some(left_value) = Arc::get_mut(&mut left) {
            *left_value = reduced;
            Ok(left)
        } else {
            Ok(Arc::new(reduced))
        }
    }

    fn get_result(&self, accumulator: &Arc<T>) -> Result<Arc<T>, String> {
        Ok(Arc::clone(accumulator))
    }

    fn open(&self) -> Result<(), String> {
        self.reducer.open()
    }

    fn close(&self) -> Result<(), String> {
        self.reducer.close()
    }

    fn has_lifecycle(&self) -> bool {
        self.reducer.has_lifecycle()
    }
}

struct WindowExtremumAccumulator<T, Order> {
    value: Arc<T>,
    order: Order,
    input_order: usize,
}

struct WindowExtremumOperation<T, Order> {
    selector: WindowExtremumSelector<T, Order>,
    sequence: AtomicUsize,
    first: bool,
    maximum: bool,
}

impl<T, Order> WindowExtremumOperation<T, Order>
where
    Order: Ord,
{
    fn select(
        &self,
        left: WindowExtremumAccumulator<T, Order>,
        right: WindowExtremumAccumulator<T, Order>,
    ) -> WindowExtremumAccumulator<T, Order> {
        let ordering = left.order.cmp(&right.order);
        let select_right = if ordering.is_eq() {
            if self.first {
                right.input_order < left.input_order
            } else {
                right.input_order > left.input_order
            }
        } else if self.maximum {
            ordering.is_lt()
        } else {
            ordering.is_gt()
        };

        if select_right { right } else { left }
    }
}

impl<T, Order> WindowOperation<T, WindowExtremumAccumulator<T, Order>, T>
    for WindowExtremumOperation<T, Order>
where
    T: Send + Sync + 'static,
    Order: Ord + Send + 'static,
{
    fn add(
        &self,
        accumulator: Option<WindowExtremumAccumulator<T, Order>>,
        value: &Arc<T>,
    ) -> Result<WindowExtremumAccumulator<T, Order>, String> {
        let order = (self.selector)(value.as_ref())?;
        let input_order = loop {
            let sequence = self.sequence.load(AtomicOrdering::Relaxed);
            let next_sequence = sequence
                .checked_add(1)
                .ok_or_else(|| "window input order overflowed".to_owned())?;
            if self
                .sequence
                .compare_exchange_weak(
                    sequence,
                    next_sequence,
                    AtomicOrdering::Relaxed,
                    AtomicOrdering::Relaxed,
                )
                .is_ok()
            {
                break sequence;
            }
        };
        let current = WindowExtremumAccumulator {
            value: Arc::clone(value),
            order,
            input_order,
        };

        Ok(match accumulator {
            Some(previous) => self.select(previous, current),
            None => current,
        })
    }

    fn merge(
        &self,
        left: WindowExtremumAccumulator<T, Order>,
        right: WindowExtremumAccumulator<T, Order>,
    ) -> Result<WindowExtremumAccumulator<T, Order>, String> {
        Ok(self.select(left, right))
    }

    fn get_result(
        &self,
        accumulator: &WindowExtremumAccumulator<T, Order>,
    ) -> Result<Arc<T>, String> {
        Ok(Arc::clone(&accumulator.value))
    }
}

struct AggregateWindowOperation<T, ACC, OUT, F> {
    function: Arc<F>,
    _input_accumulator: PhantomData<fn(T) -> ACC>,
    _output: PhantomData<fn() -> OUT>,
}

impl<T, ACC, OUT, F> WindowOperation<T, ACC, OUT> for AggregateWindowOperation<T, ACC, OUT, F>
where
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
    F: AggregateFunction<T, ACC, OUT>,
{
    fn add(&self, accumulator: Option<ACC>, value: &Arc<T>) -> Result<ACC, String> {
        let accumulator = accumulator.unwrap_or_else(|| self.function.create_accumulator());
        Ok(self.function.add(value.as_ref(), accumulator))
    }

    fn merge(&self, left: ACC, right: ACC) -> Result<ACC, String> {
        Ok(self.function.merge(left, right))
    }

    fn get_result(&self, accumulator: &ACC) -> Result<Arc<OUT>, String> {
        Ok(Arc::new(self.function.get_result(accumulator)))
    }
}

struct TryAggregateWindowOperation<T, ACC, OUT, F> {
    function: Arc<F>,
    _input_accumulator: PhantomData<fn(T) -> ACC>,
    _output: PhantomData<fn() -> OUT>,
}

impl<T, ACC, OUT, F> WindowOperation<T, ACC, OUT> for TryAggregateWindowOperation<T, ACC, OUT, F>
where
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
    F: TryAggregateFunction<T, ACC, OUT>,
{
    fn add(&self, accumulator: Option<ACC>, value: &Arc<T>) -> Result<ACC, String> {
        let accumulator = match accumulator {
            Some(accumulator) => accumulator,
            None => self
                .function
                .create_accumulator()
                .map_err(|error| error.to_string())?,
        };
        self.function
            .add(value.as_ref(), accumulator)
            .map_err(|error| error.to_string())
    }

    fn merge(&self, left: ACC, right: ACC) -> Result<ACC, String> {
        self.function
            .merge(left, right)
            .map_err(|error| error.to_string())
    }

    fn get_result(&self, accumulator: &ACC) -> Result<Arc<OUT>, String> {
        self.function
            .get_result(accumulator)
            .map(Arc::new)
            .map_err(|error| error.to_string())
    }
}

struct RichAggregateWindowOperation<T, ACC, OUT> {
    function: Mutex<Box<dyn RichAggregateFunction<T, ACC, OUT>>>,
    _input_accumulator: PhantomData<fn(T) -> ACC>,
    _output: PhantomData<fn() -> OUT>,
}

impl<T, ACC, OUT> WindowOperation<T, ACC, OUT> for RichAggregateWindowOperation<T, ACC, OUT>
where
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    fn add(&self, accumulator: Option<ACC>, value: &Arc<T>) -> Result<ACC, String> {
        let mut function = lock_rich_function(&self.function);
        let accumulator = match accumulator {
            Some(accumulator) => accumulator,
            None => function.create_accumulator()?,
        };
        function.add(value.as_ref(), accumulator)
    }

    fn merge(&self, left: ACC, right: ACC) -> Result<ACC, String> {
        lock_rich_function(&self.function).merge(left, right)
    }

    fn get_result(&self, accumulator: &ACC) -> Result<Arc<OUT>, String> {
        lock_rich_function(&self.function)
            .get_result(accumulator)
            .map(Arc::new)
    }

    fn open(&self) -> Result<(), String> {
        lock_rich_function(&self.function).open()
    }

    fn close(&self) -> Result<(), String> {
        lock_rich_function(&self.function).close()
    }

    fn has_lifecycle(&self) -> bool {
        true
    }
}

fn lock_rich_function<T>(function: &Mutex<T>) -> MutexGuard<'_, T> {
    function
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A source that can wait for new stream elements while processing-time timers advance.
pub trait PollingSource<T>: Send + 'static {
    /// Prepares this source instance before it is first polled.
    ///
    /// The runtime calls this once for each instance created for an execution.
    /// If it returns an error, the runtime closes created source instances and
    /// stops before opening downstream operators or sinks.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Waits for the next element or until `max_wait` elapses.
    ///
    /// `Some(Duration::ZERO)` requests a non-blocking availability check.
    /// When `max_wait` is `None`, the source waits until an element is ready or
    /// the source finishes. A multi-source graph can use zero-duration checks
    /// and short finite waits to poll sources fairly. Return `Pending` only
    /// after a finite wait expires. After an idle status, emitting a record or
    /// watermark automatically resumes the source before forwarding that event.
    fn poll_next(&mut self, max_wait: Option<Duration>) -> Result<PollingSourcePoll<T>, String>;

    /// Releases resources after polling finishes or execution fails.
    ///
    /// The runtime calls this once for every source instance created for an
    /// execution, including when another source or operator fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// A bounded source with per-execution lifecycle hooks.
///
/// The runtime creates a fresh instance for each execution and calls `open`,
/// `run`, then `close`. It attempts `close` if `open` or `run` returns an error.
pub trait RichSourceFunction<T>: Send + 'static {
    /// Prepares this source before it emits elements in one execution.
    fn open(&mut self) -> Result<(), String> {
        Ok(())
    }

    /// Emits records and control events through `context`.
    ///
    /// The local executor buffers these bounded-source events in memory.
    fn run(&mut self, context: &mut SourceContext<T>) -> Result<(), String>;

    /// Releases resources after emission or when execution fails.
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }
}

/// Output handle provided to a rich bounded source while it runs.
pub struct SourceContext<T> {
    events: Vec<RuntimeEvent>,
    value_type: PhantomData<fn() -> T>,
}

impl<T> SourceContext<T>
where
    T: Send + Sync + 'static,
{
    fn new() -> Self {
        Self {
            events: Vec::new(),
            value_type: PhantomData,
        }
    }

    /// Emits a record without an event-time timestamp.
    pub fn collect(&mut self, value: T) {
        self.collect_record(StreamRecord::new(value));
    }

    /// Emits a record with an event-time timestamp in milliseconds.
    pub fn collect_with_timestamp(&mut self, value: T, timestamp: i64) {
        self.collect_record(StreamRecord::with_timestamp(value, timestamp));
    }

    /// Emits one record while preserving its optional timestamp.
    pub fn collect_record(&mut self, record: StreamRecord<T>) {
        let timestamp = record.timestamp();
        self.events.push(RuntimeEvent::Record(RuntimeRecord::new(
            Arc::new(record.into_value()),
            timestamp,
        )));
    }

    /// Emits a record, watermark, status, latency marker, or backlog attribute.
    pub fn collect_element(&mut self, element: StreamElement<T>) {
        self.events.push(runtime_event_from_element(element));
    }
}

struct TypedRichBoundedSource<T, S> {
    source: S,
    value_type: PhantomData<fn() -> T>,
}

impl<T, S> RuntimeRichBoundedSource for TypedRichBoundedSource<T, S>
where
    T: Send + Sync + 'static,
    S: RichSourceFunction<T>,
{
    fn open(&mut self) -> Result<(), String> {
        self.source.open()
    }

    fn run(&mut self) -> Result<Vec<RuntimeEvent>, String> {
        let mut context = SourceContext::new();
        self.source.run(&mut context)?;
        Ok(context.events)
    }

    fn close(&mut self) -> Result<(), String> {
        self.source.close()
    }
}

struct TypedPollingSource<T, S> {
    source: S,
    value_type: PhantomData<fn() -> T>,
}

impl<T, S> RuntimePollingSource for TypedPollingSource<T, S>
where
    T: Send + Sync + 'static,
    S: PollingSource<T>,
{
    fn open(&mut self) -> Result<(), String> {
        self.source.open()
    }

    fn poll_next(&mut self, max_wait: Option<Duration>) -> Result<RuntimeSourcePoll, String> {
        let poll = self.source.poll_next(max_wait)?;
        Ok(match poll {
            PollingSourcePoll::Event(element) => {
                RuntimeSourcePoll::Event(runtime_event_from_element(element))
            }
            PollingSourcePoll::Pending => RuntimeSourcePoll::Pending,
            PollingSourcePoll::Finished => RuntimeSourcePoll::Finished,
        })
    }

    fn close(&mut self) -> Result<(), String> {
        self.source.close()
    }
}

/// Builds typed stream graphs and executes them with the local runtime.
#[derive(Clone)]
pub struct ExecutionEnvironment {
    graph: Arc<Mutex<GraphBuilder>>,
    execution_gate: Arc<Mutex<()>>,
    processing_time: Arc<dyn Fn() -> i64 + Send + Sync>,
}

impl Default for ExecutionEnvironment {
    fn default() -> Self {
        Self::new()
    }
}

impl ExecutionEnvironment {
    /// Creates an empty stream execution environment.
    pub fn new() -> Self {
        Self::with_processing_time_provider(system_processing_time_millis)
    }

    /// Creates an environment that uses a custom processing-time clock.
    ///
    /// The provider returns processing-time timestamps in milliseconds.
    /// Window operators sample it before and after each bounded input event
    /// and once after input ends. They clamp observed values so time never
    /// moves backward. With a polling source, timers also run during requested
    /// idle waits on the supported window execution path.
    pub fn with_processing_time_provider(
        processing_time: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            graph: Arc::new(Mutex::new(GraphBuilder::new())),
            execution_gate: Arc::new(Mutex::new(())),
            processing_time: Arc::new(processing_time),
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
            .map(|value| RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), None)))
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
                RuntimeEvent::Record(RuntimeRecord::new(Arc::new(record.into_value()), timestamp))
            })
            .collect::<Vec<_>>();
        self.add_collection_source(records)
    }

    /// Creates a bounded source from a factory that returns a fresh record iterator per execution.
    ///
    /// Records are created as the local executor requests them instead of being
    /// collected into a source buffer. The source emits a final `MAX` watermark
    /// when its iterator is exhausted.
    pub fn from_record_source<T, I, F>(&self, source_factory: F) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = StreamRecord<T>> + Send + 'static,
        I::IntoIter: Send + 'static,
        F: Fn() -> I + Send + Sync + 'static,
    {
        let source: IteratorSourceFn = Arc::new(move || {
            Box::new(source_factory().into_iter().map(|record| {
                let timestamp = record.timestamp();
                RuntimeEvent::Record(RuntimeRecord::new(Arc::new(record.into_value()), timestamp))
            }))
        });
        self.add_iterator_source(source)
    }

    /// Creates a bounded source from records and explicit control events.
    ///
    /// A final `MAX` watermark is emitted when the bounded source completes.
    /// An idle source is reactivated first, matching Flink's bounded source
    /// completion behavior. Watermarks emitted while the source is idle are
    /// ignored, and repeated status changes are deduplicated.
    /// Emitting a record resumes an idle source before later watermarks.
    pub fn from_elements<T, I>(&self, elements: I) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = StreamElement<T>>,
    {
        let events = elements
            .into_iter()
            .map(runtime_event_from_element)
            .collect::<Vec<_>>();
        self.add_collection_source(events)
    }

    /// Creates a bounded rich source from a factory.
    ///
    /// The factory runs for every execution. The runtime calls `open`, then
    /// `run`, then `close` once per source instance. Source events pass through
    /// the same bounded-source watermark completion rules as `from_elements`.
    /// Events are buffered in memory by the local executor.
    pub fn from_rich_bounded_source<T, S, F>(&self, source_factory: F) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        S: RichSourceFunction<T>,
        F: Fn() -> S + Send + Sync + 'static,
    {
        let source: RichSourceFn = Arc::new(move || {
            Box::new(TypedRichBoundedSource {
                source: source_factory(),
                value_type: PhantomData,
            })
        });
        self.add_rich_bounded_source(source)
    }

    /// Creates a polling source that can wait between stream elements.
    ///
    /// When the source returns `Pending`, window processing-time timers advance
    /// during the requested wait. When it returns `Finished`, the runtime
    /// reactivates an idle source and emits the final `MAX` watermark. Each
    /// execution creates a new source with `source_factory`; the runtime calls
    /// its `open` hook before polling and its `close` hook after completion or
    /// failure. A record or watermark emitted after an idle status also
    /// reactivates the source before forwarding that event.
    ///
    /// Polling execution supports one or more polling sources, bounded sources,
    /// unions, single-input transforms, and one or more sinks. Paths can include
    /// `map`, `flat_map`, `filter`, `key_by`, keyed reductions, event-time and
    /// processing-time window reductions, and tagged side outputs.
    pub fn from_polling_source<T, S, F>(&self, source_factory: F) -> DataStream<T>
    where
        T: Send + Sync + 'static,
        S: PollingSource<T>,
        F: Fn() -> S + Send + Sync + 'static,
    {
        let source: PollingSourceFn = Arc::new(move || {
            Box::new(TypedPollingSource {
                source: source_factory(),
                value_type: PhantomData,
            })
        });
        self.add_polling_source(source)
    }

    /// Creates a bounded source with explicit physical input subpartitions.
    ///
    /// Each element is paired with the subpartition index that produced it.
    /// The runtime combines their watermarks before downstream operators
    /// receive them. The configured indexes describe one shared input channel;
    /// watermark status events are not supported when it has multiple
    /// subpartitions. Each subpartition receives a final `MAX` watermark when
    /// the source completes.
    pub fn from_subpartitioned_elements<T, I>(
        &self,
        input_subpartitions: Vec<usize>,
        elements: I,
    ) -> Result<DataStream<T>, StreamBuildError>
    where
        T: Send + Sync + 'static,
        I: IntoIterator<Item = (usize, StreamElement<T>)>,
    {
        StatusWatermarkValve::with_subpartitions(vec![input_subpartitions.clone()])
            .map_err(StreamBuildError::WatermarkValve)?;
        let configured_subpartitions = input_subpartitions.iter().copied().collect::<HashSet<_>>();
        let mut source_elements = Vec::new();

        for (subpartition_index, element) in elements {
            if !configured_subpartitions.contains(&subpartition_index) {
                return Err(StreamBuildError::WatermarkValve(
                    WatermarkValveError::InvalidSubpartitionIndex {
                        channel_index: 0,
                        subpartition_index,
                    },
                ));
            }

            let event = match element {
                StreamElement::Record(record) => {
                    let timestamp = record.timestamp();
                    RuntimeEvent::Record(RuntimeRecord::new(
                        Arc::new(record.into_value()),
                        timestamp,
                    ))
                }
                StreamElement::LatencyMarker(marker) => RuntimeEvent::LatencyMarker(marker),
                StreamElement::RecordAttributes(attributes) => {
                    RuntimeEvent::RecordAttributes(attributes)
                }
                StreamElement::Watermark(watermark) => RuntimeEvent::Watermark(watermark),
                StreamElement::WatermarkStatus(status) => RuntimeEvent::WatermarkStatus(status),
            };
            source_elements.push((subpartition_index, event));
        }

        let source_elements = Arc::new(source_elements);
        let input_subpartitions = Arc::new(input_subpartitions);
        let source: SourceFn = Arc::new(move || {
            finish_subpartitioned_source(&input_subpartitions, &source_elements)
                .map_err(|error| error.to_string())
        });
        Ok(self.add_source(source))
    }

    fn add_collection_source<T>(&self, events: Vec<RuntimeEvent>) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        self.add_prepared_source(finish_bounded_source(events))
    }

    fn add_iterator_source<T>(&self, source: IteratorSourceFn) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let node_id = self
            .lock_graph()
            .add_iterator_source::<T>("IteratorSource", source);
        DataStream {
            environment: self.clone(),
            node_id,
            value_type: PhantomData,
        }
    }

    fn add_prepared_source<T>(&self, events: Vec<RuntimeEvent>) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let events = Arc::new(events);
        let source_events = Arc::clone(&events);
        let source: SourceFn = Arc::new(move || Ok(source_events.as_ref().clone()));
        self.add_source(source)
    }

    fn add_polling_source<T>(&self, source: PollingSourceFn) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let node_id = self
            .lock_graph()
            .add_polling_source::<T>("PollingSource", source);
        DataStream {
            environment: self.clone(),
            node_id,
            value_type: PhantomData,
        }
    }

    fn add_rich_bounded_source<T>(&self, source: RichSourceFn) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
        let node_id = self
            .lock_graph()
            .add_rich_bounded_source::<T>("RichBoundedSource", source);
        DataStream {
            environment: self.clone(),
            node_id,
            value_type: PhantomData,
        }
    }

    fn add_source<T>(&self, source: SourceFn) -> DataStream<T>
    where
        T: Send + Sync + 'static,
    {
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

    /// Executes the sink-reachable graph with the local runtime.
    ///
    /// Bounded sources are drained alongside polling sources. Polling sources
    /// are polled until they report that they have finished.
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

fn runtime_event_from_element<T>(element: StreamElement<T>) -> RuntimeEvent
where
    T: Send + Sync + 'static,
{
    match element {
        StreamElement::Record(record) => {
            let timestamp = record.timestamp();
            RuntimeEvent::Record(RuntimeRecord::new(Arc::new(record.into_value()), timestamp))
        }
        StreamElement::LatencyMarker(marker) => RuntimeEvent::LatencyMarker(marker),
        StreamElement::RecordAttributes(attributes) => RuntimeEvent::RecordAttributes(attributes),
        StreamElement::Watermark(watermark) => RuntimeEvent::Watermark(watermark),
        StreamElement::WatermarkStatus(status) => RuntimeEvent::WatermarkStatus(status),
    }
}

pub(crate) fn finish_bounded_source(events: Vec<RuntimeEvent>) -> Vec<RuntimeEvent> {
    let mut status = WatermarkStatus::Active;
    let mut output = Vec::with_capacity(events.len() + 2);
    for event in events {
        match event {
            RuntimeEvent::Record(_) => {
                if status.is_idle() {
                    status = WatermarkStatus::Active;
                    output.push(RuntimeEvent::WatermarkStatus(status));
                }
                output.push(event);
            }
            RuntimeEvent::LatencyMarker(_) | RuntimeEvent::RecordAttributes(_) => {
                output.push(event)
            }
            RuntimeEvent::Watermark(_) if status.is_idle() => {}
            RuntimeEvent::Watermark(_) => output.push(event),
            RuntimeEvent::WatermarkStatus(next_status) if status != next_status => {
                status = next_status;
                output.push(RuntimeEvent::WatermarkStatus(next_status));
            }
            RuntimeEvent::WatermarkStatus(_) => {}
        }
    }

    if status.is_idle() {
        output.push(RuntimeEvent::WatermarkStatus(WatermarkStatus::Active));
    }
    output.push(RuntimeEvent::Watermark(Watermark::MAX));
    output
}

#[derive(Default)]
struct SourceWatermarkEvents(Vec<RuntimeEvent>);

impl WatermarkValveOutput for SourceWatermarkEvents {
    fn emit_watermark(&mut self, watermark: Watermark) {
        self.0.push(RuntimeEvent::Watermark(watermark));
    }

    fn emit_watermark_status(&mut self, status: WatermarkStatus) {
        self.0.push(RuntimeEvent::WatermarkStatus(status));
    }
}

fn finish_subpartitioned_source(
    input_subpartitions: &[usize],
    elements: &[(usize, RuntimeEvent)],
) -> Result<Vec<RuntimeEvent>, WatermarkValveError> {
    let mut valve = StatusWatermarkValve::with_subpartitions(vec![input_subpartitions.to_vec()])?;
    let mut output = Vec::new();
    let mut valve_output = SourceWatermarkEvents::default();

    for (subpartition_index, event) in elements {
        match event {
            RuntimeEvent::Record(_) => {
                if valve.last_output_status().is_idle() {
                    valve.input_watermark_status(0, WatermarkStatus::Active, &mut valve_output)?;
                    output.append(&mut valve_output.0);
                }
                output.push(event.clone());
            }
            RuntimeEvent::LatencyMarker(_) | RuntimeEvent::RecordAttributes(_) => {
                output.push(event.clone())
            }
            RuntimeEvent::Watermark(watermark) => {
                valve.input_subpartition_watermark(
                    0,
                    *subpartition_index,
                    *watermark,
                    &mut valve_output,
                )?;
            }
            RuntimeEvent::WatermarkStatus(status) => {
                valve.input_watermark_status(0, *status, &mut valve_output)?;
            }
        }
        output.append(&mut valve_output.0);
    }

    if valve.last_output_status().is_idle() {
        valve.input_watermark_status(0, WatermarkStatus::Active, &mut valve_output)?;
        output.append(&mut valve_output.0);
    }
    for subpartition_index in input_subpartitions {
        valve.input_subpartition_watermark(
            0,
            *subpartition_index,
            Watermark::MAX,
            &mut valve_output,
        )?;
        output.append(&mut valve_output.0);
    }

    Ok(output)
}

fn system_processing_time_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .try_into()
        .unwrap_or(i64::MAX)
}

fn random_stagger_sample() -> u64 {
    RandomState::new().build_hasher().finish()
}

#[cfg(test)]
mod source_element_tests {
    use super::{ExecutionEnvironment, ProcessingTimeTimerIndex, finish_bounded_source};
    use crate::graph::RuntimeEvent;
    use flink_rs_core::{
        LatencyMarker, RecordAttributes, StreamRecord, TumblingEventTimeWindows, Watermark,
        WatermarkStatus, WindowStagger,
    };
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};

    #[test]
    fn bounded_source_preserves_latency_and_backlog_events_while_idle() {
        let marker = LatencyMarker::new(123, 456, 7);
        let attributes = RecordAttributes::new(true);
        let output = finish_bounded_source(vec![
            RuntimeEvent::WatermarkStatus(WatermarkStatus::Idle),
            RuntimeEvent::Watermark(Watermark::new(10)),
            RuntimeEvent::LatencyMarker(marker),
            RuntimeEvent::RecordAttributes(attributes),
            RuntimeEvent::WatermarkStatus(WatermarkStatus::Active),
            RuntimeEvent::Watermark(Watermark::new(11)),
        ]);

        assert_eq!(output.len(), 6);
        assert!(matches!(
            &output[0],
            RuntimeEvent::WatermarkStatus(WatermarkStatus::Idle)
        ));
        assert!(matches!(&output[1], RuntimeEvent::LatencyMarker(value) if *value == marker));
        assert!(
            matches!(&output[2], RuntimeEvent::RecordAttributes(value) if *value == attributes)
        );
        assert!(matches!(
            &output[3],
            RuntimeEvent::WatermarkStatus(WatermarkStatus::Active)
        ));
        assert!(
            matches!(&output[4], RuntimeEvent::Watermark(value) if *value == Watermark::new(11))
        );
        assert!(matches!(&output[5], RuntimeEvent::Watermark(value) if *value == Watermark::MAX));
    }

    #[test]
    fn natural_stagger_is_sampled_once_per_window_operator_execution() {
        let processing_time = Arc::new(AtomicI64::new(100));
        let clock_calls = Arc::clone(&processing_time);
        let environment = ExecutionEnvironment::with_processing_time_provider(move || {
            clock_calls.fetch_add(1, Ordering::Relaxed)
        });
        let collected = environment
            .from_records([
                StreamRecord::with_timestamp(('x', 1), 20),
                StreamRecord::with_timestamp(('x', 2), 21),
            ])
            .key_by(|(key, _)| *key)
            .window(TumblingEventTimeWindows::new(10, 0).unwrap())
            .stagger(WindowStagger::Natural)
            .reduce(|previous, current| (previous.0, previous.1 + current.1))
            .collect_records();

        environment.execute().unwrap();

        assert_eq!(
            collected.values().unwrap(),
            vec![StreamRecord::with_timestamp(('x', 3), 29)]
        );
        environment.execute().unwrap();

        assert_eq!(
            collected.values().unwrap(),
            vec![StreamRecord::with_timestamp(('x', 3), 26)]
        );
    }

    #[test]
    fn processing_time_timer_index_tracks_duplicate_deadlines() {
        let mut index = ProcessingTimeTimerIndex::default();
        index.register(10);
        index.register(5);
        index.register(10);

        assert_eq!(index.next_timestamp(), Some(5));

        index.delete(5);
        assert_eq!(index.next_timestamp(), Some(10));

        index.delete(10);
        assert_eq!(index.next_timestamp(), Some(10));
        index.delete(10);
        assert_eq!(index.next_timestamp(), None);
    }
}

#[cfg(test)]
mod window_timer_tests {
    use super::{
        DefaultEventTimeTrigger, DefaultProcessingTimeTrigger, DueEventTimeTimers,
        ProcessingTimeTimerIndex, ReduceWindowOperation, ReducerFn, TriggerContext, TriggerResult,
        WindowAccumulator, WindowCleanupConfig, WindowMergeContext, WindowNamespaces,
        WindowOperation, WindowReducer, WindowTimeDomain, WindowTimerContext, WindowTimerSet,
        WindowTrigger, WindowTriggerState, WindowsByKey,
        fire_due_processing_time_timers_with_index, fire_due_window_timers,
        fire_due_window_timers_with_index, merge_trigger_states,
    };
    use crate::graph::RuntimeEvent;
    use flink_rs_core::{TimeWindow, Window};
    use std::collections::{BTreeMap, BTreeSet, HashMap};
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn window_timer_set_keeps_single_timer_inline_and_deduplicates() {
        let mut timers = WindowTimerSet::default();

        assert!(timers.is_empty());
        assert!(timers.insert(12));
        assert!(!timers.insert(12));
        assert_eq!(timers.minimum, Some(12));
        assert!(timers.additional.is_empty());
        assert_eq!(timers.iter().copied().collect::<Vec<_>>(), [12]);
    }

    #[test]
    fn window_timer_set_orders_multiple_timers_and_promotes_after_removal() {
        let mut timers = WindowTimerSet::default();

        for (timestamp, expected) in [
            (i64::MAX, true),
            (10, true),
            (i64::MIN, true),
            (20, true),
            (10, false),
        ] {
            assert_eq!(timers.insert(timestamp), expected);
        }
        assert_eq!(
            timers.iter().copied().collect::<Vec<_>>(),
            [i64::MIN, 10, 20, i64::MAX]
        );
        assert!(!timers.insert(i64::MAX));
        assert!(timers.remove(&i64::MIN));
        assert_eq!(timers.minimum, Some(10));
        assert_eq!(
            timers.iter().copied().collect::<Vec<_>>(),
            [10, 20, i64::MAX]
        );
        assert!(timers.remove(&20));
        assert!(!timers.remove(&0));
        assert!(timers.insert(0));
        assert_eq!(
            timers.iter().copied().collect::<Vec<_>>(),
            [0, 10, i64::MAX]
        );
    }

    #[test]
    fn window_timer_set_insert_and_remove_last_timer_restore_empty_state() {
        let mut timers = WindowTimerSet::default();
        for timestamp in [3, 1, 2, 1] {
            timers.insert(timestamp);
        }

        assert_eq!(timers.iter().copied().collect::<Vec<_>>(), [1, 2, 3]);
        assert!(timers.contains(&2));
        assert!(timers.remove(&1));
        assert!(timers.remove(&2));
        assert!(timers.remove(&3));
        assert!(timers.is_empty());
        assert!(timers.iter().next().is_none());
    }

    #[test]
    fn completed_event_time_timers_release_owned_keys_and_allow_rearming() {
        #[derive(Clone, Eq, Hash, PartialEq)]
        struct HashOnlyKey(Arc<usize>);

        let key = HashOnlyKey(Arc::new(7));
        let window = TimeWindow::new(0, 100).unwrap();
        let mut timers = DueEventTimeTimers::default();
        for _ in 0..1024 {
            timers.enqueue(&key, window, 5, 0);
            timers.enqueue(&key, window, 5, 0);
            let timer = timers.pop().expect("rearmed timer must be pending");
            assert_eq!(timer.timestamp, 5);
            drop(timer);
            assert_eq!(Arc::strong_count(&key.0), 1);
            assert!(timers.pop().is_none());
        }
    }

    #[test]
    fn cleanup_releases_owned_keys_and_windows_when_the_namespace_is_empty() {
        #[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
        struct OwnedWindow(Arc<u8>);

        impl Window for OwnedWindow {
            fn max_timestamp(&self) -> i64 {
                9
            }
        }

        let key = Arc::new(7_u8);
        let payload = Arc::new(11_u8);
        let window = OwnedWindow(Arc::clone(&payload));
        let operation = test_window_operation();
        for domain in [
            WindowTimeDomain::EventTime,
            WindowTimeDomain::ProcessingTime,
        ] {
            for is_merging in [false, true] {
                let mut entry = accumulator(0, &[]);
                let mut timer_index = ProcessingTimeTimerIndex::default();
                let trigger: &dyn WindowTrigger<i32, OwnedWindow> =
                    if domain == WindowTimeDomain::EventTime {
                        entry.trigger_state.event_time_timers.insert(9);
                        &DefaultEventTimeTrigger
                    } else {
                        entry.trigger_state.processing_time_timers.insert(9);
                        timer_index.register(9);
                        &DefaultProcessingTimeTrigger
                    };
                let mut state = WindowNamespaces::from(HashMap::from([(
                    (Arc::clone(&key), window.clone()),
                    entry,
                )]));
                let mut windows_by_key =
                    WindowsByKey::<Arc<u8>, OwnedWindow>::with_hasher(ahash::RandomState::new());
                if is_merging {
                    windows_by_key
                        .entry(Arc::clone(&key))
                        .or_default()
                        .insert(window.clone());
                }
                let mut context = WindowTimerContext {
                    is_merging,
                    time_domain: domain,
                    trigger,
                    operation: &operation,
                    current_watermark: 9,
                    current_processing_time: 9,
                    processing_time_timer_index: &mut timer_index,
                };
                let mut output = Vec::new();
                if domain == WindowTimeDomain::EventTime {
                    fire_due_window_timers_with_index(
                        &mut state,
                        Some(&mut windows_by_key),
                        &mut context,
                        WindowCleanupConfig {
                            allowed_lateness: 0,
                            time_domain: domain,
                        },
                        &mut output,
                    )
                } else {
                    fire_due_processing_time_timers_with_index(
                        &mut state,
                        Some(&mut windows_by_key),
                        &mut context,
                        &mut output,
                    )
                }
                .unwrap_or_else(|error| panic!("cleanup failed: {}", error.message));
                assert!(state.is_empty());
                assert!(windows_by_key.is_empty());
                assert!(timer_index.timers_by_timestamp.is_empty());
                assert_eq!(Arc::strong_count(&key), 1);
                assert_eq!(Arc::strong_count(&payload), 2);
            }
        }
    }

    struct ReRegisterProcessingTimers;

    impl WindowTrigger<i32> for ReRegisterProcessingTimers {
        fn on_element(
            &self,
            _value: &i32,
            _timestamp: Option<i64>,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn on_merge(
            &self,
            _window: TimeWindow,
            context: &mut TriggerContext<'_>,
        ) -> Result<(), String> {
            context.register_processing_time_timer(10);
            context.register_processing_time_timer(30);
            Ok(())
        }

        fn on_event_time(
            &self,
            _timestamp: i64,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn clear(
            &self,
            _window: TimeWindow,
            context: &mut TriggerContext<'_>,
        ) -> Result<(), String> {
            context.delete_processing_time_timer(10);
            Ok(())
        }
    }

    #[test]
    fn merging_processing_timers_preserves_source_timers_left_by_clear() {
        let first_window = TimeWindow::new(0, 10).unwrap();
        let second_window = TimeWindow::new(20, 30).unwrap();
        let merged_window = TimeWindow::new(0, 30).unwrap();
        let mut source_states = vec![
            (first_window, WindowTriggerState::default(), 0),
            (second_window, WindowTriggerState::default(), 1),
        ];
        for timestamp in [10, 20] {
            source_states[0].1.processing_time_timers.insert(timestamp);
        }
        source_states[1].1.processing_time_timers.insert(10);

        let mut timer_index = ProcessingTimeTimerIndex::default();
        timer_index.register(10);
        timer_index.register(10);
        timer_index.register(20);

        let merged_state = merge_trigger_states(
            &ReRegisterProcessingTimers,
            &merged_window,
            WindowTriggerState::default(),
            &mut source_states,
            &mut WindowMergeContext {
                current_watermark: i64::MIN,
                current_processing_time: 0,
                processing_time_timer_index: &mut timer_index,
                record_index: 2,
                clear_target: false,
                cleanup: WindowCleanupConfig {
                    allowed_lateness: 0,
                    time_domain: WindowTimeDomain::ProcessingTime,
                },
            },
        )
        .unwrap_or_else(|error| panic!("merge failed: {}", error.message));

        assert_eq!(
            merged_state
                .processing_time_timers
                .iter()
                .copied()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([10, 30])
        );
        assert_eq!(
            timer_index.timers_by_timestamp,
            BTreeMap::from([(10, 1), (20, 1), (30, 1)])
        );
        assert_eq!(
            source_states[0]
                .1
                .processing_time_timers
                .iter()
                .copied()
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([20])
        );
        assert!(source_states[1].1.is_empty());
    }

    struct CleanupDeletesSharedTimer;

    impl WindowTrigger<i32> for CleanupDeletesSharedTimer {
        fn on_element(
            &self,
            _value: &i32,
            _timestamp: Option<i64>,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn on_event_time(
            &self,
            _timestamp: i64,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn clear(
            &self,
            _window: TimeWindow,
            context: &mut TriggerContext<'_>,
        ) -> Result<(), String> {
            context.delete_processing_time_timer(50);
            Ok(())
        }
    }

    fn accumulator(insertion_order: usize, timers: &[i64]) -> WindowAccumulator<Arc<i32>> {
        let mut trigger_state = WindowTriggerState::default();
        for timestamp in timers {
            trigger_state.processing_time_timers.insert(*timestamp);
        }
        WindowAccumulator {
            value: Some(Arc::new(1)),
            insertion_order,
            trigger_state,
        }
    }

    fn test_window_operation() -> ReduceWindowOperation<i32> {
        let reducer: ReducerFn<i32> = Arc::new(|previous, current| Ok(previous + current));
        ReduceWindowOperation {
            reducer: WindowReducer::Stateless(reducer),
        }
    }

    #[test]
    fn window_reduction_reuses_unique_accumulator_storage() {
        let operation = test_window_operation();
        let previous = Arc::new(4);
        let allocation = Arc::as_ptr(&previous);

        let updated = operation.add(Some(previous), &Arc::new(3)).unwrap();

        assert_eq!(*updated, 7);
        assert_eq!(Arc::as_ptr(&updated), allocation);

        let left = Arc::new(5);
        let allocation = Arc::as_ptr(&left);
        let merged = operation.merge(left, Arc::new(2)).unwrap();

        assert_eq!(*merged, 7);
        assert_eq!(Arc::as_ptr(&merged), allocation);
    }

    #[test]
    fn window_reduction_keeps_previously_emitted_values_unchanged() {
        let operation = test_window_operation();
        let previous = Arc::new(4);
        let allocation = Arc::as_ptr(&previous);
        let emitted = Arc::clone(&previous);

        let updated = operation.add(Some(previous), &Arc::new(3)).unwrap();

        assert_eq!(*emitted, 4);
        assert_eq!(*updated, 7);
        assert_ne!(Arc::as_ptr(&updated), allocation);
    }

    struct CountProcessingTimeFires(Arc<AtomicUsize>);

    impl WindowTrigger<i32> for CountProcessingTimeFires {
        fn on_element(
            &self,
            _value: &i32,
            _timestamp: Option<i64>,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn on_event_time(
            &self,
            _timestamp: i64,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn on_processing_time(
            &self,
            _timestamp: i64,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(TriggerResult::Fire)
        }
    }

    #[test]
    fn fires_all_due_processing_timers_in_one_sweep() {
        let fire_count = Arc::new(AtomicUsize::new(0));
        let trigger = CountProcessingTimeFires(Arc::clone(&fire_count));
        let operation = test_window_operation();
        let mut timer_index = ProcessingTimeTimerIndex::default();
        let mut state = WindowNamespaces::default();
        for key in 0..256_usize {
            let start = i64::try_from(key).unwrap() * 10;
            let window = TimeWindow::new(start, start + 10).unwrap();
            state
                .active
                .insert((key, window), accumulator(key, &[10, 20]));
            timer_index.register(10);
            timer_index.register(20);
        }
        let mut output = Vec::new();
        let mut timer_context = WindowTimerContext {
            is_merging: false,
            time_domain: WindowTimeDomain::EventTime,
            trigger: &trigger,
            operation: &operation,
            current_watermark: i64::MIN,
            current_processing_time: 20,
            processing_time_timer_index: &mut timer_index,
        };

        assert!(
            fire_due_processing_time_timers_with_index(
                &mut state,
                None,
                &mut timer_context,
                &mut output,
            )
            .is_ok(),
            "all due timers should be processed"
        );

        assert_eq!(fire_count.load(Ordering::Relaxed), 512);
        assert_eq!(output.len(), 512);
        assert!(
            timer_context
                .processing_time_timer_index
                .timers_by_timestamp
                .is_empty()
        );
    }

    struct RescheduleEarlierProcessingTimer(Arc<Mutex<Vec<i64>>>);

    impl WindowTrigger<i32> for RescheduleEarlierProcessingTimer {
        fn on_element(
            &self,
            _value: &i32,
            _timestamp: Option<i64>,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn on_event_time(
            &self,
            _timestamp: i64,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn on_processing_time(
            &self,
            timestamp: i64,
            _window: TimeWindow,
            context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            self.0.lock().unwrap().push(timestamp);
            if timestamp == 20 {
                context.register_processing_time_timer(15);
            }
            Ok(TriggerResult::Continue)
        }
    }

    #[test]
    fn processes_newly_registered_past_due_timer_before_later_deadlines() {
        let fired = Arc::new(Mutex::new(Vec::new()));
        let trigger = RescheduleEarlierProcessingTimer(Arc::clone(&fired));
        let operation = test_window_operation();
        let mut timer_index = ProcessingTimeTimerIndex::default();
        let window = TimeWindow::new(0, 100).unwrap();
        let mut state = WindowNamespaces::from(HashMap::from([(
            (0, window),
            accumulator(0, &[10, 20, 30]),
        )]));
        timer_index.register(10);
        timer_index.register(20);
        timer_index.register(30);
        let mut output = Vec::new();
        let mut timer_context = WindowTimerContext {
            is_merging: false,
            time_domain: WindowTimeDomain::EventTime,
            trigger: &trigger,
            operation: &operation,
            current_watermark: i64::MIN,
            current_processing_time: 30,
            processing_time_timer_index: &mut timer_index,
        };

        assert!(
            fire_due_processing_time_timers_with_index(
                &mut state,
                None,
                &mut timer_context,
                &mut output,
            )
            .is_ok(),
            "all due timers should be processed"
        );

        assert_eq!(*fired.lock().unwrap(), vec![10, 20, 15, 30]);
    }

    struct RescheduleEqualProcessingTimer(Arc<Mutex<Vec<(i64, i64)>>>);

    impl WindowTrigger<i32> for RescheduleEqualProcessingTimer {
        fn on_element(
            &self,
            _value: &i32,
            _timestamp: Option<i64>,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn on_event_time(
            &self,
            _timestamp: i64,
            _window: TimeWindow,
            _context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            Ok(TriggerResult::Continue)
        }

        fn on_processing_time(
            &self,
            timestamp: i64,
            window: TimeWindow,
            context: &mut TriggerContext<'_>,
        ) -> Result<TriggerResult, String> {
            self.0.lock().unwrap().push((window.start(), timestamp));
            if timestamp == 10 {
                context.register_processing_time_timer(20);
            }
            Ok(TriggerResult::Continue)
        }
    }

    #[test]
    fn processes_newly_registered_equal_deadline_by_window_order() {
        let fired = Arc::new(Mutex::new(Vec::new()));
        let trigger = RescheduleEqualProcessingTimer(Arc::clone(&fired));
        let operation = test_window_operation();
        let mut timer_index = ProcessingTimeTimerIndex::default();
        let first_window = TimeWindow::new(0, 10).unwrap();
        let second_window = TimeWindow::new(10, 20).unwrap();
        let mut state = WindowNamespaces::from(HashMap::from([
            ((0, first_window), accumulator(0, &[10])),
            ((1, second_window), accumulator(1, &[20])),
        ]));
        timer_index.register(10);
        timer_index.register(20);
        let mut output = Vec::new();
        let mut timer_context = WindowTimerContext {
            is_merging: false,
            time_domain: WindowTimeDomain::EventTime,
            trigger: &trigger,
            operation: &operation,
            current_watermark: i64::MIN,
            current_processing_time: 20,
            processing_time_timer_index: &mut timer_index,
        };

        assert!(
            fire_due_processing_time_timers_with_index(
                &mut state,
                None,
                &mut timer_context,
                &mut output,
            )
            .is_ok(),
            "all due timers should be processed"
        );

        assert_eq!(*fired.lock().unwrap(), vec![(0, 10), (0, 20), (10, 20)]);
    }

    #[test]
    fn event_time_cleanup_preserves_other_windows_shared_timer_count() {
        let first_window = TimeWindow::new(0, 10).unwrap();
        let second_window = TimeWindow::new(10, 20).unwrap();
        let mut state = WindowNamespaces::from(HashMap::from([
            (('a', first_window), accumulator(0, &[50, 60])),
            (('b', second_window), accumulator(1, &[50])),
        ]));
        for ((_, window), accumulator) in &mut state.active {
            accumulator
                .trigger_state
                .event_time_timers
                .insert(window.max_timestamp());
        }
        let mut timer_index = ProcessingTimeTimerIndex::default();
        timer_index.register(50);
        timer_index.register(50);
        timer_index.register(60);
        let mut output = Vec::<RuntimeEvent>::new();
        let operation = test_window_operation();

        {
            let mut timer_context = WindowTimerContext {
                is_merging: false,
                time_domain: WindowTimeDomain::EventTime,
                trigger: &CleanupDeletesSharedTimer,
                operation: &operation,
                current_watermark: 9,
                current_processing_time: 0,
                processing_time_timer_index: &mut timer_index,
            };
            assert!(
                fire_due_window_timers(
                    &mut state,
                    &mut timer_context,
                    WindowCleanupConfig {
                        allowed_lateness: 0,
                        time_domain: WindowTimeDomain::EventTime,
                    },
                    &mut output,
                )
                .is_ok()
            );
        }

        assert_eq!(state.len(), 2);
        assert!(state.retired.contains_key(&('a', first_window)));
        assert!(state.retired[&('a', first_window)].value.is_none());
        assert_eq!(
            timer_index.timers_by_timestamp,
            BTreeMap::from([(50, 1), (60, 1)])
        );

        {
            let mut timer_context = WindowTimerContext {
                is_merging: false,
                time_domain: WindowTimeDomain::EventTime,
                trigger: &CleanupDeletesSharedTimer,
                operation: &operation,
                current_watermark: 19,
                current_processing_time: 0,
                processing_time_timer_index: &mut timer_index,
            };
            assert!(
                fire_due_window_timers(
                    &mut state,
                    &mut timer_context,
                    WindowCleanupConfig {
                        allowed_lateness: 0,
                        time_domain: WindowTimeDomain::EventTime,
                    },
                    &mut output,
                )
                .is_ok()
            );
        }

        assert_eq!(state.len(), 1);
        assert_eq!(timer_index.timers_by_timestamp, BTreeMap::from([(60, 1)]));

        let mut timer_context = WindowTimerContext {
            is_merging: false,
            time_domain: WindowTimeDomain::EventTime,
            trigger: &CleanupDeletesSharedTimer,
            operation: &operation,
            current_watermark: 19,
            current_processing_time: 60,
            processing_time_timer_index: &mut timer_index,
        };
        assert!(
            fire_due_processing_time_timers_with_index(
                &mut state,
                None,
                &mut timer_context,
                &mut output,
            )
            .is_ok()
        );
        assert!(state.is_empty());
        assert!(timer_index.timers_by_timestamp.is_empty());
    }
}

/// A typed handle to one node in a stream execution environment.
pub struct DataStream<T> {
    environment: ExecutionEnvironment,
    node_id: StreamNodeId,
    value_type: PhantomData<fn() -> T>,
}

/// Identifier for values emitted to an operator side output.
pub struct OutputTag<T> {
    id: Arc<str>,
    value_type: PhantomData<fn() -> T>,
}

impl<T> Clone for OutputTag<T> {
    fn clone(&self) -> Self {
        Self {
            id: Arc::clone(&self.id),
            value_type: PhantomData,
        }
    }
}

impl<T> OutputTag<T> {
    /// Creates a side-output identifier.
    pub fn new(id: impl Into<String>) -> Self {
        Self {
            id: Arc::from(id.into()),
            value_type: PhantomData,
        }
    }

    /// Returns this tag's identifier.
    pub fn id(&self) -> &str {
        &self.id
    }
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

    /// Creates a stream handle for values emitted with `output_tag`.
    ///
    /// If the operator does not emit that tag, the resulting stream contains
    /// no records but still receives the operator's watermarks and statuses.
    /// The side output can have a different value type from the main stream.
    pub fn get_side_output<U>(&self, output_tag: &OutputTag<U>) -> DataStream<U>
    where
        U: Send + Sync + 'static,
    {
        let node_id = self
            .environment
            .lock_graph()
            .add_side_output::<T, U>(self.node_id, output_tag.id().to_owned());
        self.stream_for_node(node_id)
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

    /// Maps each value with a stateful function and preserves its timestamp.
    ///
    /// `factory` creates a fresh function instance for every execution. The
    /// runtime calls `open` once before records, then `close` after processing,
    /// including when record processing fails.
    pub fn map_rich<U, Factory, Function>(&self, factory: Factory) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichMapFunction<T, U>,
    {
        let map: IncrementalFactoryFn = Arc::new(move || {
            Box::new(RichMapOperator::<T, U, Function> {
                function: factory(),
                record_index: 0,
                _types: PhantomData,
            })
        });
        let node_id = self
            .environment
            .lock_graph()
            .add_rich_map::<T, U>(self.node_id, map);
        self.stream_for_node(node_id)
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

    /// Maps each input value to zero or more outputs, returning an execution
    /// error if the mapper rejects a record. Every emitted record keeps the
    /// input timestamp.
    pub fn try_flat_map<U, F, I, E>(&self, mapper: F) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F: Fn(&T) -> Result<I, E> + Send + Sync + 'static,
        I: IntoIterator<Item = U>,
        E: fmt::Display,
    {
        let flat_map: FlatMapFn = Arc::new(move |record| {
            let input = typed_value::<T>(record)?;
            mapper(input)
                .map(|values| {
                    values
                        .into_iter()
                        .map(|value| Arc::new(value) as SharedValue)
                        .collect()
                })
                .map_err(|error| error.to_string())
        });
        let node_id = self
            .environment
            .lock_graph()
            .add_flat_map::<T, U>(self.node_id, flat_map);
        self.stream_for_node(node_id)
    }

    /// Maps values to zero or more outputs with a stateful function.
    ///
    /// `factory` creates a fresh function instance for every execution. Every
    /// emitted record keeps the input timestamp. The runtime calls `open`
    /// before processing and `close` after processing, including on failures.
    pub fn flat_map_rich<U, Factory, Function>(&self, factory: Factory) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichFlatMapFunction<T, U>,
    {
        let flat_map: IncrementalFactoryFn = Arc::new(move || {
            Box::new(RichFlatMapOperator::<T, U, Function> {
                function: factory(),
                record_index: 0,
                _types: PhantomData,
            })
        });
        let node_id = self
            .environment
            .lock_graph()
            .add_rich_flat_map::<T, U>(self.node_id, flat_map);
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

    /// Keeps values for which the fallible predicate returns `true`.
    ///
    /// If the predicate returns an error, execution stops and reports the
    /// failing operator and record index. Kept records retain their timestamp.
    pub fn try_filter<F, E>(&self, predicate: F) -> DataStream<T>
    where
        F: Fn(&T) -> Result<bool, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let filter: FilterFn = Arc::new(move |record| {
            let input = typed_value::<T>(record)?;
            predicate(input).map_err(|error| error.to_string())
        });
        let node_id = self
            .environment
            .lock_graph()
            .add_filter::<T>(self.node_id, filter);
        self.stream_for_node(node_id)
    }

    /// Filters values with a stateful function that has per-execution lifecycle hooks.
    ///
    /// `factory` creates a fresh function instance for every execution. The
    /// runtime calls `open` before processing and `close` after processing,
    /// including on failures. Kept records retain their timestamp.
    pub fn filter_rich<Factory, Function>(&self, factory: Factory) -> DataStream<T>
    where
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichFilterFunction<T>,
    {
        let filter: IncrementalFactoryFn = Arc::new(move || {
            Box::new(RichFilterOperator::<T, Function> {
                function: factory(),
                record_index: 0,
                _value_type: PhantomData,
            })
        });
        let node_id = self
            .environment
            .lock_graph()
            .add_rich_filter::<T>(self.node_id, filter);
        self.stream_for_node(node_id)
    }

    /// Groups records using a selector and returns a keyed stream.
    pub fn key_by<K, F>(&self, selector: F) -> KeyedStream<K, T>
    where
        K: Send + Sync + 'static,
        F: Fn(&T) -> K + Send + Sync + 'static,
    {
        self.try_key_by(move |value| Ok::<K, Infallible>(selector(value)))
    }

    /// Groups records using a selector that can fail while processing a record.
    pub fn try_key_by<K, F, E>(&self, selector: F) -> KeyedStream<K, T>
    where
        K: Send + Sync + 'static,
        F: Fn(&T) -> Result<K, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let key_selector: MapFn = Arc::new(move |record| {
            let value = typed_arc::<T>(record)?;
            let key = selector(value.as_ref()).map_err(|error| error.to_string())?;
            Ok(Arc::new(KeyedValue {
                key,
                value,
                key_group: None,
                subtask: 0,
            }) as SharedValue)
        });
        let node_id = self
            .environment
            .lock_graph()
            .add_key_by::<T, KeyedValue<K, T>>(
                self.node_id,
                type_name::<KeyedValue<K, T>>(),
                key_selector,
            );
        KeyedStream {
            stream: self.stream_for_node(node_id),
        }
    }

    /// Merges this stream with streams from the same environment.
    ///
    /// The bounded runtime merges input events in deterministic round-robin
    /// order. The polling runtime checks independent sources round-robin and
    /// forwards available events; both combine watermarks across active inputs.
    /// The source stream is first. Passing no other streams returns a clone of
    /// this handle without adding a graph node.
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
    /// the environment executes. If execution fails, emitted values remain in
    /// the handle.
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
    /// If execution fails, records emitted before the failure remain in the handle.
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

    fn map_shared<U, F>(&self, mapper: F) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F: Fn(&T) -> Arc<U> + Send + Sync + 'static,
    {
        let map: MapFn = Arc::new(move |record| {
            let input = typed_value::<T>(record)?;
            Ok(mapper(input) as SharedValue)
        });
        self.add_map(map)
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

fn typed_arc<T: Send + Sync + 'static>(record: &RuntimeRecord) -> Result<Arc<T>, String> {
    Arc::clone(&record.value).downcast::<T>().map_err(|_| {
        format!(
            "runtime value does not match expected type {}",
            type_name::<T>()
        )
    })
}

fn rich_output(events: Vec<RuntimeEvent>) -> IncrementalOutput {
    IncrementalOutput {
        output: OperatorOutput::main(events),
        current_processing_time: i64::MIN,
        next_processing_time_timer: None,
    }
}

fn rich_input<T: 'static>(record: &RuntimeRecord, record_index: usize) -> Result<&T, BatchError> {
    record
        .value
        .as_ref()
        .downcast_ref::<T>()
        .ok_or_else(|| BatchError {
            record_index: Some(record_index),
            message: format!(
                "runtime value does not match expected type {}",
                type_name::<T>()
            ),
        })
}

struct RichMapOperator<T, U, F> {
    function: F,
    record_index: usize,
    _types: PhantomData<fn(&T) -> U>,
}

impl<T, U, F> IncrementalOperator for RichMapOperator<T, U, F>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: RichMapFunction<T, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        let output = match event {
            RuntimeEvent::Record(record) => {
                let input = rich_input::<T>(record, self.record_index)?;
                let value = self.function.map(input).map_err(|message| BatchError {
                    record_index: Some(self.record_index),
                    message,
                })?;
                self.record_index += 1;
                RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), record.timestamp))
            }
            event => event.clone(),
        };
        Ok(rich_output(vec![output]))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }

    fn current_processing_time(&self) -> i64 {
        i64::MIN
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        None
    }
}

struct RichFlatMapOperator<T, U, F> {
    function: F,
    record_index: usize,
    _types: PhantomData<fn(&T) -> U>,
}

impl<T, U, F> IncrementalOperator for RichFlatMapOperator<T, U, F>
where
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: RichFlatMapFunction<T, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        let output = match event {
            RuntimeEvent::Record(record) => {
                let input = rich_input::<T>(record, self.record_index)?;
                let values = self
                    .function
                    .flat_map(input)
                    .map_err(|message| BatchError {
                        record_index: Some(self.record_index),
                        message,
                    })?;
                self.record_index += 1;
                values
                    .into_iter()
                    .map(|value| {
                        RuntimeEvent::Record(RuntimeRecord::new(Arc::new(value), record.timestamp))
                    })
                    .collect()
            }
            event => vec![event.clone()],
        };
        Ok(rich_output(output))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }

    fn current_processing_time(&self) -> i64 {
        i64::MIN
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        None
    }
}

struct RichFilterOperator<T, F> {
    function: F,
    record_index: usize,
    _value_type: PhantomData<fn(&T)>,
}

impl<T, F> IncrementalOperator for RichFilterOperator<T, F>
where
    T: Send + Sync + 'static,
    F: RichFilterFunction<T>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        let output = match event {
            RuntimeEvent::Record(record) => {
                let input = rich_input::<T>(record, self.record_index)?;
                let keep = self.function.filter(input).map_err(|message| BatchError {
                    record_index: Some(self.record_index),
                    message,
                })?;
                self.record_index += 1;
                if keep {
                    vec![event.clone()]
                } else {
                    Vec::new()
                }
            }
            event => vec![event.clone()],
        };
        Ok(rich_output(output))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }

    fn current_processing_time(&self) -> i64 {
        i64::MIN
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        None
    }
}

struct KeyedValue<K, T> {
    key: K,
    value: Arc<T>,
    key_group: Option<usize>,
    subtask: usize,
}

struct KeyedRichMapAdapter<K, T, F> {
    function: F,
    _types: PhantomData<fn(&K, &T)>,
}

impl<K, T, U, F> RichMapFunction<KeyedValue<K, T>, U> for KeyedRichMapAdapter<K, T, F>
where
    K: Send + Sync + 'static,
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: RichMapFunction<T, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn map(&mut self, value: &KeyedValue<K, T>) -> Result<U, String> {
        self.function.map(value.value.as_ref())
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }
}

struct KeyedRichFlatMapAdapter<K, T, F> {
    function: F,
    _types: PhantomData<fn(&K, &T)>,
}

impl<K, T, U, F> RichFlatMapFunction<KeyedValue<K, T>, U> for KeyedRichFlatMapAdapter<K, T, F>
where
    K: Send + Sync + 'static,
    T: Send + Sync + 'static,
    U: Send + Sync + 'static,
    F: RichFlatMapFunction<T, U>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn flat_map(&mut self, value: &KeyedValue<K, T>) -> Result<Vec<U>, String> {
        self.function.flat_map(value.value.as_ref())
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }
}

struct KeyedRichFilterAdapter<K, T, F> {
    function: F,
    _types: PhantomData<fn(&K, &T)>,
}

impl<K, T, F> RichFilterFunction<KeyedValue<K, T>> for KeyedRichFilterAdapter<K, T, F>
where
    K: Send + Sync + 'static,
    T: Send + Sync + 'static,
    F: RichFilterFunction<T>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn filter(&mut self, value: &KeyedValue<K, T>) -> Result<bool, String> {
        self.function.filter(value.value.as_ref())
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }
}

struct RichKeyedReduceOperator<K, T, F> {
    function: F,
    state: HashMap<(usize, Option<usize>, K), Arc<T>>,
    record_index: usize,
    _value_type: PhantomData<fn() -> T>,
}

impl<K, T, F> IncrementalOperator for RichKeyedReduceOperator<K, T, F>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
    F: RichReduceFunction<T>,
{
    fn open(&mut self) -> Result<(), String> {
        self.function.open()
    }

    fn process_event(&mut self, event: &RuntimeEvent) -> Result<IncrementalOutput, BatchError> {
        let output = match event {
            RuntimeEvent::Record(record) => {
                let keyed = rich_input::<KeyedValue<K, T>>(record, self.record_index)?;
                let state_key = (keyed.subtask, keyed.key_group, keyed.key.clone());
                let aggregate = match self.state.get_mut(&state_key) {
                    Some(previous) => {
                        let aggregate = Arc::new(
                            self.function
                                .reduce(previous.as_ref(), keyed.value.as_ref())
                                .map_err(|message| BatchError {
                                    record_index: Some(self.record_index),
                                    message,
                                })?,
                        );
                        *previous = Arc::clone(&aggregate);
                        aggregate
                    }
                    None => {
                        let aggregate = Arc::clone(&keyed.value);
                        self.state.insert(state_key, Arc::clone(&aggregate));
                        aggregate
                    }
                };
                self.record_index += 1;
                vec![RuntimeEvent::Record(RuntimeRecord::new(
                    aggregate,
                    record.timestamp,
                ))]
            }
            event => vec![event.clone()],
        };
        Ok(rich_output(output))
    }

    fn on_processing_time(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn finish(&mut self) -> Result<IncrementalOutput, BatchError> {
        Ok(rich_output(Vec::new()))
    }

    fn close(&mut self) -> Result<(), String> {
        self.function.close()
    }

    fn current_processing_time(&self) -> i64 {
        i64::MIN
    }

    fn next_processing_time_timer(&self) -> Option<i64> {
        None
    }
}

/// A stream whose records have been grouped by a selected key.
pub struct KeyedStream<K, T> {
    stream: DataStream<KeyedValue<K, T>>,
}

impl<K, T> Clone for KeyedStream<K, T> {
    fn clone(&self) -> Self {
        Self {
            stream: self.stream.clone(),
        }
    }
}

impl<K, T> KeyedStream<K, T>
where
    K: Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    /// Maps keyed values and returns an unkeyed stream of the outputs.
    pub fn map<U, F>(&self, mapper: F) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F: Fn(&T) -> U + Send + Sync + 'static,
    {
        self.stream.map(move |keyed| mapper(keyed.value.as_ref()))
    }

    /// Maps keyed values with a fallible function.
    pub fn try_map<U, F, E>(&self, mapper: F) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F: Fn(&T) -> Result<U, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        self.stream
            .try_map(move |keyed| mapper(keyed.value.as_ref()))
    }

    /// Maps keyed values with a stateful function and per-execution lifecycle.
    pub fn map_rich<U, Factory, Function>(&self, factory: Factory) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichMapFunction<T, U>,
    {
        self.stream
            .map_rich(move || KeyedRichMapAdapter::<K, T, Function> {
                function: factory(),
                _types: PhantomData,
            })
    }

    /// Maps each keyed value to zero or more outputs.
    pub fn flat_map<U, F, I>(&self, mapper: F) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F: Fn(&T) -> I + Send + Sync + 'static,
        I: IntoIterator<Item = U>,
    {
        self.stream
            .flat_map(move |keyed| mapper(keyed.value.as_ref()))
    }

    /// Maps each keyed value to zero or more outputs with a fallible function.
    pub fn try_flat_map<U, F, I, E>(&self, mapper: F) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        F: Fn(&T) -> Result<I, E> + Send + Sync + 'static,
        I: IntoIterator<Item = U>,
        E: fmt::Display,
    {
        self.stream
            .try_flat_map(move |keyed| mapper(keyed.value.as_ref()))
    }

    /// Maps keyed values to zero or more outputs with a stateful function.
    pub fn flat_map_rich<U, Factory, Function>(&self, factory: Factory) -> DataStream<U>
    where
        U: Send + Sync + 'static,
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichFlatMapFunction<T, U>,
    {
        self.stream
            .flat_map_rich(move || KeyedRichFlatMapAdapter::<K, T, Function> {
                function: factory(),
                _types: PhantomData,
            })
    }

    /// Keeps keyed values for which the predicate returns `true`.
    pub fn filter<F>(&self, predicate: F) -> DataStream<T>
    where
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        self.stream
            .filter(move |keyed| predicate(keyed.value.as_ref()))
            .map_shared(|keyed| Arc::clone(&keyed.value))
    }

    /// Keeps keyed values for which the fallible predicate returns `true`.
    pub fn try_filter<F, E>(&self, predicate: F) -> DataStream<T>
    where
        F: Fn(&T) -> Result<bool, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        self.stream
            .try_filter(move |keyed| predicate(keyed.value.as_ref()))
            .map_shared(|keyed| Arc::clone(&keyed.value))
    }

    /// Filters keyed values with a stateful function and per-execution lifecycle.
    pub fn filter_rich<Factory, Function>(&self, factory: Factory) -> DataStream<T>
    where
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichFilterFunction<T>,
    {
        self.stream
            .filter_rich(move || KeyedRichFilterAdapter::<K, T, Function> {
                function: factory(),
                _types: PhantomData,
            })
            .map_shared(|keyed| Arc::clone(&keyed.value))
    }

    /// Returns the graph node that applies the key selector.
    pub const fn node_id(&self) -> StreamNodeId {
        self.stream.node_id
    }

    /// Adds a terminal sink that receives both the selected key and its value.
    pub fn sink<F, E>(&self, sink: F) -> DataStreamSink
    where
        F: Fn(&K, &T) -> Result<(), E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        self.stream
            .sink(move |record| sink(&record.key, record.value.as_ref()))
    }
}

impl<K, T> KeyedStream<K, T>
where
    K: Clone + Eq + Hash + Send + Sync + 'static,
    T: Send + Sync + 'static,
{
    /// Assigns each key group to a subtask for keyed state in the local runtime.
    ///
    /// `key_hash` must return the same 32-bit hash for equal keys. The local
    /// executor tags records with their key group and owner subtask, then keeps
    /// keyed reduce and window state under that owner. It does not start worker
    /// threads or serialize records across a network.
    pub fn partition_by_key_groups<H>(
        &self,
        partitioning: KeyGroupPartitioning,
        key_hash: H,
    ) -> Self
    where
        H: Fn(&K) -> i32 + Send + Sync + 'static,
    {
        let assign_subtask: MapFn = Arc::new(move |record| {
            let keyed = typed_value::<KeyedValue<K, T>>(record)?;
            let hash = key_hash(&keyed.key);
            let assignment = partitioning.assignment_for_hash(hash);
            Ok(Arc::new(KeyedValue {
                key: keyed.key.clone(),
                value: Arc::clone(&keyed.value),
                key_group: Some(assignment.key_group()),
                subtask: assignment.subtask(),
            }) as SharedValue)
        });
        let node_id = self
            .stream
            .environment
            .lock_graph()
            .add_key_group_partition::<KeyedValue<K, T>, KeyedValue<K, T>>(
                self.stream.node_id,
                type_name::<KeyedValue<K, T>>(),
                partitioning.parallelism(),
                partitioning.max_parallelism(),
                assign_subtask,
            );
        Self {
            stream: self.stream.stream_for_node(node_id),
        }
    }

    /// Reduces values independently for each key.
    ///
    /// The reducer emits an updated aggregate for every input record. Its state
    /// is local to one execution and starts empty when the environment runs
    /// again.
    pub fn reduce<F>(&self, reducer: F) -> DataStream<T>
    where
        F: Fn(&T, &T) -> T + Send + Sync + 'static,
    {
        self.try_reduce(move |previous, current| Ok::<T, Infallible>(reducer(previous, current)))
    }

    /// Reduces values independently for each key with a fallible reducer.
    ///
    /// The error identifies the input record that failed. Successful records
    /// emit an updated aggregate immediately in input order.
    pub fn try_reduce<F, E>(&self, reducer: F) -> DataStream<T>
    where
        F: Fn(&T, &T) -> Result<T, E> + Send + Sync + 'static,
        E: fmt::Display,
    {
        let reducer: ReducerFn<T> = Arc::new(move |previous, current| {
            reducer(previous, current).map_err(|error| error.to_string())
        });
        let reduce: IncrementalFactoryFn = Arc::new(move || {
            let reducer = Arc::clone(&reducer);
            let mut state = HashMap::<(usize, Option<usize>, K), Arc<T>>::new();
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
                            let aggregate = match state.get_mut(&state_key) {
                                Some(previous) => {
                                    let aggregate = Arc::new(
                                        reducer(previous.as_ref(), keyed.value.as_ref()).map_err(
                                            |message| BatchError {
                                                record_index: Some(record_index),
                                                message,
                                            },
                                        )?,
                                    );
                                    *previous = Arc::clone(&aggregate);
                                    aggregate
                                }
                                None => {
                                    let aggregate = Arc::clone(&keyed.value);
                                    state.insert(state_key, Arc::clone(&aggregate));
                                    aggregate
                                }
                            };
                            output.push(RuntimeEvent::Record(RuntimeRecord::new(
                                aggregate,
                                record.timestamp,
                            )));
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
            Box::new(ClosureIncrementalOperator::new(process))
        });
        let node_id = self
            .stream
            .environment
            .lock_graph()
            .add_reduce::<KeyedValue<K, T>, T>(
                self.stream.node_id,
                type_name::<KeyedValue<K, T>>(),
                reduce,
            );
        self.stream.stream_for_node(node_id)
    }

    /// Reduces values independently for each key with a stateful function.
    ///
    /// The factory creates a fresh reducer for every execution. The first
    /// value for each key starts its aggregate; `reduce` combines later values
    /// in input order. The reducer's own mutable state is shared across keys.
    /// Lifecycle hooks run around processing in bounded and polling graphs.
    pub fn reduce_rich<Factory, Function>(&self, factory: Factory) -> DataStream<T>
    where
        Factory: Fn() -> Function + Send + Sync + 'static,
        Function: RichReduceFunction<T>,
    {
        let reduce: IncrementalFactoryFn = Arc::new(move || {
            Box::new(RichKeyedReduceOperator::<K, T, Function> {
                function: factory(),
                state: HashMap::new(),
                record_index: 0,
                _value_type: PhantomData,
            })
        });
        let node_id = self
            .stream
            .environment
            .lock_graph()
            .add_reduce::<KeyedValue<K, T>, T>(
                self.stream.node_id,
                type_name::<KeyedValue<K, T>>(),
                reduce,
            );
        self.stream.stream_for_node(node_id)
    }

    /// Emits the current minimum value for each key after every input.
    ///
    /// `first` keeps the earlier value when selected values compare equal;
    /// otherwise the latest value wins ties. The selector is called for every
    /// input record.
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

    /// Emits the current maximum value for each key after every input.
    ///
    /// `first` keeps the earlier value when selected values compare equal;
    /// otherwise the latest value wins ties. The selector is called for every
    /// input record.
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

    /// Fallibly emits the current minimum value for each key after every input.
    ///
    /// Selector errors fail the operator and include the input record index.
    /// `first` keeps the earlier value when selected values compare equal;
    /// otherwise the latest value wins ties.
    pub fn try_min_by<F, Order, E>(&self, selector: F, first: bool) -> DataStream<T>
    where
        Order: Ord + Send + 'static,
        E: fmt::Display,
        F: Fn(&T) -> Result<Order, E> + Send + Sync + 'static,
    {
        self.extremum_by(selector, first, false)
    }

    /// Fallibly emits the current maximum value for each key after every input.
    ///
    /// Selector errors fail the operator and include the input record index.
    /// `first` keeps the earlier value when selected values compare equal;
    /// otherwise the latest value wins ties.
    pub fn try_max_by<F, Order, E>(&self, selector: F, first: bool) -> DataStream<T>
    where
        Order: Ord + Send + 'static,
        E: fmt::Display,
        F: Fn(&T) -> Result<Order, E> + Send + Sync + 'static,
    {
        self.extremum_by(selector, first, true)
    }

    fn extremum_by<F, Order, E>(&self, selector: F, first: bool, maximum: bool) -> DataStream<T>
    where
        Order: Ord + Send + 'static,
        E: fmt::Display,
        F: Fn(&T) -> Result<Order, E> + Send + Sync + 'static,
    {
        let selector = Arc::new(selector);
        let reduce: IncrementalFactoryFn = Arc::new(move || {
            let selector = Arc::clone(&selector);
            let mut state = HashMap::<(usize, Option<usize>, K), (Arc<T>, Order)>::new();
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
                            let order =
                                selector(keyed.value.as_ref()).map_err(|error| BatchError {
                                    record_index: Some(record_index),
                                    message: error.to_string(),
                                })?;
                            let state_key = (keyed.subtask, keyed.key_group, keyed.key.clone());
                            let value = match state.entry(state_key) {
                                Entry::Vacant(entry) => {
                                    entry.insert((Arc::clone(&keyed.value), order));
                                    Arc::clone(&keyed.value)
                                }
                                Entry::Occupied(mut entry) => {
                                    let ordering = order.cmp(&entry.get().1);
                                    let select_current = if maximum {
                                        ordering.is_gt() || (ordering.is_eq() && !first)
                                    } else {
                                        ordering.is_lt() || (ordering.is_eq() && !first)
                                    };
                                    if select_current {
                                        entry.insert((Arc::clone(&keyed.value), order));
                                        Arc::clone(&keyed.value)
                                    } else {
                                        Arc::clone(&entry.get().0)
                                    }
                                }
                            };
                            output.push(RuntimeEvent::Record(RuntimeRecord::new(
                                value,
                                record.timestamp,
                            )));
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
            Box::new(ClosureIncrementalOperator::new(process))
        });
        let node_id = self
            .stream
            .environment
            .lock_graph()
            .add_reduce::<KeyedValue<K, T>, T>(
                self.stream.node_id,
                type_name::<KeyedValue<K, T>>(),
                reduce,
            );
        self.stream.stream_for_node(node_id)
    }

    /// Groups keyed records into event-time or global windows.
    pub fn window<A, W: Window>(&self, assigner: A) -> WindowedStream<K, T, A, W>
    where
        A: EventTimeWindowAssigner<T, W>,
    {
        let trigger = assigner.default_trigger();
        let assigner = EventTimeAssignerAdapter(assigner);
        WindowedStream {
            stream: self.stream.clone(),
            assigner: Arc::new(assigner),
            stagger: WindowStagger::Aligned,
            trigger,
            allowed_lateness: 0,
            late_output_tag: None,
            key_type: PhantomData,
            assigner_type: PhantomData,
        }
    }

    /// Groups keyed records into processing-time windows.
    ///
    /// Window assignment uses the execution environment's processing-time
    /// clock, even when input records have event-time timestamps. The default
    /// trigger fires at the window's maximum timestamp. Bounded inputs sample
    /// timers at normal input and completion checkpoints; they do not wait for
    /// a future deadline. Polling sources wait until pending processing-time
    /// timers are due.
    pub fn processing_time_window<A, W: Window>(&self, assigner: A) -> WindowedStream<K, T, A, W>
    where
        A: ProcessingTimeWindowAssigner<T, W>,
    {
        WindowedStream {
            stream: self.stream.clone(),
            assigner: Arc::new(assigner),
            stagger: WindowStagger::Aligned,
            trigger: Arc::new(DefaultProcessingTimeTrigger),
            allowed_lateness: 0,
            late_output_tag: None,
            key_type: PhantomData,
            assigner_type: PhantomData,
        }
    }

    /// Groups keyed records into sessions with a gap extracted from each value.
    pub fn window_with_dynamic_session_gap<F>(
        &self,
        gap_extractor: F,
    ) -> WindowedStream<K, T, DynamicEventTimeSessionWindows<T, F>>
    where
        F: Fn(&T) -> Duration + Send + Sync + 'static,
    {
        self.window(EventTimeSessionWindows::with_dynamic_gap::<T, F>(
            gap_extractor,
        ))
    }
}

/// Assigns an input value and timestamp to event-time or global windows.
pub trait EventTimeWindowAssigner<T, W: Window = TimeWindow>: Send + Sync + 'static {
    /// Returns the time domain controlling window lifetime.
    ///
    /// Global assigners return `Global`; processing-time assigners implement
    /// `WindowAssigner` instead.
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::EventTime
    }

    /// Returns all windows containing the input, or a timestamp/bounds error.
    fn assign_windows(&self, value: &T, timestamp: Option<i64>) -> Result<Vec<W>, WindowError>;

    /// Replaces `windows` with the assignment, reusing its allocation when supported.
    fn assign_windows_into(
        &self,
        value: &T,
        timestamp: Option<i64>,
        windows: &mut Vec<W>,
    ) -> Result<(), WindowError> {
        windows.clear();
        windows.extend(self.assign_windows(value, timestamp)?);
        Ok(())
    }

    /// Assigns one window directly when this assigner always produces one.
    fn assign_single_window(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
    ) -> Option<Result<W, WindowError>> {
        None
    }

    /// Creates the default trigger used with this assigner.
    fn default_trigger(&self) -> Arc<dyn WindowTrigger<T, W>> {
        match self.time_domain() {
            WindowTimeDomain::EventTime => Arc::new(DefaultEventTimeTrigger),
            WindowTimeDomain::ProcessingTime => Arc::new(DefaultProcessingTimeTrigger),
            WindowTimeDomain::Global => Arc::new(NeverTrigger),
        }
    }

    /// Assigns windows using an optional tumbling-window staggering policy.
    ///
    /// Assigners that do not support tumbling-window staggering use their
    /// ordinary assignment behavior.
    fn assign_windows_with_stagger(
        &self,
        value: &T,
        timestamp: Option<i64>,
        _stagger: WindowStagger,
        _current_processing_time: i64,
        _random_sample: u64,
    ) -> Result<Vec<W>, WindowError> {
        self.assign_windows(value, timestamp)
    }

    /// Replaces `windows` with the staggered assignment, reusing its allocation when supported.
    fn assign_windows_with_stagger_into(
        &self,
        value: &T,
        timestamp: Option<i64>,
        stagger: WindowStagger,
        current_processing_time: i64,
        random_sample: u64,
        windows: &mut Vec<W>,
    ) -> Result<(), WindowError> {
        windows.clear();
        windows.extend(self.assign_windows_with_stagger(
            value,
            timestamp,
            stagger,
            current_processing_time,
            random_sample,
        )?);
        Ok(())
    }

    /// Returns whether this assigner merges windows per key.
    fn is_merging(&self) -> bool {
        false
    }

    /// Returns the result of merging `candidate` with `existing`, if the
    /// assigner's policy combines them.
    ///
    /// The runtime checks existing windows in their `Ord` order and repeats the
    /// scan when a merge expands the candidate. For `TimeWindow`, this is
    /// start/end order. Assigners can override this method to define a custom
    /// policy. The default uses [`Window::merge`], which combines overlapping
    /// or boundary-adjacent time windows into their covering window. When the
    /// assigned window is still active, merging it into a window whose cleanup
    /// time has passed is rejected as an operator error. Already-late assigned
    /// windows continue through the late-data path.
    /// Equal window identities always share state, even if this policy returns
    /// `None`. Reusing a single unchanged window does not invoke merge hooks.
    fn merge_window(&self, candidate: W, existing: W) -> Option<W> {
        candidate.merge(&existing)
    }
}

/// Assigns every record for a key to a single global window.
///
/// Global windows retain their state regardless of watermarks and do not
/// classify records as late. By default they never fire. Use a custom trigger
/// or [`Self::with_end_of_stream_trigger`] to emit results.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct GlobalWindows {
    end_of_stream: bool,
}

impl GlobalWindows {
    /// Creates a global assigner whose default trigger never fires.
    pub const fn new() -> Self {
        Self {
            end_of_stream: false,
        }
    }

    /// Creates a global assigner that emits when the terminal `MAX` watermark arrives.
    pub const fn with_end_of_stream_trigger() -> Self {
        Self {
            end_of_stream: true,
        }
    }
}

impl<T> EventTimeWindowAssigner<T, GlobalWindow> for GlobalWindows
where
    T: Send + Sync + 'static,
{
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::Global
    }

    fn assign_windows(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
    ) -> Result<Vec<GlobalWindow>, WindowError> {
        Ok(vec![GlobalWindow::new()])
    }

    fn assign_single_window(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
    ) -> Option<Result<GlobalWindow, WindowError>> {
        Some(Ok(GlobalWindow::new()))
    }

    fn default_trigger(&self) -> Arc<dyn WindowTrigger<T, GlobalWindow>> {
        if self.end_of_stream {
            Arc::new(EndOfStreamTrigger)
        } else {
            Arc::new(NeverTrigger)
        }
    }
}

/// The time basis and lifetime of an assigned window.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum WindowTimeDomain {
    /// Assigns windows from record timestamps and cleans them up by watermark.
    EventTime,
    /// Assigns windows from the operator clock and cleans them up by timer.
    ProcessingTime,
    /// Retains global windows without implicit lateness or cleanup timers.
    Global,
}

enum AssignedWindowIter<'a, W> {
    Single(Option<W>),
    Many(std::vec::Drain<'a, W>),
}

impl<W> Iterator for AssignedWindowIter<'_, W> {
    type Item = W;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(window) => window.take(),
            Self::Many(windows) => windows.next(),
        }
    }
}

/// Runtime interface for assigning windows and choosing their time domain.
///
/// Event-time assigners use [`EventTimeWindowAssigner`] and are adapted by
/// [`KeyedStream::window`]. Implement this trait and
/// [`ProcessingTimeWindowAssigner`] to add a custom processing-time assigner.
pub trait WindowAssigner<T, W: Window = TimeWindow>: Send + Sync + 'static {
    /// Returns which runtime clock controls assignment and cleanup.
    fn time_domain(&self) -> WindowTimeDomain;

    /// Assigns windows using the event timestamp or current processing time.
    ///
    /// Event-time assigners should implement [`EventTimeWindowAssigner`]; this
    /// method is primarily for custom processing-time assigners.
    fn assign_windows_at(
        &self,
        value: &T,
        event_timestamp: Option<i64>,
        current_processing_time: i64,
        stagger_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
    ) -> Result<Vec<W>, WindowError>;

    /// Replaces `windows` with the assignment, reusing its allocation when supported.
    // This mirrors `assign_windows_at` and adds the reusable output buffer.
    #[allow(clippy::too_many_arguments)]
    fn assign_windows_into_at(
        &self,
        value: &T,
        event_timestamp: Option<i64>,
        current_processing_time: i64,
        stagger_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
        windows: &mut Vec<W>,
    ) -> Result<(), WindowError> {
        windows.clear();
        windows.extend(self.assign_windows_at(
            value,
            event_timestamp,
            current_processing_time,
            stagger_processing_time,
            stagger,
            random_sample,
        )?);
        Ok(())
    }

    /// Assigns one window without allocating a vector when possible.
    fn assign_single_window_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        _current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
    ) -> Option<Result<W, WindowError>> {
        None
    }

    /// Returns whether this assigner merges windows per key.
    fn is_merging(&self) -> bool {
        false
    }

    /// Returns the result of merging `candidate` with `existing`, if supported.
    /// When the assigned window is still active, merging it into a window
    /// whose cleanup time has passed is rejected as an operator error.
    /// Equal window identities share state even if this policy returns `None`;
    /// reusing one unchanged window does not invoke merge hooks.
    fn merge_window(&self, candidate: W, existing: W) -> Option<W> {
        candidate.merge(&existing)
    }
}

/// Marks a window assigner as using processing time.
pub trait ProcessingTimeWindowAssigner<T, W: Window = TimeWindow>: WindowAssigner<T, W> {}

struct EventTimeAssignerAdapter<A>(A);

impl<T, A, W: Window> WindowAssigner<T, W> for EventTimeAssignerAdapter<A>
where
    A: EventTimeWindowAssigner<T, W>,
{
    fn time_domain(&self) -> WindowTimeDomain {
        EventTimeWindowAssigner::time_domain(&self.0)
    }

    fn assign_windows_at(
        &self,
        value: &T,
        event_timestamp: Option<i64>,
        _current_processing_time: i64,
        stagger_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
    ) -> Result<Vec<W>, WindowError> {
        if stagger == WindowStagger::Aligned
            || !matches!(event_timestamp, Some(timestamp) if timestamp != i64::MIN)
        {
            EventTimeWindowAssigner::assign_windows(&self.0, value, event_timestamp)
        } else {
            EventTimeWindowAssigner::assign_windows_with_stagger(
                &self.0,
                value,
                event_timestamp,
                stagger,
                stagger_processing_time,
                random_sample,
            )
        }
    }

    fn assign_windows_into_at(
        &self,
        value: &T,
        event_timestamp: Option<i64>,
        _current_processing_time: i64,
        stagger_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
        windows: &mut Vec<W>,
    ) -> Result<(), WindowError> {
        if stagger == WindowStagger::Aligned
            || !matches!(event_timestamp, Some(timestamp) if timestamp != i64::MIN)
        {
            EventTimeWindowAssigner::assign_windows_into(&self.0, value, event_timestamp, windows)
        } else {
            EventTimeWindowAssigner::assign_windows_with_stagger_into(
                &self.0,
                value,
                event_timestamp,
                stagger,
                stagger_processing_time,
                random_sample,
                windows,
            )
        }
    }

    fn assign_single_window_at(
        &self,
        value: &T,
        event_timestamp: Option<i64>,
        _current_processing_time: i64,
        _stagger_processing_time: i64,
        stagger: WindowStagger,
        _random_sample: u64,
    ) -> Option<Result<W, WindowError>> {
        if stagger == WindowStagger::Aligned
            || !matches!(event_timestamp, Some(timestamp) if timestamp != i64::MIN)
        {
            EventTimeWindowAssigner::assign_single_window(&self.0, value, event_timestamp)
        } else {
            None
        }
    }

    fn is_merging(&self) -> bool {
        EventTimeWindowAssigner::is_merging(&self.0)
    }

    fn merge_window(&self, candidate: W, existing: W) -> Option<W> {
        EventTimeWindowAssigner::merge_window(&self.0, candidate, existing)
    }
}

impl<T> WindowAssigner<T> for TumblingProcessingTimeWindows {
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }

    fn assign_windows_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        stagger_processing_time: i64,
        stagger: WindowStagger,
        random_sample: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        let window = if stagger == WindowStagger::Aligned {
            self.assign_window(current_processing_time)?
        } else {
            self.assign_window_with_stagger_at(
                current_processing_time,
                stagger_processing_time,
                stagger,
                random_sample,
            )?
        };
        Ok(vec![window])
    }

    fn assign_single_window_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        stagger: WindowStagger,
        _random_sample: u64,
    ) -> Option<Result<TimeWindow, WindowError>> {
        (stagger == WindowStagger::Aligned).then(|| self.assign_window(current_processing_time))
    }
}

impl<T> ProcessingTimeWindowAssigner<T> for TumblingProcessingTimeWindows {}

impl<T> WindowAssigner<T> for SlidingProcessingTimeWindows {
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }

    fn assign_windows_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_windows(current_processing_time)
    }

    fn assign_windows_into_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
        windows: &mut Vec<TimeWindow>,
    ) -> Result<(), WindowError> {
        self.assign_windows_into(current_processing_time, windows)
    }
}

impl<T> ProcessingTimeWindowAssigner<T> for SlidingProcessingTimeWindows {}

impl<T> EventTimeWindowAssigner<T> for TumblingEventTimeWindows {
    fn assign_windows(
        &self,
        _value: &T,
        timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_window(timestamp).map(|window| vec![window])
    }

    fn assign_single_window(
        &self,
        _value: &T,
        timestamp: Option<i64>,
    ) -> Option<Result<TimeWindow, WindowError>> {
        Some(self.assign_window(timestamp))
    }

    fn assign_windows_with_stagger(
        &self,
        _value: &T,
        timestamp: Option<i64>,
        stagger: WindowStagger,
        current_processing_time: i64,
        random_sample: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_window_with_stagger(timestamp, stagger, current_processing_time, random_sample)
            .map(|window| vec![window])
    }
}

impl<T> EventTimeWindowAssigner<T> for SlidingEventTimeWindows {
    fn assign_windows(
        &self,
        _value: &T,
        timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        SlidingEventTimeWindows::assign_windows(*self, timestamp)
    }

    fn assign_windows_into(
        &self,
        _value: &T,
        timestamp: Option<i64>,
        windows: &mut Vec<TimeWindow>,
    ) -> Result<(), WindowError> {
        SlidingEventTimeWindows::assign_windows_into(*self, timestamp, windows)
    }
}

fn session_gap_millis(gap: Duration) -> Result<i64, WindowConfigurationError> {
    let milliseconds = gap.as_millis();
    let gap_millis = i64::try_from(milliseconds)
        .map_err(|_| WindowConfigurationError::SessionGapOutOfRange { milliseconds })?;
    if gap_millis <= 0 {
        return Err(WindowConfigurationError::InvalidSessionGap);
    }
    Ok(gap_millis)
}

fn assign_session_window(start: i64, gap_millis: i64) -> Result<TimeWindow, WindowError> {
    let end = start
        .checked_add(gap_millis)
        .ok_or(WindowError::ArithmeticOverflow)?;
    TimeWindow::new(start, end)
}

/// Assigns events to fixed-gap event-time sessions.
///
/// Sessions for the same key merge when their intervals overlap or touch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EventTimeSessionWindows {
    gap_millis: i64,
}

impl EventTimeSessionWindows {
    /// Creates a session assigner with a positive gap.
    ///
    /// Durations are converted to whole milliseconds, truncating sub-millisecond
    /// precision like Flink's event-time timers.
    pub fn with_gap(gap: Duration) -> Result<Self, WindowConfigurationError> {
        Ok(Self {
            gap_millis: session_gap_millis(gap)?,
        })
    }

    /// Creates an assigner whose session gap is extracted from each input.
    pub fn with_dynamic_gap<T, F>(gap_extractor: F) -> DynamicEventTimeSessionWindows<T, F>
    where
        T: Send + Sync + 'static,
        F: Fn(&T) -> Duration + Send + Sync + 'static,
    {
        DynamicEventTimeSessionWindows {
            gap_extractor: Arc::new(gap_extractor),
            value_type: PhantomData,
        }
    }

    /// Returns the session gap in milliseconds.
    pub const fn gap_millis(self) -> i64 {
        self.gap_millis
    }

    /// Assigns one event timestamp to its session interval.
    pub fn assign_window(self, timestamp: Option<i64>) -> Result<TimeWindow, WindowError> {
        let Some(timestamp) = timestamp.filter(|timestamp| *timestamp != i64::MIN) else {
            return Err(WindowError::MissingTimestamp);
        };
        assign_session_window(timestamp, self.gap_millis)
    }
}

impl<T> EventTimeWindowAssigner<T> for EventTimeSessionWindows {
    fn assign_windows(
        &self,
        _value: &T,
        timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_window(timestamp).map(|window| vec![window])
    }

    fn assign_single_window(
        &self,
        _value: &T,
        timestamp: Option<i64>,
    ) -> Option<Result<TimeWindow, WindowError>> {
        Some(self.assign_window(timestamp))
    }

    fn is_merging(&self) -> bool {
        true
    }
}

/// Assigns each input to a session using a value-dependent gap.
pub struct DynamicEventTimeSessionWindows<T, F> {
    gap_extractor: Arc<F>,
    value_type: PhantomData<fn(&T)>,
}

impl<T, F> DynamicEventTimeSessionWindows<T, F> {
    /// Assigns one input value to its dynamically sized session interval.
    pub fn assign_window(
        &self,
        value: &T,
        timestamp: Option<i64>,
    ) -> Result<TimeWindow, WindowError>
    where
        F: Fn(&T) -> Duration,
    {
        let gap_millis = (self.gap_extractor)(value).as_millis();
        let gap_millis = i64::try_from(gap_millis).map_err(|_| WindowError::ArithmeticOverflow)?;
        if gap_millis <= 0 {
            return Err(WindowError::InvalidSize { size: gap_millis });
        }
        EventTimeSessionWindows { gap_millis }.assign_window(timestamp)
    }
}

impl<T, F> EventTimeWindowAssigner<T> for DynamicEventTimeSessionWindows<T, F>
where
    T: Send + Sync + 'static,
    F: Fn(&T) -> Duration + Send + Sync + 'static,
{
    fn assign_windows(
        &self,
        value: &T,
        timestamp: Option<i64>,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_window(value, timestamp)
            .map(|window| vec![window])
    }

    fn assign_single_window(
        &self,
        value: &T,
        timestamp: Option<i64>,
    ) -> Option<Result<TimeWindow, WindowError>> {
        Some(self.assign_window(value, timestamp))
    }

    fn is_merging(&self) -> bool {
        true
    }
}

/// Assigns records to sessions using the current processing time.
///
/// Sessions for the same key merge when their intervals overlap or touch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ProcessingTimeSessionWindows {
    gap_millis: i64,
}

impl ProcessingTimeSessionWindows {
    /// Creates a processing-time session assigner with a positive gap.
    ///
    /// Durations are converted to whole milliseconds, truncating sub-millisecond
    /// precision like Flink's processing-time timers.
    pub fn with_gap(gap: Duration) -> Result<Self, WindowConfigurationError> {
        Ok(Self {
            gap_millis: session_gap_millis(gap)?,
        })
    }

    /// Creates an assigner whose session gap is extracted from each input.
    pub fn with_dynamic_gap<T, F>(gap_extractor: F) -> DynamicProcessingTimeSessionWindows<T, F>
    where
        T: Send + Sync + 'static,
        F: Fn(&T) -> Duration + Send + Sync + 'static,
    {
        DynamicProcessingTimeSessionWindows {
            gap_extractor: Arc::new(gap_extractor),
            value_type: PhantomData,
        }
    }

    /// Returns the session gap in milliseconds.
    pub const fn gap_millis(self) -> i64 {
        self.gap_millis
    }

    /// Assigns one record to a session starting at the current processing time.
    pub fn assign_window(self, current_processing_time: i64) -> Result<TimeWindow, WindowError> {
        assign_session_window(current_processing_time, self.gap_millis)
    }
}

impl<T> WindowAssigner<T> for ProcessingTimeSessionWindows {
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }

    fn assign_windows_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_window(current_processing_time)
            .map(|window| vec![window])
    }

    fn assign_single_window_at(
        &self,
        _value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
    ) -> Option<Result<TimeWindow, WindowError>> {
        Some(self.assign_window(current_processing_time))
    }

    fn is_merging(&self) -> bool {
        true
    }
}

impl<T> ProcessingTimeWindowAssigner<T> for ProcessingTimeSessionWindows {}

/// Assigns records to sessions with a value-dependent processing-time gap.
pub struct DynamicProcessingTimeSessionWindows<T, F> {
    gap_extractor: Arc<F>,
    value_type: PhantomData<fn(&T)>,
}

impl<T, F> DynamicProcessingTimeSessionWindows<T, F> {
    /// Assigns one record using its extracted gap and the current processing time.
    pub fn assign_window(
        &self,
        value: &T,
        current_processing_time: i64,
    ) -> Result<TimeWindow, WindowError>
    where
        F: Fn(&T) -> Duration,
    {
        let gap_millis = (self.gap_extractor)(value).as_millis();
        let gap_millis = i64::try_from(gap_millis).map_err(|_| WindowError::ArithmeticOverflow)?;
        if gap_millis <= 0 {
            return Err(WindowError::InvalidSize { size: gap_millis });
        }
        assign_session_window(current_processing_time, gap_millis)
    }
}

impl<T, F> WindowAssigner<T> for DynamicProcessingTimeSessionWindows<T, F>
where
    T: Send + Sync + 'static,
    F: Fn(&T) -> Duration + Send + Sync + 'static,
{
    fn time_domain(&self) -> WindowTimeDomain {
        WindowTimeDomain::ProcessingTime
    }

    fn assign_windows_at(
        &self,
        value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
    ) -> Result<Vec<TimeWindow>, WindowError> {
        self.assign_window(value, current_processing_time)
            .map(|window| vec![window])
    }

    fn assign_single_window_at(
        &self,
        value: &T,
        _event_timestamp: Option<i64>,
        current_processing_time: i64,
        _stagger_processing_time: i64,
        _stagger: WindowStagger,
        _random_sample: u64,
    ) -> Option<Result<TimeWindow, WindowError>> {
        Some(self.assign_window(value, current_processing_time))
    }

    fn is_merging(&self) -> bool {
        true
    }
}

impl<T, F> ProcessingTimeWindowAssigner<T> for DynamicProcessingTimeSessionWindows<T, F>
where
    T: Send + Sync + 'static,
    F: Fn(&T) -> Duration + Send + Sync + 'static,
{
}

/// Action requested by a window trigger.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TriggerResult {
    /// Keep the window contents and wait for another event or timer.
    Continue,
    /// Emit the current window result and keep its contents.
    Fire,
    /// Emit the current window result and clear its contents.
    FireAndPurge,
    /// Clear the window contents without emitting a result.
    Purge,
}

impl TriggerResult {
    const fn should_fire(self) -> bool {
        matches!(self, Self::Fire | Self::FireAndPurge)
    }

    const fn should_purge(self) -> bool {
        matches!(self, Self::Purge | Self::FireAndPurge)
    }
}

// Keep the common single timer inline and the remaining timestamps sorted.
#[derive(Default)]
struct WindowTimerSet {
    minimum: Option<i64>,
    additional: BTreeSet<i64>,
}

impl WindowTimerSet {
    fn insert(&mut self, timestamp: i64) -> bool {
        match self.minimum {
            Some(minimum) if timestamp == minimum => false,
            Some(minimum) if timestamp < minimum => {
                self.additional.insert(minimum);
                self.minimum = Some(timestamp);
                true
            }
            Some(_) => self.additional.insert(timestamp),
            None => {
                self.minimum = Some(timestamp);
                true
            }
        }
    }

    fn remove(&mut self, timestamp: &i64) -> bool {
        if self.minimum == Some(*timestamp) {
            self.minimum = self.additional.pop_first();
            true
        } else {
            self.additional.remove(timestamp)
        }
    }

    fn contains(&self, timestamp: &i64) -> bool {
        self.minimum == Some(*timestamp) || self.additional.contains(timestamp)
    }

    fn is_empty(&self) -> bool {
        self.minimum.is_none()
    }

    fn iter(&self) -> impl Iterator<Item = &i64> {
        self.minimum.iter().chain(self.additional.iter())
    }
}

#[derive(Default)]
struct WindowTriggerState {
    event_time_timers: WindowTimerSet,
    processing_time_timers: WindowTimerSet,
    user_state: HashMap<String, Box<dyn Any + Send + Sync>>,
}

impl WindowTriggerState {
    fn is_empty(&self) -> bool {
        self.event_time_timers.is_empty()
            && self.processing_time_timers.is_empty()
            && self.user_state.is_empty()
    }
}

#[derive(Default)]
struct ProcessingTimeTimerIndex {
    timers_by_timestamp: BTreeMap<i64, usize>,
}

impl ProcessingTimeTimerIndex {
    fn register(&mut self, timestamp: i64) {
        *self.timers_by_timestamp.entry(timestamp).or_default() += 1;
    }

    fn delete(&mut self, timestamp: i64) {
        let Some(count) = self.timers_by_timestamp.get_mut(&timestamp) else {
            return;
        };
        *count -= 1;
        if *count == 0 {
            self.timers_by_timestamp.remove(&timestamp);
        }
    }

    fn next_timestamp(&self) -> Option<i64> {
        self.timers_by_timestamp
            .first_key_value()
            .map(|(key, _)| *key)
    }
}

/// State and timer access available to one window trigger callback.
pub struct TriggerContext<'a, W: Window = TimeWindow> {
    window: &'a W,
    current_watermark: i64,
    current_processing_time: i64,
    state: &'a mut WindowTriggerState,
    merge_states: Option<&'a mut [(W, WindowTriggerState, usize)]>,
    processing_time_timer_index: &'a mut ProcessingTimeTimerIndex,
}

impl<W: Window> TriggerContext<'_, W> {
    /// Returns a clone of the window currently being evaluated.
    pub fn window(&self) -> W {
        self.window.clone()
    }

    /// Borrows the window currently being evaluated.
    pub const fn window_ref(&self) -> &W {
        self.window
    }

    /// Returns the latest watermark observed by this operator.
    pub const fn current_watermark(&self) -> i64 {
        self.current_watermark
    }

    /// Returns the latest processing-time timestamp observed by this operator.
    pub const fn current_processing_time(&self) -> i64 {
        self.current_processing_time
    }

    /// Registers a callback when a watermark at or beyond `timestamp` is processed.
    ///
    /// Pending registrations at the same timestamp are deduplicated. A timer
    /// is removed before its callback, so registering it again from a callback
    /// can fire it again during the same watermark advance.
    pub fn register_event_time_timer(&mut self, timestamp: i64) {
        self.state.event_time_timers.insert(timestamp);
    }

    /// Removes a previously registered event-time timer.
    pub fn delete_event_time_timer(&mut self, timestamp: i64) {
        self.state.event_time_timers.remove(&timestamp);
    }

    /// Registers a callback when processing time reaches or passes `timestamp`
    /// at an input checkpoint or during a polling-source wait.
    ///
    /// Pending registrations at the same timestamp are deduplicated. A timer
    /// is removed before its callback, so registering it again from a callback
    /// can fire it again during the same processing-time advance.
    pub fn register_processing_time_timer(&mut self, timestamp: i64) {
        if self.state.processing_time_timers.insert(timestamp) {
            self.processing_time_timer_index.register(timestamp);
        }
    }

    /// Removes a previously registered processing-time timer.
    pub fn delete_processing_time_timer(&mut self, timestamp: i64) {
        if self.state.processing_time_timers.remove(&timestamp) {
            self.processing_time_timer_index.delete(timestamp);
        }
    }

    /// Returns a typed state value for this window, inserting its default value
    /// on first access.
    pub fn state<T>(&mut self, name: &str) -> Result<&mut T, TriggerStateError>
    where
        T: Any + Default + Send + Sync + 'static,
    {
        let value = self
            .state
            .user_state
            .entry(name.to_owned())
            .or_insert_with(|| Box::<T>::default());
        value
            .downcast_mut::<T>()
            .ok_or_else(|| TriggerStateError::StateTypeMismatch {
                name: name.to_owned(),
            })
    }

    /// Removes and returns a typed state value for this window.
    pub fn remove_state<T>(&mut self, name: &str) -> Option<T>
    where
        T: Any + Send + Sync + 'static,
    {
        if !self.state.user_state.get(name)?.is::<T>() {
            return None;
        }
        self.state
            .user_state
            .remove(name)?
            .downcast::<T>()
            .ok()
            .map(|value| *value)
    }

    /// Merges a named state value from the windows being combined into this window.
    ///
    /// Call this from [`WindowTrigger::on_merge`]. Values are folded in window
    /// order after any value already stored for the resulting window. If no
    /// target value exists, the first source value seeds the result. Merged
    /// values are removed from their source namespaces. Other named state
    /// stays in its source namespace unless [`WindowTrigger::clear`] removes it.
    pub fn merge_state<T, F>(&mut self, name: &str, mut merge: F) -> Result<(), TriggerStateError>
    where
        T: Any + Default + Send + Sync + 'static,
        F: FnMut(T, T) -> T,
    {
        let Some(merge_states) = self.merge_states.as_deref_mut() else {
            return Err(TriggerStateError::MergeStateOutsideWindowMerge);
        };

        let mut value = self
            .state
            .user_state
            .remove(name)
            .map(|value| {
                value.downcast::<T>().map(|value| *value).map_err(|_| {
                    TriggerStateError::StateTypeMismatch {
                        name: name.to_owned(),
                    }
                })
            })
            .transpose()?;

        for (_, merge_state, _) in merge_states {
            let Some(next) = merge_state.user_state.remove(name) else {
                continue;
            };
            let next = next
                .downcast::<T>()
                .map_err(|_| TriggerStateError::StateTypeMismatch {
                    name: name.to_owned(),
                })?;
            value = Some(match value {
                Some(previous) => merge(previous, *next),
                None => *next,
            });
        }

        if let Some(value) = value {
            self.state
                .user_state
                .insert(name.to_owned(), Box::new(value));
        }
        Ok(())
    }
}

/// An error encountered while reading or merging trigger state.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TriggerStateError {
    /// The state name already belongs to another Rust type.
    StateTypeMismatch {
        /// The conflicting state name.
        name: String,
    },
    /// A trigger requested state merging outside its `on_merge` callback.
    MergeStateOutsideWindowMerge,
}

impl fmt::Display for TriggerStateError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StateTypeMismatch { name } => {
                write!(
                    formatter,
                    "trigger state {name:?} was used with another type"
                )
            }
            Self::MergeStateOutsideWindowMerge => {
                write!(
                    formatter,
                    "trigger state can only be merged during on_merge"
                )
            }
        }
    }
}

impl std::error::Error for TriggerStateError {}

/// Decides when a window should emit or purge its contents.
///
/// Within each time domain, user and cleanup timers share one registration
/// per key, window, and timestamp. Timed windows register finite cleanup after
/// each accepted `on_element` callback. Deleting that timer from a later
/// callback cancels cleanup until another accepted record registers it again.
pub trait WindowTrigger<T, W: Window = TimeWindow>: Send + Sync + 'static {
    /// Returns whether this trigger uses processing-time context or timers.
    ///
    /// Triggers that return `false` must not read the processing-time clock or
    /// register processing-time timers. The default keeps custom triggers
    /// compatible with the full processing-time behavior.
    fn requires_processing_time_updates(&self) -> bool {
        true
    }

    /// Called after an input value has been added to a window.
    fn on_element(
        &self,
        value: &T,
        timestamp: Option<i64>,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String>;

    /// Returns whether this trigger can merge state when windows combine.
    fn can_merge(&self) -> bool {
        false
    }

    /// Merges trigger state from prior windows into the resulting window.
    ///
    /// Triggers that return `true` from [`Self::can_merge`] must implement
    /// this callback. Use [`TriggerContext::merge_state`] to combine named
    /// state and register new timers for `window` here. The old windows are
    /// cleared after this callback returns.
    fn on_merge(&self, _window: W, _context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        Err("trigger opted into merging without implementing on_merge".to_owned())
    }

    /// Called when a registered timer or the window cleanup timer fires.
    fn on_event_time(
        &self,
        timestamp: i64,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String>;

    /// Called when a registered processing-time timer is due at an input
    /// checkpoint or during a polling-source wait.
    fn on_processing_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    /// Called after cleanup removes the window contents, or when a source
    /// window is retired by merging.
    ///
    /// Remove named state and cancel timers here when they are no longer
    /// needed. State and timers left by this callback keep their original
    /// namespace. Timers for retired merging windows are consumed without
    /// calling the trigger until that window identity becomes active again.
    fn clear(&self, _window: W, _context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        Ok(())
    }
}

struct DefaultEventTimeTrigger;

struct NeverTrigger;

struct EndOfStreamTrigger;

impl<T> WindowTrigger<T, GlobalWindow> for EndOfStreamTrigger {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
        window: GlobalWindow,
        context: &mut TriggerContext<'_, GlobalWindow>,
    ) -> Result<TriggerResult, String> {
        context.register_event_time_timer(window.max_timestamp());
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: GlobalWindow,
        _context: &mut TriggerContext<'_, GlobalWindow>,
    ) -> Result<TriggerResult, String> {
        Ok(if timestamp == window.max_timestamp() {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }
}

impl<T, W: Window> WindowTrigger<T, W> for NeverTrigger {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(&self, _window: W, _context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        Ok(())
    }

    fn on_element(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }
}

impl<T, W: Window> WindowTrigger<T, W> for DefaultEventTimeTrigger {
    fn requires_processing_time_updates(&self) -> bool {
        false
    }

    fn on_element(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        if window.max_timestamp() <= context.current_watermark() {
            Ok(TriggerResult::Fire)
        } else {
            context.register_event_time_timer(window.max_timestamp());
            Ok(TriggerResult::Continue)
        }
    }

    fn on_event_time(
        &self,
        timestamp: i64,
        window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(if timestamp == window.max_timestamp() {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(&self, window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        if window.max_timestamp() > context.current_watermark() {
            context.register_event_time_timer(window.max_timestamp());
        }
        Ok(())
    }

    fn clear(&self, window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context.delete_event_time_timer(window.max_timestamp());
        Ok(())
    }
}

struct DefaultProcessingTimeTrigger;

impl<T, W: Window> WindowTrigger<T, W> for DefaultProcessingTimeTrigger {
    fn on_element(
        &self,
        _value: &T,
        _timestamp: Option<i64>,
        window: W,
        context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        context.register_processing_time_timer(window.max_timestamp());
        Ok(TriggerResult::Continue)
    }

    fn on_event_time(
        &self,
        _timestamp: i64,
        _window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(TriggerResult::Continue)
    }

    fn can_merge(&self) -> bool {
        true
    }

    fn on_merge(&self, window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        if window.max_timestamp() > context.current_processing_time() {
            context.register_processing_time_timer(window.max_timestamp());
        }
        Ok(())
    }

    fn on_processing_time(
        &self,
        timestamp: i64,
        window: W,
        _context: &mut TriggerContext<'_, W>,
    ) -> Result<TriggerResult, String> {
        Ok(if timestamp == window.max_timestamp() {
            TriggerResult::Fire
        } else {
            TriggerResult::Continue
        })
    }

    fn clear(&self, window: W, context: &mut TriggerContext<'_, W>) -> Result<(), String> {
        context.delete_processing_time_timer(window.max_timestamp());
        Ok(())
    }
}

/// A window configuration is invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WindowConfigurationError {
    /// The configured session gap is zero after millisecond conversion.
    InvalidSessionGap,
    /// The session gap exceeds the supported millisecond range.
    SessionGapOutOfRange {
        /// The requested gap after conversion to milliseconds.
        milliseconds: u128,
    },
    /// Allowed lateness exceeds the supported millisecond range.
    AllowedLatenessOutOfRange {
        /// The requested lateness after conversion to milliseconds.
        milliseconds: u128,
    },
    /// The custom trigger does not support the window assigner's merge behavior.
    CustomTriggerOnMergingAssigner,
}

impl fmt::Display for WindowConfigurationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSessionGap => {
                write!(formatter, "session gap must be at least one millisecond")
            }
            Self::SessionGapOutOfRange { milliseconds } => write!(
                formatter,
                "session gap {milliseconds}ms exceeds the i64 time range"
            ),
            Self::AllowedLatenessOutOfRange { milliseconds } => write!(
                formatter,
                "allowed lateness {milliseconds}ms exceeds the i64 timestamp range"
            ),
            Self::CustomTriggerOnMergingAssigner => {
                write!(formatter, "custom trigger does not support merging windows")
            }
        }
    }
}

impl std::error::Error for WindowConfigurationError {}

/// A keyed stream after window assignment has been configured.
pub struct WindowedStream<K, T, A, W: Window = TimeWindow> {
    stream: DataStream<KeyedValue<K, T>>,
    assigner: Arc<dyn WindowAssigner<T, W>>,
    stagger: WindowStagger,
    trigger: Arc<dyn WindowTrigger<T, W>>,
    allowed_lateness: i64,
    late_output_tag: Option<String>,
    key_type: PhantomData<fn() -> K>,
    assigner_type: PhantomData<fn() -> A>,
}

struct WindowAccumulator<A> {
    value: Option<A>,
    insertion_order: usize,
    trigger_state: WindowTriggerState,
}

impl<A> WindowAccumulator<A> {
    fn is_empty(&self) -> bool {
        self.value.is_none() && self.trigger_state.is_empty()
    }
}

struct WindowNamespaces<K, W, A> {
    active: HashMap<(K, W), WindowAccumulator<A>, ahash::RandomState>,
    // Cleanup can leave trigger state or timers behind. Keep these namespaces
    // outside the active panes without adding metadata to every hot entry.
    retired: HashMap<(K, W), WindowAccumulator<A>, ahash::RandomState>,
}

// The merge index is touched per record, so use the same fast randomized hasher as window state.
type WindowsByKey<K, W> = HashMap<K, HashSet<W, ahash::RandomState>, ahash::RandomState>;

impl<K, W, A> Default for WindowNamespaces<K, W, A> {
    fn default() -> Self {
        Self {
            active: HashMap::with_hasher(ahash::RandomState::new()),
            retired: HashMap::with_hasher(ahash::RandomState::new()),
        }
    }
}

impl<K: Eq + Hash, W: Window, A> From<HashMap<(K, W), WindowAccumulator<A>>>
    for WindowNamespaces<K, W, A>
{
    fn from(active: HashMap<(K, W), WindowAccumulator<A>>) -> Self {
        let mut state = Self::default();
        state.active.extend(active);
        state
    }
}

impl<K: Eq + Hash, W: Window, A> WindowNamespaces<K, W, A> {
    fn iter(&self) -> impl Iterator<Item = (&(K, W), &WindowAccumulator<A>)> {
        self.active.iter().chain(self.retired.iter())
    }

    fn get(&self, key: &(K, W)) -> Option<&WindowAccumulator<A>> {
        self.active.get(key).or_else(|| self.retired.get(key))
    }

    fn get_mut(&mut self, key: &(K, W)) -> Option<(&mut WindowAccumulator<A>, bool)> {
        if let Some(accumulator) = self.active.get_mut(key) {
            Some((accumulator, true))
        } else {
            self.retired
                .get_mut(key)
                .map(|accumulator| (accumulator, false))
        }
    }

    fn finish_timer(&mut self, key: (K, W), was_active: bool, is_cleanup: bool, is_empty: bool) {
        if was_active && is_cleanup {
            if let Some(accumulator) = self.active.remove(&key) {
                if !is_empty {
                    self.retired.insert(key, accumulator);
                }
            }
        } else if !was_active && is_empty {
            self.retired.remove(&key);
        }
    }

    #[cfg(test)]
    fn is_empty(&self) -> bool {
        self.active.is_empty() && self.retired.is_empty()
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.active.len() + self.retired.len()
    }
}

fn window_cleanup_time<W: Window>(
    window: &W,
    allowed_lateness: i64,
    time_domain: WindowTimeDomain,
) -> i64 {
    if time_domain == WindowTimeDomain::Global {
        return i64::MAX;
    }
    let max_timestamp = window.max_timestamp();
    if time_domain == WindowTimeDomain::ProcessingTime {
        return max_timestamp;
    }

    max_timestamp
        .checked_add(allowed_lateness)
        .unwrap_or(i64::MAX)
}

#[derive(Clone, Copy)]
struct WindowCleanupConfig {
    allowed_lateness: i64,
    time_domain: WindowTimeDomain,
}

struct WindowMergeContext<'a> {
    current_watermark: i64,
    current_processing_time: i64,
    processing_time_timer_index: &'a mut ProcessingTimeTimerIndex,
    record_index: usize,
    clear_target: bool,
    cleanup: WindowCleanupConfig,
}

fn register_window_cleanup_timer<W: Window>(
    state: &mut WindowTriggerState,
    window: &W,
    cleanup: WindowCleanupConfig,
    processing_time_timer_index: &mut ProcessingTimeTimerIndex,
) {
    let timestamp = window_cleanup_time(window, cleanup.allowed_lateness, cleanup.time_domain);
    if timestamp == i64::MAX {
        return;
    }
    match cleanup.time_domain {
        WindowTimeDomain::EventTime => {
            state.event_time_timers.insert(timestamp);
        }
        WindowTimeDomain::ProcessingTime => {
            if state.processing_time_timers.insert(timestamp) {
                processing_time_timer_index.register(timestamp);
            }
        }
        WindowTimeDomain::Global => {}
    }
}

fn delete_window_cleanup_timer<W: Window>(
    state: &mut WindowTriggerState,
    window: &W,
    cleanup: WindowCleanupConfig,
    processing_time_timer_index: &mut ProcessingTimeTimerIndex,
) {
    let timestamp = window_cleanup_time(window, cleanup.allowed_lateness, cleanup.time_domain);
    if timestamp == i64::MAX {
        return;
    }
    match cleanup.time_domain {
        WindowTimeDomain::EventTime => {
            state.event_time_timers.remove(&timestamp);
        }
        WindowTimeDomain::ProcessingTime => {
            if state.processing_time_timers.remove(&timestamp) {
                processing_time_timer_index.delete(timestamp);
            }
        }
        WindowTimeDomain::Global => {}
    }
}

struct WindowTimerContext<'a, T, ACC, OUT, W: Window = TimeWindow> {
    time_domain: WindowTimeDomain,
    is_merging: bool,
    trigger: &'a dyn WindowTrigger<T, W>,
    operation: &'a dyn WindowOperation<T, ACC, OUT>,
    current_watermark: i64,
    current_processing_time: i64,
    processing_time_timer_index: &'a mut ProcessingTimeTimerIndex,
}

fn apply_trigger_result<T, ACC, OUT, W: Window>(
    accumulator: &mut WindowAccumulator<ACC>,
    result: TriggerResult,
    window: &W,
    operation: &dyn WindowOperation<T, ACC, OUT>,
    record_index: Option<usize>,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    if result.should_fire() {
        if let Some(value) = &accumulator.value {
            output.push(RuntimeEvent::Record(RuntimeRecord::new(
                operation.get_result(value).map_err(|message| BatchError {
                    record_index,
                    message,
                })? as SharedValue,
                Some(window.max_timestamp()),
            )));
        }
    }
    if result.should_purge() {
        accumulator.value = None;
    }
    Ok(())
}

struct DueEventTimeTimer<K, W> {
    timestamp: i64,
    insertion_order: usize,
    registration_order: usize,
    key: K,
    window: W,
}

impl<K, W> PartialEq for DueEventTimeTimer<K, W> {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl<K, W> Eq for DueEventTimeTimer<K, W> {}

impl<K, W> PartialOrd for DueEventTimeTimer<K, W> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl<K, W> Ord for DueEventTimeTimer<K, W> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (
            self.timestamp,
            self.insertion_order,
            self.registration_order,
        )
            .cmp(&(
                other.timestamp,
                other.insertion_order,
                other.registration_order,
            ))
    }
}

struct DueEventTimeTimers<K, W> {
    scheduled: HashSet<(K, W, i64)>,
    queue: BinaryHeap<Reverse<DueEventTimeTimer<K, W>>>,
    next_registration_order: usize,
}

impl<K, W> Default for DueEventTimeTimers<K, W> {
    fn default() -> Self {
        Self {
            scheduled: HashSet::new(),
            queue: BinaryHeap::new(),
            next_registration_order: 0,
        }
    }
}

impl<K, W: Window> DueEventTimeTimers<K, W>
where
    K: Clone + Eq + Hash,
{
    fn enqueue(&mut self, key: &K, window: W, timestamp: i64, insertion_order: usize) {
        if !self
            .scheduled
            .insert((key.clone(), window.clone(), timestamp))
        {
            return;
        }
        self.queue.push(Reverse(DueEventTimeTimer {
            timestamp,
            insertion_order,
            registration_order: self.next_registration_order,
            key: key.clone(),
            window,
        }));
        self.next_registration_order += 1;
    }

    fn pop(&mut self) -> Option<DueEventTimeTimer<K, W>> {
        let Reverse(timer) = self.queue.pop()?;
        // Only pending registrations are deduplicated. Fired or canceled
        // entries must not retain the identity or the timer's owned values.
        self.scheduled
            .remove(&(timer.key.clone(), timer.window.clone(), timer.timestamp));
        Some(timer)
    }
}

#[cfg(test)]
fn fire_due_window_timers<K, T, ACC, OUT, W: Window>(
    state: &mut WindowNamespaces<K, W, ACC>,
    timer_context: &mut WindowTimerContext<'_, T, ACC, OUT, W>,
    cleanup: WindowCleanupConfig,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    K: Clone + Eq + Hash,
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    fire_due_window_timers_with_index(state, None, timer_context, cleanup, output)
}

fn fire_due_window_timers_with_index<K, T, ACC, OUT, W: Window>(
    state: &mut WindowNamespaces<K, W, ACC>,
    mut windows_by_key: Option<&mut WindowsByKey<K, W>>,
    timer_context: &mut WindowTimerContext<'_, T, ACC, OUT, W>,
    cleanup: WindowCleanupConfig,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    K: Clone + Eq + Hash,
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    let mut due_timers = DueEventTimeTimers::default();
    for ((key, window), accumulator) in state.iter() {
        for timestamp in accumulator.trigger_state.event_time_timers.iter() {
            if *timestamp <= timer_context.current_watermark {
                due_timers.enqueue(key, window.clone(), *timestamp, accumulator.insertion_order);
            }
        }
    }

    while let Some(timer) = due_timers.pop() {
        let timestamp = timer.timestamp;
        let key = timer.key;
        let window = timer.window;
        let Some((accumulator, is_active)) = state.get_mut(&(key.clone(), window.clone())) else {
            continue;
        };
        if !accumulator
            .trigger_state
            .event_time_timers
            .remove(&timestamp)
        {
            continue;
        }
        if timer_context.is_merging && !is_active {
            let is_empty = accumulator.is_empty();
            state.finish_timer((key, window), false, false, is_empty);
            continue;
        }
        let is_cleanup = cleanup.time_domain == WindowTimeDomain::EventTime
            && timestamp
                == window_cleanup_time(&window, cleanup.allowed_lateness, cleanup.time_domain);
        let result = {
            let mut trigger_context = TriggerContext {
                window: &window,
                current_watermark: timer_context.current_watermark,
                current_processing_time: timer_context.current_processing_time,
                state: &mut accumulator.trigger_state,
                merge_states: None,
                processing_time_timer_index: timer_context.processing_time_timer_index,
            };
            timer_context
                .trigger
                .on_event_time(timestamp, window.clone(), &mut trigger_context)
                .map_err(|message| BatchError {
                    record_index: None,
                    message,
                })?
        };
        apply_trigger_result(
            accumulator,
            result,
            &window,
            timer_context.operation,
            None,
            output,
        )?;

        if is_cleanup {
            accumulator.value = None;
            {
                let mut trigger_context = TriggerContext {
                    window: &window,
                    current_watermark: timer_context.current_watermark,
                    current_processing_time: timer_context.current_processing_time,
                    state: &mut accumulator.trigger_state,
                    merge_states: None,
                    processing_time_timer_index: timer_context.processing_time_timer_index,
                };
                timer_context
                    .trigger
                    .clear(window.clone(), &mut trigger_context)
                    .map_err(|message| BatchError {
                        record_index: None,
                        message,
                    })?;
            }
            if let Some(windows_by_key) = windows_by_key.as_deref_mut() {
                remove_window_from_index(windows_by_key, &key, &window);
            }
        }
        for timestamp in accumulator.trigger_state.event_time_timers.iter() {
            if *timestamp <= timer_context.current_watermark {
                due_timers.enqueue(
                    &key,
                    window.clone(),
                    *timestamp,
                    accumulator.insertion_order,
                );
            }
        }
        let is_empty = accumulator.is_empty();
        state.finish_timer((key, window), is_active, is_cleanup, is_empty);
    }
    Ok(())
}

fn remove_window_from_index<K: Eq + Hash, W: Window>(
    windows_by_key: &mut WindowsByKey<K, W>,
    key: &K,
    window: &W,
) {
    let remove_key = windows_by_key.get_mut(key).is_some_and(|windows| {
        windows.remove(window);
        windows.is_empty()
    });
    if remove_key {
        windows_by_key.remove(key);
    }
}

fn fire_due_processing_time_timers_with_index<K, T, ACC, OUT, W: Window>(
    state: &mut WindowNamespaces<K, W, ACC>,
    mut windows_by_key: Option<&mut WindowsByKey<K, W>>,
    timer_context: &mut WindowTimerContext<'_, T, ACC, OUT, W>,
    output: &mut Vec<RuntimeEvent>,
) -> Result<(), BatchError>
where
    K: Clone + Eq + Hash,
    T: Send + Sync + 'static,
    ACC: Send + 'static,
    OUT: Send + Sync + 'static,
{
    loop {
        if timer_context
            .processing_time_timer_index
            .next_timestamp()
            .is_none_or(|timestamp| timestamp > timer_context.current_processing_time)
        {
            break;
        }

        let mut due = Vec::new();
        for ((key, window), accumulator) in state.iter() {
            for timestamp in accumulator.trigger_state.processing_time_timers.iter() {
                if *timestamp <= timer_context.current_processing_time {
                    due.push((
                        *timestamp,
                        accumulator.insertion_order,
                        key.clone(),
                        window.clone(),
                    ));
                }
            }
        }
        due.sort_by_key(|(timestamp, order, _, _)| (*timestamp, *order));
        if due.is_empty() {
            break;
        }

        let mut due = due.into_iter().peekable();
        while let Some((timestamp, insertion_order, key, window)) = due.next() {
            let Some((accumulator, is_active)) = state.get_mut(&(key.clone(), window.clone()))
            else {
                continue;
            };
            if !accumulator
                .trigger_state
                .processing_time_timers
                .remove(&timestamp)
            {
                continue;
            }
            timer_context.processing_time_timer_index.delete(timestamp);
            if timer_context.is_merging && !is_active {
                let is_empty = accumulator.is_empty();
                state.finish_timer((key, window), false, false, is_empty);
                continue;
            }
            let is_cleanup = timer_context.time_domain != WindowTimeDomain::EventTime
                && timestamp == window.max_timestamp();
            let result = {
                let mut trigger_context = TriggerContext {
                    window: &window,
                    current_watermark: timer_context.current_watermark,
                    current_processing_time: timer_context.current_processing_time,
                    state: &mut accumulator.trigger_state,
                    merge_states: None,
                    processing_time_timer_index: timer_context.processing_time_timer_index,
                };
                timer_context
                    .trigger
                    .on_processing_time(timestamp, window.clone(), &mut trigger_context)
                    .map_err(|message| BatchError {
                        record_index: None,
                        message,
                    })?
            };
            apply_trigger_result(
                accumulator,
                result,
                &window,
                timer_context.operation,
                None,
                output,
            )?;

            if is_cleanup {
                accumulator.value = None;
                {
                    let mut trigger_context = TriggerContext {
                        window: &window,
                        current_watermark: timer_context.current_watermark,
                        current_processing_time: timer_context.current_processing_time,
                        state: &mut accumulator.trigger_state,
                        merge_states: None,
                        processing_time_timer_index: timer_context.processing_time_timer_index,
                    };
                    timer_context
                        .trigger
                        .clear(window.clone(), &mut trigger_context)
                        .map_err(|message| BatchError {
                            record_index: None,
                            message,
                        })?;
                }
                if let Some(windows_by_key) = windows_by_key.as_deref_mut() {
                    remove_window_from_index(windows_by_key, &key, &window);
                }
            }
            let is_empty = accumulator.is_empty();
            if (is_active && is_cleanup) || (!is_active && is_empty) {
                state.finish_timer(
                    (key.clone(), window.clone()),
                    is_active,
                    is_cleanup,
                    is_empty,
                );
            }

            let next_timer = timer_context.processing_time_timer_index.next_timestamp();
            let next_pending = due
                .peek()
                .map(|(timestamp, order, _, _)| (*timestamp, *order));
            let newly_registered_precedes_pending = match (next_timer, next_pending) {
                (Some(next), Some((pending, _))) if next < pending => true,
                (Some(next), Some((pending, pending_order))) if next == pending => state
                    .get(&(key.clone(), window.clone()))
                    .is_some_and(|accumulator| {
                        insertion_order < pending_order
                            && accumulator
                                .trigger_state
                                .processing_time_timers
                                .contains(&next)
                    }),
                (Some(next), None) => next <= timer_context.current_processing_time,
                _ => false,
            };
            if newly_registered_precedes_pending {
                break;
            }
        }
    }
    Ok(())
}

fn merge_trigger_states<T: 'static, W: Window>(
    trigger: &dyn WindowTrigger<T, W>,
    merged_window: &W,
    mut merged_state: WindowTriggerState,
    source_states: &mut [(W, WindowTriggerState, usize)],
    context: &mut WindowMergeContext<'_>,
) -> Result<WindowTriggerState, BatchError> {
    if !source_states.is_empty() {
        let result = {
            let mut context = TriggerContext {
                window: merged_window,
                current_watermark: context.current_watermark,
                current_processing_time: context.current_processing_time,
                state: &mut merged_state,
                merge_states: Some(&mut *source_states),
                processing_time_timer_index: context.processing_time_timer_index,
            };
            trigger.on_merge(merged_window.clone(), &mut context)
        };
        result.map_err(|message| BatchError {
            record_index: Some(context.record_index),
            message,
        })?;
    }

    let mut clear_target = context.clear_target;
    for (source_window, source_state, _) in source_states {
        if clear_target && merged_window < source_window {
            clear_merged_trigger_namespace(trigger, merged_window, &mut merged_state, context)?;
            clear_target = false;
        }
        clear_merged_trigger_namespace(trigger, source_window, source_state, context)?;
    }
    if clear_target {
        clear_merged_trigger_namespace(trigger, merged_window, &mut merged_state, context)?;
    }

    Ok(merged_state)
}

fn clear_merged_trigger_namespace<T: 'static, W: Window>(
    trigger: &dyn WindowTrigger<T, W>,
    window: &W,
    state: &mut WindowTriggerState,
    context: &mut WindowMergeContext<'_>,
) -> Result<(), BatchError> {
    let result = {
        let mut trigger_context = TriggerContext {
            window,
            current_watermark: context.current_watermark,
            current_processing_time: context.current_processing_time,
            state,
            merge_states: None,
            processing_time_timer_index: context.processing_time_timer_index,
        };
        trigger.clear(window.clone(), &mut trigger_context)
    };
    result.map_err(|message| BatchError {
        record_index: Some(context.record_index),
        message,
    })?;
    delete_window_cleanup_timer(
        state,
        window,
        context.cleanup,
        context.processing_time_timer_index,
    );
    Ok(())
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
            let mut state = WindowNamespaces::<(usize, Option<usize>, K), W, ACC>::default();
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
                                let keyed_key = (keyed.subtask, keyed.key_group, keyed.key.clone());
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

                                        let key = (keyed_key.clone(), window.clone());
                                        let accumulator = match state.active.entry(key) {
                                            std::collections::hash_map::Entry::Occupied(entry) => {
                                                entry.into_mut()
                                            }
                                            std::collections::hash_map::Entry::Vacant(entry) => {
                                                let retired = if state.retired.is_empty() {
                                                    None
                                                } else {
                                                    state.retired.remove(entry.key())
                                                };
                                                if let Some(accumulator) = retired {
                                                    entry.insert(accumulator)
                                                } else {
                                                    let insertion_order_for_window =
                                                        insertion_order;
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
                                                        trigger_state: WindowTriggerState::default(
                                                        ),
                                                    })
                                                }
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
                                            &window,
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
                                            &merged_window,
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

mod collection;
pub use collection::{CollectionError, CollectionHandle};

/// A graph-building operation is invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StreamBuildError {
    /// Streams from different environments cannot be merged.
    DifferentEnvironments,
    /// A physical subpartition input configuration or event was invalid.
    WatermarkValve(WatermarkValveError),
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
            Self::WatermarkValve(error) => {
                write!(formatter, "invalid subpartition input: {error}")
            }
        }
    }
}

impl std::error::Error for StreamBuildError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::DifferentEnvironments => None,
            Self::WatermarkValve(error) => Some(error),
        }
    }
}

/// Stateful user sink callbacks for the local runtime.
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

# DataStream API guide

`flink-rs` provides a typed DataStream API for building local streaming
pipelines. The API is split into core stream types and runtime operations.

## Stream building blocks

The `flink-rs-core` crate contains timestamped records, latency markers,
backlog attributes, watermarks, watermark generators, and window types.

The `flink-rs-streaming` crate builds pipelines from bounded collections,
record sources, rich bounded sources, and polling sources. It includes:

- `map`, `flat_map`, `filter`, and fallible `try_` variants, including typed
  connected-stream map and flat-map callbacks.
- `key_by` with per-key `reduce`, `min_by`, `max_by`, rich transforms, and
  process functions with typed value, list, and map state.
- Window reductions and aggregations with separate input, accumulator, and
  result types.
- `union`, typed sinks, and validated execution plans.

Rich transforms create fresh function state for each execution. Their `open`
and `close` hooks wrap processing in bounded and polling pipelines. Rich
bounded sources provide a `SourceContext` for records, timestamps, watermarks,
and control events.

## Timestamps and control events

Use `StreamRecord` to attach timestamps to values. Transformations preserve
record timestamps and forward latency markers, backlog attributes, watermarks,
and active/idle status changes. Bounded sources emit a final `MAX` watermark
when they finish.

`from_subpartitioned_elements` accepts a subpartition index with each element.
The runtime combines subpartition watermarks before forwarding them. Unions
process inputs in round-robin order, merge watermark progress, and combine
backlog attributes.

## Keyed streams and windows

Keyed streams support tumbling and sliding event-time windows, as well as
processing-time windows. Event-time and processing-time sessions can use fixed
or value-dependent gaps.

Window triggers can hold named per-window state, register event-time and
processing-time timers, and return fire or purge results. Merging session
triggers can combine state and re-register timers in `on_merge`. Custom window
assigners can define pairwise merge policies.

Window cleanup removes the contents before calling the trigger's `clear` hook.
Custom triggers remove their own named state and cancel their own timers there.
Undeleted state stays in its original namespace. Later timers can still invoke
nonmerging triggers with empty contents; timers for retired session windows are
consumed without invoking the trigger.

Tumbling windows support aligned, random, and natural staggering. Allowed
lateness keeps event-time state through its cleanup watermark. Accepted late
records update the result, while a typed `OutputTag` collects records that are
late for every assigned window.

`KeyGroupPartitioning` maps key hashes to stable key groups and subtasks. The
local executor carries the selected owner into keyed and window state.

`KeyedStream::process` provides named `ValueState`, `ListState`, and `MapState`
handles that are isolated by key and key-group owner. The local executor keeps
this state in memory for one execution. It does not serialize or checkpoint
keyed state yet. The process context also provides a timer service for
registering and deleting event-time and processing-time timers. Timers are
deduplicated per key and timestamp within each time domain. Event-time timers
fire when a watermark reaches their timestamp; processing-time timers use the
environment clock. Without a polling source, the executor checks them as records
arrive and at completion, but does not wait for future deadlines after input
ends. While a polling source is pending, it waits up to the next timer deadline.
Timer callbacks can read and update keyed state and return timestamped output.
Both record and timer callbacks can emit typed side outputs with the current
record or timer timestamp.

`KeyedStream::interval_join` joins records with the same key when their event
timestamps fall within signed millisecond bounds. Bounds are inclusive by
default; `lower_bound_exclusive` and `upper_bound_exclusive` remove either edge.
Join results and function side outputs receive the later input timestamp.
Watermarks remove buffered records after no more matches can arrive. Late input
records are dropped by default, or sent to separate left and right side outputs.

`DataStream::connect` keeps two input types separate. `ConnectedStreams::map`
and `flat_map` use one callback for each input and produce a common output
type. They preserve record timestamps and combine input watermarks and backlog
attributes. `ConnectedStreams::process` also calls `process_element1` or
`process_element2` for each record. Its context provides timestamps, typed side
outputs, and operator-scoped event-time and processing-time timers.
`ConnectedStreams::key_by` accepts one selector per input, and
`KeyedConnectedStreams::process` calls the same input-specific callbacks with
per-key state, timers, and typed side outputs. Timers wait for the combined
watermark from the active inputs. Bounded local executions interleave available
input events round-robin.

## Event-time window example

This pipeline sums two timestamped shop records into one tumbling window:

```rust
use std::time::Duration;

use flink_rs_streaming::{
    ExecutionEnvironment, OutputTag, StreamRecord, TumblingEventTimeWindows,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<(&str, i32)>::new("late-records");
    let windowed = environment
        .from_records([
            StreamRecord::with_timestamp(("shop-1", 2), 1_000),
            StreamRecord::with_timestamp(("shop-1", 3), 1_500),
        ])
        .key_by(|(shop, _)| *shop)
        .window(TumblingEventTimeWindows::new(1_000, 0)?)
        .allowed_lateness(Duration::from_secs(5))?
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1));
    let result = windowed.collect_records();
    let late = windowed.get_side_output(&late_tag).collect_records();

    environment.execute()?;
    assert_eq!(
        result.values()?,
        vec![StreamRecord::with_timestamp(("shop-1", 5), 1_999)]
    );
    assert!(late.values()?.is_empty());
    Ok(())
}
```

## Global windows

`GlobalWindows::new()` keeps all records for a key and never fires by default.
`GlobalWindows::with_end_of_stream_trigger()` emits each key when the combined
input watermark reaches the terminal `MAX` value:

```rust
use flink_rs_streaming::{ExecutionEnvironment, GlobalWindows, StreamRecord};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3])
        .key_by(|_| ())
        .window(GlobalWindows::with_end_of_stream_trigger())
        .reduce(|left, right| left + right)
        .collect_records();

    environment.execute()?;
    assert_eq!(result.values()?, vec![StreamRecord::with_timestamp(6, i64::MAX)]);
    Ok(())
}
```

Global windows use the distinct `GlobalWindow` type. They do not expire or
classify records as late when watermarks advance. Their result timestamp is
`i64::MAX`. A live polling source must finish, or emit that terminal watermark,
before the end-of-stream trigger fires.

Custom global triggers implement `WindowTrigger<T, GlobalWindow>` and receive
`TriggerContext<'_, GlobalWindow>`. Timed-window triggers keep `TimeWindow` as
the default type. Custom window identities can own data, implement `Window`,
and use the same assigner, trigger, and timer APIs. `context.window_ref()`
borrows an identity; `context.window()` returns a clone.

When explicitly specifying method type arguments, use `.window::<Assigner, _>`
or `.processing_time_window::<Assigner, _>` so the window type can be inferred.

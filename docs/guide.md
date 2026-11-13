# DataStream API guide

`flink-rs` provides a typed DataStream API for building local streaming
pipelines. The API is split into core stream types and runtime operations.

## Stream building blocks

The `flink-rs-core` crate contains timestamped records, latency markers,
backlog attributes, watermarks, watermark generators, and window types.

The `flink-rs-streaming` crate builds pipelines from bounded collections,
record sources, rich bounded sources, and polling sources. It includes:

- `map`, `flat_map`, `filter`, and fallible `try_` variants.
- `key_by` with per-key `reduce`, `min_by`, `max_by`, and rich transforms.
- Window reductions and aggregations with separate input, accumulator, and
  result types.
- `union`, typed sinks, and validated execution plans.

Rich transforms create fresh function state for each execution. Their `open`
and `close` hooks wrap processing in bounded and polling pipelines. Rich
bounded sources provide a `SourceContext` for records, timestamps, watermarks,
and control events.

## JSON Lines files

`ExecutionEnvironment::from_json_lines_file` reads a local JSON Lines file and
deserializes each nonblank line into a Serde type. Add `serde` with its `derive`
feature to derive `Deserialize` for your row type. Blank lines are skipped,
including whitespace-only lines. Each JSON value must fit on one line. CRLF
files and a final line without a newline are supported. Records have no
event-time timestamp. The source reopens the file on each execution, and parse
errors stop the source with the file path and line number.

```rust
use flink_rs_streaming::ExecutionEnvironment;

#[derive(Clone, serde::Deserialize)]
struct Click {
    user_id: u64,
    page: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = ExecutionEnvironment::new();
    let clicks = environment
        .from_json_lines_file::<Click>("input/clicks.jsonl")
        .collect();
    environment.execute()?;
    println!("{} clicks read", clicks.len()?);
    Ok(())
}
```

## CSV files

`ExecutionEnvironment::from_csv_file` reads a local CSV file with a header row
and deserializes each row into a Serde type. Struct field names are matched to
header names. Add `serde` with its `derive` feature to derive `Deserialize` for
your row type. Use `from_csv_file_without_headers` when the file has no header;
fields are read in type order. The source supports quoted fields, commas and
line breaks inside quoted values, and escaped quotes. Records have no event-time
timestamp. The source reopens the file on each execution, and parse errors stop
the source.

```rust
use flink_rs_streaming::ExecutionEnvironment;

#[derive(Clone, serde::Deserialize)]
struct Sale {
    item: String,
    quantity: u32,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = ExecutionEnvironment::new();
    let sales = environment
        .from_csv_file::<Sale>("input/sales.csv")
        .collect();
    environment.execute()?;
    println!("{} sales read", sales.len()?);
    Ok(())
}
```

`DataStream::write_csv_file` writes Serde values as CSV records. Struct values
write their field names as a header; tuple values are written by position.
Use `write_csv_file_without_headers` when the output should not include a
header. The sink creates parent directories, truncates the file on each
execution, ignores event-time timestamps, and flushes on close. An empty stream
creates an empty file.

```rust
use flink_rs_streaming::ExecutionEnvironment;

#[derive(serde::Serialize)]
struct Sale {
    item: String,
    quantity: u32,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([Sale {
            item: "tea".to_owned(),
            quantity: 3,
        }])
        .write_csv_file("output/sales.csv");
    environment.execute()?;
    Ok(())
}
```

## Writing JSON Lines files

`DataStream::write_json_lines_file` serializes each value as one JSON value per
line. Add `serde` with its `derive` feature to derive `Serialize` for your row
type. The sink creates parent directories, truncates the output file at the
start of each execution, and flushes it when the sink closes. Event-time
timestamps are not written. Records already written remain in the file if an
upstream operation fails.

```rust
use flink_rs_streaming::ExecutionEnvironment;

#[derive(serde::Serialize)]
struct Click {
    user_id: u64,
    page: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = ExecutionEnvironment::new();
    environment
        .from_collection([Click {
            user_id: 7,
            page: "/home".to_owned(),
        }])
        .write_json_lines_file("output/clicks.jsonl");
    environment.execute()?;
    Ok(())
}
```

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

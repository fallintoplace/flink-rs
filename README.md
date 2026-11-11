# flink-rs

A Rust implementation of Apache Flink's stream processing model.

The project follows the behavior of Apache Flink's `master` branch. The current
reference snapshot is `4fb928ed93fcb24b58beba1b5e5d55b8168b1752`.

## Current scope

`flink-rs-core` provides timestamped stream records, latency markers, backlog
attributes, periodic bounded and ascending watermark generators with source
idleness detection, multi-input and per-subpartition watermark handling, time
windows, and aligned tumbling and sliding event-time and processing-time window
assigners. Window assignment follows Flink's offset and negative-timestamp
semantics, with checked errors at integer boundaries.

`flink-rs-streaming` provides typed bounded collection and event sources,
rich bounded sources, polling sources, `map`, `try_map`, `flat_map`,
`try_flat_map`, `filter`,
`try_filter`, `key_by`, per-key `reduce`, `min_by`, `max_by`, `try_min_by`, and
`try_max_by`, window `reduce`, window `min_by`, `max_by`, `try_min_by`,
`try_max_by`, window `aggregate` and `try_aggregate`, `union`, sinks, a
validated execution plan, and a synchronous local executor. Use
`from_elements` to supply records, latency markers, backlog attributes,
watermarks, and idle/active status changes.
`KeyedStream` also supports `map`, `try_map`, `flat_map`, `try_flat_map`,
`filter`, and `try_filter`, plus `map_rich`, `flat_map_rich`, and `filter_rich`.
These transforms return ordinary value streams and preserve timestamps and
control events.
Bounded sources reactivate before completion and emit a final `MAX` watermark.
Use `from_subpartitioned_elements` when one bounded input channel carries
multiple physical subpartitions; pair each element with its subpartition index
so the runtime can combine their watermarks before forwarding them.
The `map_rich`, `flat_map_rich`, and `filter_rich` variants accept a factory
that creates fresh mutable function state for each execution. Their `open` and
`close` hooks run once around record processing in bounded and polling graphs.
`KeyedStream::reduce_rich` and `WindowedStream::reduce_rich` provide the same
lifecycle for keyed and window reductions.
`WindowedStream::aggregate_rich` provides the same lifecycle for window
aggregations.
Use `from_rich_bounded_source` for a per-execution `open`/`run`/`close` source
with a `SourceContext` for records, timestamps, watermarks, and control events.
Polling sources also have per-execution `open` and `close` hooks. Sources open
before downstream operators and close on completion or execution failure.
Transformations preserve control events and record timestamps; unions merge
inputs in round-robin order, advance watermarks across active inputs, and combine
backlog attributes so any backlogged input marks the output as backlogged.
Collecting sinks keep records that reached them before an execution failure.

Use `KeyGroupPartitioning` with `KeyedStream::partition_by_key_groups` to map
32-bit key hashes to stable key groups and current subtasks. The local executor
carries this owner into keyed reduce and window state. It does not launch task
threads or perform network shuffle.

Keyed streams support tumbling and sliding event-time windows and
processing-time windows with `.window(...)` and `.processing_time_window(...)`.
Both kinds support reductions and aggregations. `AggregateFunction` supports
separate input, accumulator, and result types. Windows fire when their maximum
timestamp is reached, and output records use that timestamp. Tumbling windows support
aligned, random, and natural staggering through
`.stagger(WindowStagger::...)`; each non-aligned offset is chosen on the first
record and reused for that operator execution. `allowed_lateness` retains
event-time window state until its cleanup watermark. Processing-time windows
clean up at their maximum timestamp. Accepted late event-time records update
and emit the window again. Use a typed `OutputTag` to collect records that are
late for every assigned event-time window. Bounded inputs sample
processing-time timers at normal input and completion checkpoints without
delaying completion; polling sources can wait until the next processing-time
timer is due.
Fixed-gap and value-dependent event-time sessions merge per key when their
intervals overlap or touch. Use `EventTimeSessionWindows::with_gap` or
`KeyedStream::window_with_dynamic_session_gap` to choose the session gap.
Processing-time sessions use the operator clock and support fixed or
value-dependent gaps through `ProcessingTimeSessionWindows::with_gap` and
`ProcessingTimeSessionWindows::with_dynamic_gap` with
`KeyedStream::processing_time_window`.
Window triggers support named per-window state, event-time timers, and
fire/purge results. Session triggers can opt into merging, fold named state,
and re-register timers in `on_merge`; selected state carries forward while
old-window state is cleared. Trigger state is also cleared when windows expire.
Custom assigners can define their own pairwise window-merging policies.
Transformation callbacks should treat values as immutable, including values
with interior mutability.

```rust
use flink_rs_streaming::ExecutionEnvironment;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = ExecutionEnvironment::new();
    let result = environment
        .from_collection([1, 2, 3, 4])
        .filter(|value| value % 2 == 0)
        .map(|value| value * 10)
        .collect();

    environment.execute()?;
    assert_eq!(result.values()?, vec![20, 40]);
    Ok(())
}
```

Event-time windows use the same bounded executor:

```rust
use std::time::Duration;

use flink_rs_streaming::{
    ExecutionEnvironment, OutputTag, StreamRecord, TumblingEventTimeWindows,
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = ExecutionEnvironment::new();
    let late_tag = OutputTag::<(&str, i32)>::new("late-records");
    let result = environment
        .from_records([
            StreamRecord::with_timestamp(("shop-1", 2), 1_000),
            StreamRecord::with_timestamp(("shop-1", 3), 1_500),
        ])
        .key_by(|(shop, _)| *shop)
        .window(TumblingEventTimeWindows::new(1_000, 0)?)
        .allowed_lateness(Duration::from_secs(5))?
        .side_output_late_data(&late_tag)
        .reduce(|previous, current| (previous.0, previous.1 + current.1))
        .collect_records();
    let late = result.get_side_output(&late_tag).collect_records();

    environment.execute()?;
    assert_eq!(
        result.values()?,
        vec![StreamRecord::with_timestamp(("shop-1", 5), 1_999)]
    );
    assert!(late.values()?.is_empty());
    Ok(())
}
```

The local executor keeps bounded edge outputs in memory and runs one job at a
time per environment. It checks processing-time window timers at bounded input
checkpoints. A polling source can also wait for a timer while it has no
event to return. Polling execution supports multiple polling sources, unions,
single-input transforms, and one or more sinks. Independent sources are checked
round-robin, and bounded sources can run in the same graph. Paths can include
`map`, `flat_map`, `filter`, `key_by`, keyed reductions, event-time window
reductions, and tagged side outputs. Bounded sources emit their completion
watermark independently, so they do not finish polling inputs early. The
executor does not provide parallel execution, arbitrary unbounded sources,
durable keyed state, checkpointing, or distributed scheduling yet.

## Nexmark local smoke suite

The `flink-rs-nexmark` workspace package runs the 13 numbered Nexmark queries
(Q0 through Q12) on a deterministic local auction stream. It uses the
`Person`, `Auction`, and `Bid` event model and exercises pass-through, maps,
filters, joins, keyed windows, sessions, processing-time windows, and a file
sink.

The generator emits one person per seller, one auction per cycle, and four
bids per auction. Q12 advances a virtual processing-time clock with the source
so its windows close reproducibly.

Run one query or the complete suite:

```sh
cargo run -p flink-rs-nexmark --release -- --query 0 --events 100000
cargo run -p flink-rs-nexmark --release -- --query all --events 100000
```

Each line reports input events, output records, elapsed milliseconds, input
events per second, and an output checksum. Q10 writes its event log to
`target/nexmark/q10-events.log`. Use `--window-ms`, `--slide-ms`,
`--session-gap-ms`, `--processing-window-ms`, and `--output-dir` to adjust the
workload.

This is a local correctness and smoke workload. Its deterministic generator
and single-process throughput numbers are not intended to match Beam's
reference generator or compare with published Nexmark performance results.
The unnumbered bounded-side-input join extension is not part of Q0 through Q12.

## Yahoo Streaming Benchmark workload

The `flink-rs-ysb` package runs the
[Yahoo advertising pipeline](https://github.com/dataArtisans/yahoo-streaming-benchmark/blob/master/flink-benchmarks/src/main/java/flink/benchmark/AdvertisingTopologyFlinkWindows.java):
generate JSON events, filter `view` events, look up each ad's campaign, and
count views in 10-second event-time windows with 1-second early updates. The
defaults use 100 campaigns with 10 ads each and generate 240,000 events at
1,000 events per second.

Run the default workload or a shorter local smoke run:

```sh
cargo run --release -p flink-rs-ysb
cargo run --release -p flink-rs-ysb -- --events 10000 --load 1000
```

By default, campaign lookup and results stay in memory. Pass a `redis://` URL
with `--redis-url` to use Redis for campaign lookups and result updates. The
generator follows Yahoo's embedded local event generator, so the default run
does not use Kafka.
Local throughput is useful for checking the pipeline and this executor; it is
not comparable with published Yahoo benchmark results, which depend on their
own deployment and measurement setup.

## TPCx-IoT-style local workload

The `flink-rs-tpcx-iot` package sends deterministic 1 KB sensor records through
the local DataStream executor. It writes each batch to two or more Machbase Neo
HTTP endpoints and runs queries over two 5-second event-time ranges while the
worker streams continue ingesting. Each run uses a unique tag prefix, creates
the table if needed, and verifies the final row count and value sum without
truncating prior data. The generator rotates ten driver IDs and 200 sensor
names, so larger runs produce repeated readings for each driver/sensor pair.
It caps a run at 20 million rows to keep millisecond timestamps unique for
those repeated tags. Combined in-flight CSV batches are capped at 256 MiB; a
large batch size may need fewer workers.

Start two local Machbase Neo instances:

```sh
docker run -d --name machbase-neo-1 -p 5654:5654 machbase/machbase-neo:v8.7.1
docker run -d --name machbase-neo-2 -p 5655:5654 machbase/machbase-neo:v8.7.1
```

Wait for both HTTP APIs to answer:

```sh
curl 'http://127.0.0.1:5654/db/query?q=select%201'
curl 'http://127.0.0.1:5655/db/query?q=select%201'
```

Then run the workload, or pass repeated `--db-url` options for other HTTP
endpoints:

```sh
cargo run --release -p flink-rs-tpcx-iot -- \
  --events 2000 --batch-size 100 --workers 4 --query-every-batches 2
```

This is an integration workload inspired by TPCx-IoT. It is not an official
TPCx-IoT result: it does not run the gated TPC kit or its complete phases, and
writing to multiple endpoints from the application does not provide
database-managed replication. The reported records/second measures this local
runner and database setup only.

See the [roadmap](https://github.com/fallintoplace/flink-rs/blob/main/ROADMAP.md)
for the path toward the full Flink feature set.

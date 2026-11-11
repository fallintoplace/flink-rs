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

## Linear Road local workload

The `flink-rs-linearroad` package reads the official 15-column Linear Road
feed incrementally and writes the five headerless CSV output files used by the
published validator. It supports the type 0 toll and accident alerts, type 2
account balance, type 3 daily expenditure, and type 4 travel-time requests.

Run the short official sample through the local DataStream executor:

```sh
cargo run -p flink-rs-linearroad --release -- \
  --input datafile20seconds.dat --output-dir target/linearroad --runtime
```

To measure response times against the sample's simulation clock, pace the local
DataStream executor:

```sh
cargo run -p flink-rs-linearroad --release -- \
  --input datafile20seconds.dat --output-dir target/linearroad-paced \
  --runtime --pace
```

The local DataStream executor handles the file incrementally. Run the full
three-hour feed through it, or cap the replay for a smoke run:

```sh
cargo run -p flink-rs-linearroad --release -- \
  --input datafile3hours.dat --output-dir target/linearroad-3hours --runtime
cargo run -p flink-rs-linearroad --release -- \
  --input datafile3hours.dat --output-dir target/linearroad-smoke \
  --max-records 10000 --runtime
```

Add `--pace` to deliver rows on their simulation timestamps and record meaningful
response times. This works with both the local DataStream executor and the
direct replay runner. A three-hour feed then takes three hours to run. Replays
without `--pace` are fast processing smokes and do not measure Linear Road
response times.

For the full one-expressway sample, the MITSIM archive includes scripts that
generate the two historical CSV relations:

```sh
tar -xzf mitsim.tar.gz historical-stats.pl historical-tolls.pl
perl historical-stats.pl 0
max_vid=$(awk -F, '$1 == 0 && $3 > max { max = $3 } END { print max }' datafile3hours.dat)
perl historical-tolls.pl 1 "$max_vid" .
```

Then run all input and query types through the paced DataStream executor:

```sh
cargo run -p flink-rs-linearroad --release -- \
  --input datafile3hours.dat --output-dir target/linearroad-full \
  --segment-history xway0.historical-stats \
  --toll-history historical-tolls.out --runtime --pace \
  --legacy-validator-compat
```

Choose `--start-dow <0..6>` to set the simulation's weekday when interpreting
travel-time history; the default is 0 (Sunday). Use
`--travel-time-encoding one-based` for feeds whose DOW and TOD fields use the
paper's 1-based numbering. If history files are omitted, missing lookups return
zero, so the resulting type 3 and type 4 values are not suitable for validator
comparison.

Accident candidates follow the bundled legacy validator's `speed=0` prefilter;
the paper's Stop predicate uses four repeated positions without that filter.
By default, an accident clears when a participant moves two miles. Use
`--legacy-validator-compat` to match the bundled 2004 checker's offline stop
grouping and 120-second checks. It can merge repeated stops at one position
into a longer accident window.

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

## DSPBench fraud detection

The `flink-rs-dspbench` package runs DSPBench's local Markov predictor. It
groups by card, keeps the latest five states, scores adjacent transitions by
their miss probabilities, and emits scores above the default `0.96` threshold.
The embedded transition matrix is from the
[DSPBench repository](https://github.com/GMAP/DSPBench). A deterministic source
is used by default; pass the DSPBench `card,transaction,state` CSV to run its
provided workload data.

```sh
cargo run --release -p flink-rs-dspbench
cargo run --release -p flink-rs-dspbench -- \
  --input /path/to/DSPBench/dspbench-flink/data/credit-card.dat
```

This ports the default DSPBench Markov configuration into the synchronous
local executor. Its throughput is not comparable to a distributed DSPBench
result.

## DEBS 2014 Smart Homes

The `flink-rs-debs2014` package runs the [Grand Challenge's two queries](https://debs.org/grand-challenges/2014/)
over timestamp-ordered seven-column measurements. Load prediction keeps per-plug
and per-house slice averages for 1, 5, 15, 60, and 120 minutes and uses prior
days at the same time-of-day as the model. Outlier detection maintains exact
sliding medians for one-hour and 24-hour windows and emits a house percentage
only when that percentage changes.

```sh
cargo run --release -p flink-rs-debs2014
cargo run --release -p flink-rs-debs2014 -- \
  --input /path/to/smart-home.csv --max-records 100000 --query all
```

With no input path, the runner creates two deterministic days of measurements
at 30-second intervals so both queries produce results. The local executor
buffers bounded input and output in memory, so keep file runs bounded. The
official challenge's test file contains 100 million events, and its full data
file is available by request; this local runner does not report official DEBS
throughput or latency results.

## DEBS 2022 market-data workload

The `flink-rs-debs2022` package replays the [DEBS 2022 Grand Challenge](https://2022.debs.org/call-for-grand-challenge-solutions/)
market-data queries over the official CSV export. It groups trades by symbol
and five-minute tumbling window, carries the last price in each window into
EMA(38)/EMA(100), and detects buy/sell crossovers. Each output also carries the
latest three advices for its symbol.

Download one or more CSV files from the [official dataset](https://doi.org/10.5281/zenodo.6382482)
and run a bounded replay:

```sh
cargo run --release -p flink-rs-debs2022 -- --input data/debs2022-gc-trading-day-08-11-21.csv --limit 1000000
cargo run --release -p flink-rs-debs2022 -- --input data/debs2022-gc-trading-day-08-11-21.csv --input data/debs2022-gc-trading-day-09-11-21.csv
```

The dataset is licensed CC BY-NC-SA 4.0 and is not included here. The runner
reports CSV rows, priced events, query outputs, crossovers, elapsed time,
throughput, and an output checksum. It reads the challenge's global CEST times
as UTC+02:00 and keeps the fourth fractional-second digit for ordering events
that fall in the same millisecond. The bounded local replay emits a final
watermark to flush its last window. It does not implement the challenge
platform's dynamic subscriptions or remote evaluation API, so its numbers are
local workload results, not DEBS challenge rankings.

## Theodolite workload shapes

The `flink-rs-theodolite` package runs local versions of the four
[Theodolite workloads](https://www.theodolite.rocks/theodolite-benchmarks/),
using a deterministic sensor/value sequence and epoch-based event timestamps:
UC1 converts and writes each sensor record, UC2 computes sensor statistics in
tumbling event-time windows, UC3 groups by sensor and hour before sliding
window aggregation, and UC4 expands sensor readings to configured ancestor
groups before window aggregation.

```sh
cargo run --release -p flink-rs-theodolite -- --uc 2 --events 100000 --load 10000
cargo run --release -p flink-rs-theodolite -- --uc 3 --events 10000 --load 1000 --utc-offset-minutes 60 --trigger-interval-ms 1000
cargo run --release -p flink-rs-theodolite -- --uc 4 --events 100000 --no-pace --sensors 10000 --hierarchy-levels 4
```

The runner reports input throughput, output count, a checksum, and average and
histogram-based latency bounds. UC1 converts readings to a synthetic JSON
summary and hashes the output; its schema and sink do not match the official
converter and storage adapter. UC3 groups by a fixed UTC offset, without
daylight-saving transitions, and emits early updates on a processing-time
interval. Its finite local run also emits a final result at the window cleanup
watermark. UC4 is a fan-out smoke shape: it sends raw readings directly to
static ancestor groups and computes tumbling-window statistics. It does not
implement UC4's latest-value state, add/remove tombstones, dynamic registry
stream, or feedback topology, so its results are not UC4-compatible.

These local runs check workload shapes in the synchronous single-process
executor. They do not measure Theodolite's Kubernetes resource scaling, demand
or capacity metrics, or qualify as official Theodolite results. Theodolite
measures those outcomes across resource and input-load configurations using
its deployment framework and SLOs.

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

## Apache Flink JMH workload ports

The `flink-rs-flink-jmh` Criterion suite ports the four Flink
[`WindowBenchmarks`](https://github.com/apache/flink-benchmarks/blob/master/src/main/java/org/apache/flink/benchmark/WindowBenchmarks.java)
cases (global, tumbling, sliding, and session windows) and the tuple and array
[`KeyByBenchmarks`](https://github.com/apache/flink-benchmarks/blob/master/src/main/java/org/apache/flink/benchmark/KeyByBenchmarks.java)
cases. It uses the same event schedule, key counts, window lengths, and doubled
window values. The Rust harness uses lazy record generation and a no-op sink
for timed runs; it checks result summaries outside the timed section. Criterion
is used because JMH runs Java code, so these are not direct Flink-vs-Rust JMH
comparisons. The local executor also does not perform Flink's parallel network
shuffle.

```sh
cargo bench -p flink-rs-flink-jmh --bench flink_jmh_port
FLINK_RS_JMH_RECORDS=7000000 \
FLINK_RS_JMH_TUPLE_KEYBY_RECORDS=15000000 \
FLINK_RS_JMH_ARRAY_KEYBY_RECORDS=7000000 \
  cargo bench -p flink-rs-flink-jmh --bench flink_jmh_port
```

The default is 100,000 records per case for a quick local run. The heavier
command uses the invocation sizes from Apache Flink's source. Set
`FLINK_RS_JMH_FILTER` to a workload name (for example, `tumblingWindow`) to
run one case.

One 2026-11-11 Criterion run on an Apple Silicon Mac, with 100,000 records per
case, measured 3.76 M records/s for global windows, 3.70 M for tumbling
windows, 0.86 M for sliding windows, 1.18 M for session windows, 11.23 M for
tuple key-by, and 8.88 M for array key-by. These figures describe this local
executor and machine only.

See the [roadmap](https://github.com/fallintoplace/flink-rs/blob/main/ROADMAP.md)
for the path toward the full Flink feature set.

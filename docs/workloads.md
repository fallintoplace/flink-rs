# Workloads

These examples show how `flink-rs` handles streaming patterns across several
well-known workloads. Commands run from the repository root. Generators use
repeatable data so you can compare runs with the same settings.

## Nexmark

Run one query or all 13 numbered queries (Q0 through Q12):

```sh
cargo run --release -p flink-rs-nexmark -- --query 0 --events 100000
cargo run --release -p flink-rs-nexmark -- --query all --events 100000
```

The auction stream exercises maps, filters, joins, keyed windows, sessions,
processing-time windows, and a file sink. Tune windows with `--window-ms`,
`--slide-ms`, `--session-gap-ms`, and `--processing-window-ms`.

## Yahoo Streaming Benchmark

Run the advertising pipeline with generated JSON events:

```sh
cargo run --release -p flink-rs-ysb
cargo run --release -p flink-rs-ysb -- --events 10000 --load 1000
```

The pipeline follows Yahoo's
[advertising benchmark](https://github.com/dataArtisans/yahoo-streaming-benchmark/blob/master/flink-benchmarks/src/main/java/flink/benchmark/AdvertisingTopologyFlinkWindows.java):
it filters view events, looks up campaigns, and counts views in event-time
windows with early updates. Campaigns and results stay in memory by default;
pass `--redis-url redis://...` to connect Redis.

## DSPBench fraud detection

Run the local Markov predictor with generated transactions or a DSPBench CSV:

```sh
cargo run --release -p flink-rs-dspbench
cargo run --release -p flink-rs-dspbench -- \
  --input /path/to/DSPBench/dspbench-flink/data/credit-card.dat
```

The predictor keeps recent states per card and scores transitions using the
embedded [DSPBench model](https://github.com/GMAP/DSPBench). The model's license
is included at `crates/flink-rs-dspbench/src/data/MODEL-LICENSE.md`.

## DEBS 2014 Smart Homes

Run both Smart Homes queries with generated measurements, or supply a CSV:

```sh
cargo run --release -p flink-rs-debs2014
cargo run --release -p flink-rs-debs2014 -- \
  --input /path/to/smart-home.csv --max-records 100000 --query all
```

The [Grand Challenge](https://debs.org/grand-challenges/2014/) workloads cover
load prediction and outlier detection with sliding medians. The generated
source creates two days of timestamped measurements.

## DEBS 2022 market data

Replay one or more CSV files from the challenge dataset:

```sh
cargo run --release -p flink-rs-debs2022 -- \
  --input data/debs2022-gc-trading-day-08-11-21.csv --limit 1000000
```

The workload aggregates trades into five-minute windows, updates EMA(38) and
EMA(100) per symbol, and detects buy/sell crossovers. Download the
[challenge dataset](https://doi.org/10.5281/zenodo.6382482), licensed CC
BY-NC-SA 4.0, and pass additional files with repeated `--input` options.

## Linear Road

Run a feed through the DataStream executor and write validator-format output:

```sh
cargo run --release -p flink-rs-linearroad -- \
  --input datafile20seconds.dat --output-dir target/linearroad --runtime
```

Add `--pace` to process events on their simulation timestamps. History files
and weekday settings let you explore the travel-time and toll queries.

## Theodolite workload shapes

Choose a use case with `--uc` and set its input size and rate:

```sh
cargo run --release -p flink-rs-theodolite -- \
  --uc 1 --events 10000 --load 1000
cargo run --release -p flink-rs-theodolite -- \
  --uc 2 --events 100000 --load 10000
cargo run --release -p flink-rs-theodolite -- \
  --uc 3 --events 10000 --load 1000 --utc-offset-minutes 60
cargo run --release -p flink-rs-theodolite -- \
  --uc 4 --events 100000 --sensors 10000 --hierarchy-levels 4
```

The four [Theodolite use cases](https://www.theodolite.rocks/theodolite-benchmarks/)
explore conversion, sensor statistics, sliding aggregation, and hierarchical
fan-out.

## TPCx-IoT-style workload

Start two local Machbase Neo instances, then stream records to both endpoints:

```sh
docker run -d --name machbase-neo-1 -p 5654:5654 machbase/machbase-neo:v8.7.1
docker run -d --name machbase-neo-2 -p 5655:5654 machbase/machbase-neo:v8.7.1
```

Wait until both HTTP APIs answer:

```sh
curl 'http://127.0.0.1:5654/db/query?q=select%201'
curl 'http://127.0.0.1:5655/db/query?q=select%201'
```

Then run the workload:

```sh
cargo run --release -p flink-rs-tpcx-iot -- \
  --events 2000 --batch-size 100 --workers 4 --query-every-batches 2
```

The runner generates deterministic sensor records, writes batches to the
configured endpoints, and reports row counts and query results.

## Flink JMH ports

Run local Criterion ports of Flink's window and key-by benchmark cases:

```sh
cargo bench -p flink-rs-flink-jmh --bench flink_jmh_port
FLINK_RS_JMH_FILTER=tumblingWindow \
  cargo bench -p flink-rs-flink-jmh --bench flink_jmh_port
```

The port follows Flink's
[window](https://github.com/apache/flink-benchmarks/blob/master/src/main/java/org/apache/flink/benchmark/WindowBenchmarks.java)
and
[key-by](https://github.com/apache/flink-benchmarks/blob/master/src/main/java/org/apache/flink/benchmark/KeyByBenchmarks.java)
workload schedules. It measures the local executor with Criterion and checks
output summaries outside the timed section. The default uses 100,000 records
per case. Set `FLINK_RS_JMH_RECORDS`, `FLINK_RS_JMH_TUPLE_KEYBY_RECORDS`, and
`FLINK_RS_JMH_ARRAY_KEYBY_RECORDS` to choose larger input sizes. Apache's
source invocation sizes are:

```sh
FLINK_RS_JMH_RECORDS=7000000 \
FLINK_RS_JMH_TUPLE_KEYBY_RECORDS=15000000 \
FLINK_RS_JMH_ARRAY_KEYBY_RECORDS=7000000 \
  cargo bench -p flink-rs-flink-jmh --bench flink_jmh_port
```

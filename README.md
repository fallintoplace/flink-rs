# flink-rs

**Stream processing in Rust, with a Flink-inspired DataStream API.**

[![Rust CI](https://github.com/fallintoplace/flink-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/fallintoplace/flink-rs/actions/workflows/ci.yml)

`flink-rs` helps you build typed streaming pipelines and explore familiar
DataStream patterns in Rust. The workspace includes a local execution engine,
time-based windows, and runnable workloads from streaming benchmarks.

## Get started

Run the complete Nexmark query suite with a deterministic auction stream:

```sh
cargo run --release -p flink-rs-nexmark -- --query all --events 100000
```

Each query prints its input count, output count, elapsed time, throughput, and
checksum. See the [workload guide](docs/workloads.md) for more ways to explore
the project.

## Build a stream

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

## What you can explore

- **Typed pipelines:** sources, maps, filters, flat maps, connected streams,
  unions, and sinks.
- **Keyed streams:** per-key reductions and rich user functions with lifecycle
  hooks.
- **Process functions:** timestamped callbacks and typed side outputs on
  unkeyed streams, with state and timers on keyed streams.
- **Time-based processing:** event-time and processing-time windows, sessions,
  triggers, allowed lateness, and late-data side outputs.
- **Local execution:** bounded and polling sources with watermarks, timers, and
  validated execution plans.
- **Runnable workloads:** Nexmark, Yahoo Streaming Benchmark, DSPBench, DEBS
  2014 and 2022, Linear Road, Theodolite, TPCx-IoT-style, and Flink JMH ports.

Explore the API, run the workloads, and follow upcoming work on the
[roadmap](ROADMAP.md).

## Local benchmark snapshot

A Criterion run on Apple Silicon (500,000 records per case, 2026-11-12):

| Workload | Million records/s |
| --- | ---: |
| Global windows | 4.85 |
| Tumbling windows | 4.36 |
| Sliding windows | 2.03 |
| Session windows | 1.91 |
| Tuple key-by | 10.45 |
| Array key-by | 8.79 |

Run the full local suite with:

```sh
cargo bench -p flink-rs-flink-jmh --bench flink_jmh_port
```

Set `FLINK_RS_JMH_FILTER` to a workload name, such as `tumblingWindow`, to
focus on one case. See the [benchmark guide](docs/workloads.md#flink-jmh-ports)
for full-size options and details about the measurement setup.

## Project

- [DataStream API guide](docs/guide.md)
- [Workload guide](docs/workloads.md)
- [Roadmap](ROADMAP.md)
- [Source code](crates/)

Licensed under MIT or Apache-2.0.

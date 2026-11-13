# flink-rs

**Rust stream processing inspired by Apache Flink's DataStream API.**

[![Rust CI](https://github.com/fallintoplace/flink-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/fallintoplace/flink-rs/actions/workflows/ci.yml)

`flink-rs` helps you build typed streaming pipelines in Rust and explore familiar
Apache Flink DataStream patterns. The workspace includes a local execution
engine, time-based windows, and runnable streaming benchmarks. Use it in
real-time analytics, event-driven systems, and AI data pipelines.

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

- **Typed pipelines:** sources, maps, filters, flat maps, unions, and sinks.
- **Keyed streams:** per-key reductions and rich user functions with lifecycle
  hooks.
- **Time-based processing:** event-time and processing-time windows, sessions,
  triggers, allowed lateness, and late-data side outputs.
- **Local execution:** bounded and polling sources with watermarks, timers, and
  validated execution plans.
- **Runnable workloads:** Nexmark, Yahoo Streaming Benchmark, DSPBench, DEBS
  2014 and 2022, Linear Road, Theodolite, TPCx-IoT-style, and Flink JMH ports.

Explore the API, run the workloads, and follow project plans in the
[roadmap](ROADMAP.md).

## Local benchmark snapshot

A local Criterion run on Apple Silicon (500,000 input records per case,
2026-11-13; rates use input records divided by median runtime):

| Workload | Million records/s |
| --- | ---: |
| Global windows | 5.17 |
| Tumbling windows | 4.93 |
| Sliding windows | 2.28 |
| Session windows | 2.01 |
| Tuple key-by | 10.86 |
| Array key-by | 10.88 |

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

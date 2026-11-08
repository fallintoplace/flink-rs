# flink-rs

A Rust implementation of Apache Flink's stream processing model.

The project follows the behavior of Apache Flink's `master` branch. The current
reference snapshot is `4fb928ed93fcb24b58beba1b5e5d55b8168b1752`.

## Current scope

`flink-rs-core` provides timestamped stream records, periodic bounded and
ascending watermark generators, multi-input watermark handling, time windows,
and aligned tumbling and sliding event-time window assigners. Window assignment
follows Flink's offset and negative-timestamp semantics, with checked errors at
integer boundaries.

See the [roadmap](https://github.com/fallintoplace/flink-rs/blob/main/ROADMAP.md)
for the path toward the full Flink feature set.

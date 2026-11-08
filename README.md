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

`flink-rs-streaming` provides typed bounded collection sources, `map`,
`try_map`, `flat_map`, `filter`, `key_by`, per-key `reduce`, `union`, sinks, a
validated execution plan, and a synchronous local executor. Keyed reductions
emit an updated aggregate for each input record. Record timestamps survive
transformations, and multiple branches share each upstream result.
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

The local executor keeps bounded edge outputs in memory and runs one job at a
time per environment. It does not provide parallel execution, unbounded
sources, durable keyed state, checkpointing, or distributed scheduling yet.

See the [roadmap](https://github.com/fallintoplace/flink-rs/blob/main/ROADMAP.md)
for the path toward the full Flink feature set.

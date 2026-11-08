# Roadmap

The goal is a Rust-native stream processing engine with Apache Flink-compatible
semantics. Compatibility is measured against the upstream Flink source and
behavior, not just a similarly named API.

## Core event-time semantics

- [x] Timestamped records with explicit missing timestamps
- [x] Watermarks and active/idle status signals
- [x] Periodic bounded-out-of-orderness and ascending timestamp generators
- [x] Multi-input watermark valve with idle unblocking, max-watermark flush,
      and reactivation catch-up
- [x] Half-open time windows and offset-aware tumbling/sliding assignment
- [x] Negative timestamp, boundary, fan-out, and integer-overflow handling
- [ ] Latency markers, record attributes, and tumbling-window staggering
- [ ] Source idleness detection and multi-subpartition input handling
- [ ] Event-time timers, triggers, late data, and window state

## DataStream API and execution

- [x] Bounded collection and timestamped-record sources; typed map, try-map,
      flat-map, filter, union, and sinks
- [x] Validated sink-reachable stream graph and deterministic execution plan
- [x] Synchronous bounded local execution with sink lifecycle and record counts
- [x] Local key selection and per-key reductions that emit on each input
- [ ] Physical key partitioning, side outputs, rich transforms, value
      serializers, and task-edge copy semantics
- [ ] Operator lifecycle for every transform, task chaining, and incremental
      input processing
- [ ] Mailbox processing, asynchronous I/O, backpressure, and metrics

## State and fault tolerance

- [ ] Keyed and operator state with serializers and schema evolution
- [ ] Checkpoints, savepoints, exactly-once recovery, and state backends
- [ ] Restart strategies, task failure handling, and rescaling

## Distributed runtime and user-facing APIs

- [ ] Job submission, scheduling, worker processes, RPC, and network shuffle
- [ ] Table API and SQL planning, catalogs, and execution
- [ ] Connectors, formats, deployment modes, REST APIs, and command-line tools
- [ ] Compatibility, fault-injection, throughput, latency, and recovery benchmarks

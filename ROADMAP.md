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
- [x] Distinct global windows with custom triggers, retained state, and
      end-of-stream reductions and aggregations
- [x] Tumbling and sliding processing-time windows with timer-driven firing
      and cleanup in bounded and polling executions
- [x] Negative timestamp, boundary, fan-out, and integer-overflow handling
- [x] Latency markers and backlog record attributes through transforms and
      union combination
- [x] Tumbling-window staggering with aligned, random, and natural policies
- [x] Source idleness detection for watermark generators
- [x] Core watermark aggregation for multiple subpartitions per input channel
- [x] Bounded-source routing for physical input subpartitions through the
      watermark valve
- [x] Default event-time triggers and keyed window state for tumbling/sliding
      reductions, allowed lateness, cleanup, late refiring, and typed late-data
      side outputs
- [x] Fixed-gap and dynamic-gap event-time sessions with per-key merging
- [x] Fixed-gap and dynamic-gap processing-time sessions with per-key merging
- [x] Custom triggers with per-window state, event-time timers, bounded-input
      processing-time timers, fire/purge results, and session-state merging
- [x] User-defined pairwise window-merging policies for event-time assigners
- [x] Processing-time window timers during polling-source waits on supported
      graphs, including multi-source unions

## DataStream API and execution

- [x] Bounded collection, event, and polling sources; typed map, try-map,
      flat-map, try-flat-map, filter, and try-filter on ordinary and keyed
      streams; union and sinks
- [x] Validated sink-reachable stream graph and deterministic execution plan
- [x] Synchronous bounded local execution with sink lifecycle and record counts
- [x] Local key selection, per-key reductions, and first/last-tie min/max
      selection with fallible selectors that emit on each input
- [x] Watermark/status, latency-marker, and record-attribute propagation
      through transforms; round-robin unions with watermark alignment and
      backlog combination; keyed windows, session merging, and tagged side outputs
- [x] Stateful rich map, flat-map, and filter transforms with per-execution
      open and close lifecycle hooks on ordinary and keyed streams
- [x] Rich bounded sources with per-execution open, run, and close hooks
- [x] Rich per-key reductions and per-window reductions and aggregations with
      per-execution lifecycle hooks
- [x] Window aggregations with distinct input, accumulator, and result types,
      including accumulator merging for session windows
- [x] Window `min_by`/`max_by` selection with first/last tie policies,
      fallible selectors, and stable tie order across session merges
- [x] Fallible window aggregation with record-indexed callback errors
- [x] Polling-source open and close lifecycle hooks
- [x] Typed local JSON Lines source with blank-line skipping
- [x] Serde-encoded local JSON Lines sink
- [x] Flink key-group hash mixing, owner ranges, and subtask assignment
      primitives; keyed reduce and window state carry their owner in the local
      executor
- [ ] Physical key routing for operators scheduled on separate worker
      subtasks and network shuffle
- [x] Versioned stream-element framing with caller-provided value serializers
- [x] Bounded serialized local task-edge buffers with record routing,
      control-event broadcast, completion markers, and backpressure
- [x] TCP task-edge senders, bounded consumers, and routed producers with
      validated handshakes, key-group metadata, fair fan-in, and completion
      and error propagation
- [x] Reusable TCP task-edge stage runner with per-source record indexes,
      explicit output routes, panic reporting, and failure propagation
- [x] Opt-in graph integration for serialized local keyed reductions, with
      independent state per destination subtask
- [x] Opt-in rich task-edge keyed reductions with independent reducer state
      and lifecycle hooks per destination subtask
- [x] Opt-in task-edge keyed maps, flat-maps, and filters with stateless,
      fallible, and rich callback support
- [x] Opt-in serialized task-edge maps, flat-maps, and filters for unkeyed
      streams, including side-output branches
- [ ] General graph-edge scheduling, remote network shuffle, and side-output
      routing between independently scheduled tasks
- [x] Incremental input processing for bounded and polling graphs, including
      unions, keyed and window reductions, and tagged side outputs
- [ ] Operator lifecycle for every transform, task chaining, and parallel
      mailbox scheduling
- [ ] Mailbox processing, asynchronous I/O, backpressure, and metrics

## State and fault tolerance

- [ ] Keyed and operator state with serializers and schema evolution
- [ ] Checkpoints, savepoints, exactly-once recovery, and state backends
- [ ] Restart strategies, task failure handling, and rescaling

## Distributed runtime and user-facing APIs

- [ ] Job submission, scheduling, worker processes, RPC, and network shuffle
- [ ] Table API and SQL planning, catalogs, and execution
- [ ] Connectors, formats, deployment modes, REST APIs, and command-line tools
- [x] Local deterministic Nexmark smoke runner for numbered queries Q0-Q12
- [x] Local Yahoo Streaming Benchmark pipeline workload (YSB)
- [x] Local DEBS 2022 offline market-data workload for EMA and crossover queries
- [x] Local Theodolite UC1-UC4 workload-shape runner; UC4 uses static direct ancestor fan-out
- [ ] Compatibility, fault-injection, throughput, latency, and recovery benchmarks

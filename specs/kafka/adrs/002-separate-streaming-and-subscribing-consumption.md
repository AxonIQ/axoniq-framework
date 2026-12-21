# ADR-002: Streaming and subscribing consumption are separate implementations

- Name: Streaming and subscribing consumption are separate implementations
- Status: Accepted
- Date: 2026-12-17
- See also: [ADR-003](./003-failed-events-handled-by-processor.md) — what happens to events whose handling fails

## Context

Axon Framework 5 has two kinds of event sources. A `StreamableEventSource` serves streaming processors, which own
their position as a token and can replay. A `SubscribableEventSource` pushes events to subscribing processors,
which keep no position of their own.

On Kafka the two differ in almost every respect:

| Concern | Streaming | Subscribing |
|---|---|---|
| Partitions | The source assigns all partitions itself, no consumer group | Joins a consumer group, with rebalances |
| Position | The processor's token | Kafka's committed offsets |
| Backpressure | A bounded buffer pauses the consumer | Per-partition pause while processing runs |
| Failures | Ends the stream; the processor's error handling applies | Retry or skip per record, stopped partitions, status |

The Axon Framework 4 extension shared one fetcher between both, which tied their lifecycles and error handling
together.

## Decision

The connector has a `KafkaStreamableEventSource` and a `KafkaSubscribableEventSource` with separate
implementations. What they share is "a thread that polls", which is not worth an abstraction.

### 1. Each poll loop runs on a dedicated thread from a `ThreadFactory`

A poll loop blocks for as long as its source runs. On a shared or bounded `Executor` it can silently starve other
work, or be starved itself. Each source therefore takes a configurable `ThreadFactory`, by default an
`AxonThreadFactory`. Record processing in the subscribable source is ordinary short-lived
work and runs on a configurable `Executor`.

**Not chosen:**

- *Run poll loops on a configurable `Executor`, as the Axon Framework 4 extension did.* A poll loop occupies its
  thread for as long as the source runs. With a shared or bounded pool, poll loops can wait for a free thread forever,
  and nothing reports an error.

### 2. The subscribable source delivers one event per unit of work by default

One event per unit of work gives each event its own context resources (partition, offset, headers), its own
failure handling, and an exact commit point. An opt-in batch mode delivers consecutive records of one partition as
a batch in one unit of work; handlers still receive one event at a time. It trades those properties for
throughput, with one transaction per batch. Events in a batch share one context, so per-record resources are not
available, and a failure retries or skips the whole batch.

### 3. Only subscribable sources report status and health

A subscribable source's failures happen on its own threads, out of sight of the processor, so the source reports
them itself. A streaming source's failures end the stream and show up in the streaming processor's own status.

## Consequences

- Each source can be understood, tuned and tested on its own; a fix in one cannot break the other.
- Some polling code looks alike in both sources.
- Every source holds one thread for as long as it runs.
- Batch mode needs idempotent handling of the whole batch, and handlers that don't depend on per-record context
  resources.

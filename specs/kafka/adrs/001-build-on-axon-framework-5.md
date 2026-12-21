# ADR-001: Build the Kafka connector on Axon Framework 5's abstractions instead of porting the Axon Framework 4 extension

- Name: Build the Kafka connector on Axon Framework 5's abstractions instead of porting the Axon Framework 4 extension
- Status: Accepted
- Date: 2026-12-17
- See also: [ADR-002](./002-separate-streaming-and-subscribing-consumption.md) — how events are consumed;
  [ADR-004](./004-explicit-sinks-and-transactional-publishing.md) — how events are published

## Context

The Axon Framework 4 Kafka extension is built on what Axon Framework 5 replaced: the thread-bound
`CurrentUnitOfWork`, the `Serializer`, `StreamableMessageSource`, and the `Configurer` with its builders.
Axon Framework 5 offers `ProcessingContext`, `MessageStream`, `EventConverter`, `StreamableEventSource`,
`SubscribableEventSource` and the `ComponentRegistry` instead.

A port would keep the old structure on top of new APIs, and carry over defaults that are unsafe, such as
publishing every stored event and committing consumer offsets automatically.

## Decision

The connector is written anew against Axon Framework 5's abstractions. Kafka is a sink for events and a source
for event processors, configured as components like any other.

With it come these changes in behaviour:

- **Nothing is published automatically.** Stored events are internal to an application. Events reach Kafka only
  through a sink: either a handler publishes them, or the application names stored event types that the
  connector forwards to Kafka (an event exposure, see [ADR-004](./004-explicit-sinks-and-transactional-publishing.md)).
  Forwarding starts at the end of the event store, so enabling it does not republish events stored earlier.
- **One `KafkaClientFactory` replaces the producer and consumer factories.** Clients share their settings, each
  component's clients get their own client id, tests and frameworks have a single seam, and Spring Boot maps
  `spring.kafka` settings onto it.
- **A bidirectional `KafkaEventCodec` replaces the message converter.** Producers and consumers must agree on one
  record format, so one type defines both directions. The connector ships a default, a CloudEvents and a legacy
  codec.
- **The legacy format is the compatibility bridge.** The legacy codec and `LegacyKafkaTrackingToken` read and
  write the Axon Framework 4 extension's format, so Axon Framework 4 and 5 applications can share topics, and
  migrated processors keep their progress.
- **Tracking tokens hold the next offset to read**, which is Kafka's own convention for committed offsets.
- **The subscribable source commits offsets only after processing.** Axon Framework 4 left Kafka's auto-commit on
  by default, which commits on a timer and can lose events when the application crashes.
- **There is no Kafka token store.** Processors use the framework's token stores, like for any other source.

## Consequences

- Applications that use the Axon Framework 4 extension must migrate their configuration. The Kafka migration path
  in the reference guide describes the steps.
- Applications that relied on all events being published must expose the event types they want on Kafka.
- Mixed Axon Framework 4 and 5 deployments must use the legacy codec on shared topics until all of them are
  migrated.
- Tokens stored by the Axon Framework 4 extension are read through the legacy token; a processor that stored its
  progress in the Kafka token store must move to a framework token store.

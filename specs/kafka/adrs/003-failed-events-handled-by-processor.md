# ADR-003: Failed events are handled by the event processor, not by Kafka dead-letter topics

- Name: Failed events are handled by the event processor, not by Kafka dead-letter topics
- Status: Accepted
- Date: 2026-12-17
- See also: [ADR-002](./002-separate-streaming-and-subscribing-consumption.md) — the two kinds of source

## Context

A record can fail in two ways: it cannot be decoded into an event, or its event handler fails.

Kafka has no dead-letter topic of its own. The client offers none; Spring Kafka and Kafka Connect offer one as an
opt-in feature. Axon Framework already has a dead-letter queue for event processors. It keeps events in order per
sequence, parks later events of a failed sequence, and has tooling to retry and evaluate them. It is being made
available to subscribing processors too.

## Decision

The subscribable source offers two policies for records whose handling fails: `RETRY` (the default) and `SKIP`.
There is no dead-letter-topic option. Records that cannot be decoded follow the `UndecodableRecordPolicy`.

Users who want to park failed events configure the processor's dead-letter queue, which works the same for every
source.

**Not chosen:**

- *Let the subscribable source write failed records to a dead-letter topic.* It would only work for
  subscribing processors, so streaming processors reading the same topic would need a different mechanism. It would
  also duplicate the processor's dead-letter queue without keeping events of a sequence in order.
- *Offer a dead-letter topic as an error handler that any event processor can use.* Not now: it is only worth
  building if users need failed events on a Kafka topic, for consumers outside Axon Framework to read.

## Consequences

- Parking failed events needs a dead-letter queue with a storage backend.
- `SKIP` loses the event; it is only logged.
- `RETRY` blocks the record's partition until handling succeeds.
- Consumers outside Axon Framework cannot read failed events from a topic. Revisit if that demand appears.

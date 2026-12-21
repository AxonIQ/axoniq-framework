# ADR-004: Events are published through explicit sinks, with one Kafka transaction per processing context

- Name: Events are published through explicit sinks, with one Kafka transaction per processing context
- Status: Accepted
- Date: 2026-12-17
- See also: [ADR-001](./001-build-on-axon-framework-5.md) — why nothing is published automatically

## Context

Events an application stores are its internal model; events on Kafka are a contract with other systems. Which
events cross that line, and with which key, is a choice the application makes per event type.

A Kafka producer can run one transaction at a time. Consumers with `isolation.level=read_committed` see a
transaction's records only once it commits, and all of them together. Kafka fences an older producer when a new
one initializes with the same `transactional.id`, and aborts the older producer's open transaction.

Every send can block the caller up to the producer's `max.block.ms`: while it fetches metadata, or while its buffer
is full. That holds for every Kafka producer, transactional or not.

## Decision

### 1. Events reach Kafka only through named sinks, in one of two ways

A `KafkaEventSink` is a named `EventSink` component that writes events to Kafka. Nothing writes to a sink unless the
application asks for it, in one of two ways:

- **A handler publishes an event.** Any message handler can publish events to a sink; see decision 2. These are
  usually events created for other systems, separate from the events the application stores.
- **The application exposes stored events.** The application names event types from its own event store that should
  also appear on Kafka, for example `exposeEvents("parcel-exposure", "outbound", ParcelDispatched.class)`. The
  connector then runs an event processor, called an event exposure, that reads those event types from the event store
  and forwards each one, unchanged, to the named sink. The exposure starts at the end of the event store, so enabling
  it does not republish events stored earlier.

### 2. Handlers can make outgoing events explicit with a `KafkaEventAppender`

A sink is an ordinary named `EventSink` component, so everything Axon Framework offers for publishing works with it:
an `EventGateway` over the sink, or an `EventAppender` for the sink in the current `ProcessingContext`.

Appending to the application's own event store and appending to a topic that the whole organization reads are
different acts, but an `EventAppender` reads the same for both. `KafkaEventAppender.forContext(context, sink)`
returns an `EventAppender` whose type shows that the events leave the application. Using it is recommended, not
required.

**Not chosen:**

- *A dedicated Kafka publisher or gateway type.* An `EventGateway` already says that it publishes; a Kafka-specific
  variant would add a type without adding clarity.
- *A `KafkaEventAppender` handler parameter with its own parameter resolver.* With several sinks it needs its own
  qualifier annotation to pick one. Injecting the named sink and calling `forContext` costs one line instead.

### 3. In `TRANSACTIONAL` mode, one Kafka transaction spans a processing context

`ConfirmationMode` is `NONE`, `WAIT_FOR_ACK` (the default) or `TRANSACTIONAL`. In `TRANSACTIONAL` mode all events a
processing context publishes go into one Kafka transaction, which commits when the context commits. A context's
events become visible to `read_committed` consumers together, or not at all.

**Not chosen:**

- *A transaction per event, committed right away, as the Axon Framework 4 extension did.* When a processing context
  rolls back, the events it already published stay on Kafka, so consumers can see part of a context's events.

### 4. Transactional producers come from a pool that reuses ids lowest-first

Contexts run concurrently, so a sink keeps a pool of transactional producers. A new producer takes the lowest free
transactional id. A restarted instance therefore reuses the ids of its predecessor, which fences that
predecessor's leftover producers and aborts their open transactions. Idle producers above a configurable cap are
closed.

**Not chosen:**

- *A new, ever-increasing transactional id for every producer, as the Axon Framework 4 extension did.* After a restart
  no id is reused, so Kafka never fences the previous run's producers. Their open transactions keep blocking
  `read_committed` consumers until they time out.

### 5. Sends happen on the caller's thread

A send may block up to `max.block.ms`. Outside a processing context, the transaction commit can be moved to a
configured executor. Transactional producers are created when first needed, so the first transactional publication
also waits for `initTransactions`.

### 6. Exposed events are keyed by their stream identifier, when the event store has one

A record's key decides its partition, and Kafka only orders records within a partition. Events that consumers need
in order must therefore share a key.

Aggregate-based event stores append every event to one stream, identified by a single identifier: the aggregate
identifier of Axon Framework 4, which the aggregate-based storage of Axon Server and JPA still records for each event.
When an exposure reads events from such a store, it uses that identifier as the record key, so all events of one
stream land in one partition, in order. Tag-based event stores have no such identifier: an event can carry several
tags and none of them is the stream. Their events get the key the sink's `RecordKeyResolver` gives them.

Only an exposure uses the stored identifier, because only there is the event being handled the event being
published. A handler that publishes a new event would otherwise key it with the identifier of the event that
triggered it. Everywhere else, the sink's `RecordKeyResolver` decides: no key, a key from metadata, or a custom key.

## Consequences

- `TRANSACTIONAL` needs a transactional id prefix that is unique per application instance and stable across its
  restarts. Instances sharing a prefix fence each other.
- Publishing from a streaming processor's handler is at-least-once only when the token store joins the context's
  transaction.
- Consumers must use `read_committed` to benefit from transactions.
- A slow or unavailable cluster blocks the publishing thread up to `max.block.ms`.
- With a tag-based event store, exposed events get no key unless the sink's `RecordKeyResolver` provides one. They
  then spread over partitions, and consumers see no ordering between them.

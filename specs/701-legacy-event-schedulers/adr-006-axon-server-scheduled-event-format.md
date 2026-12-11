# ADR 006: Axon Framework 5 schedules events on Axon Server under the payload's class name, as Axon Framework 4 did

- **Date:** 2026-12-02
- **Issue:** #701, "Move `EventScheduler` to `axon-legacy`".
- **Builds on:** [ADR 003](adr-003-fired-event-message-type.md): it resolves the message type on the node that
  fires an event, which Axon Server's scheduler does not have.
- **Builds on:** [ADR 005](adr-005-axon-server-event-scheduler.md): it ports the Axon Server event scheduler.
- **Builds on:** [#3065 ADR 005](../3065-legacy-deadlines/adr-005-deadline-stored-job-format.md): the deadlines
  store the payload's class name for the same reason.

## Context

The Axon Server event scheduler sends the complete event to Axon Server. Axon Server stores it and appends it to the
context's event store when it is due. On firing, it changes only the timestamp. No Axon Framework 5 code runs then.

So the stored type name has two readers. An Axon Framework 4 node loads it as a class. An Axon Framework 5 node
builds the event's `MessageType` from it, and event handlers subscribe by that name.

The two names differ for many payloads. Axon Framework 5 names a nested class by package and simple name, so
`com.example.Events$Placed` becomes `com.example.Placed`. An `@Event` name or a custom message type resolver gives
yet another name. Axon Framework 4 cannot load any of these.

The deadlines and the Quartz, JobRunr and db-scheduler event schedulers avoid the conflict. They store the class name,
and the firing Axon Framework 5 node resolves the message type. Axon Server's scheduler offers no such step.

## Decision

An Axon Framework 5 node stores a scheduled event as Axon Framework 4's scheduler did: the payload under its class
name, without a revision, in Axon Framework 4's payload layout. A scheduled event message adds only its identifier and
metadata, as in Axon Framework 4; its type is not stored. *(one-way)*

During a rolling upgrade, Axon Framework 4 nodes read the stored events and may also fire Sagas on them. Each of them
must load the payload, whatever its class. Events that Axon Framework 4 scheduled reach Axon Framework 5 the same
way, so both kinds look alike to an Axon Framework 5 node. Event transformation maps them all to Axon Framework 5
names, as it does for any stored Axon Framework 4 event.

The Quartz, JobRunr and db-scheduler event schedulers also keep only the payload and metadata of an event message.

## Approach

The scheduler writes the payload as the deadlines and the other event schedulers write theirs, through the shared
stored-message conversion, whether it is given plain or in an event message. It needs no message type resolver. Metadata goes as text. Axon Server adds the timestamp when it fires the event.

## Options considered

| Option | Why not |
|---|---|
| **Class name, as Axon Framework 4 and the deadlines** | Selected. |
| The `MessageType` from the message type resolver, as a published event | Axon Framework 4 nodes cannot load nested classes, `@Event` names or custom names. |
| The resolver's type by default, with a documented resolver override for rolling upgrades | Every application with nested payload classes must find and configure the override, or its Axon Framework 4 nodes fail. |
| Class name for a plain payload, while an event message keeps its own type | Axon Framework 4 nodes cannot load an event message whose type is no class name. Its payload would have to be written as for a published event, so a `String` or `byte[]` payload would not match Axon Framework 4's layout even under a class-name type. |

## Consequences

- Axon Framework 4 nodes load the payload of every event that Axon Framework 5 schedules.
- An Axon Framework 5 node reads such an event like a stored Axon Framework 4 event. For a nested class, an `@Event`
  name or a custom resolver, its name differs from the name of the same event published through the event gateway.
  Event handlers and Sagas subscribe by name, so they skip the event without an error.
- Event transformation to the Axon Framework 5 name closes that gap for event handlers and Sagas alike. An event
  handler also receives the event when the payload class has its class name as `@Event` name. That name leaves the
  package out, because the namespace adds it. Sagas ignore `@Event` names. Until they also accept the class name,
  only event transformation serves them.
- A scheduled event message loses its type, also one given on purpose. An Axon Framework 5 node reads it under the
  payload's class name, like a plain payload, and the same remedies apply.
- Events in this format wait in Axon Server until they fire. A later change of format must still handle them.

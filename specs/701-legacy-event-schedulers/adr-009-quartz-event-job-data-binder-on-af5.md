# ADR 009: The Quartz event job data binder stays pluggable and binds only payload and metadata

- **Date:** 2026-11-20
- **Issue:** #701, "Move `EventScheduler` to `axon-legacy`".
- **Builds on:** [ADR 001](adr-001-event-scheduler-packages-and-stored-format.md): Quartz jobs keep the Axon
  Framework 4 format. [ADR 003](adr-003-fired-event-message-type.md): the firing node resolves the message type.

## Context

Axon Framework 4's Quartz event scheduler writes a scheduled event into the job data through a binder. Applications
can plug in their own binder. Its contract takes and returns plain objects. The returned object is an event message
or a payload.

Any node that shares the Quartz store fires a job with its own binder. So Axon Framework 4 and Axon Framework 5 nodes
fire each other's jobs only when their binders read and write the same layout. The Java contract of the binder does
not matter for that.

An Axon Framework 5 event message needs a message type. The stored layout holds only the payload's class name. The
ported Quartz deadline manager has no pluggable binder, because Axon Framework 4 had none for deadlines.

## Decision

The binder stays pluggable. It writes an event message and reads back only its payload and metadata. The job then
resolves the message type and publishes a new event. *(one-way)*

Applications with a custom Axon Framework 4 binder have jobs in their own layout. With a pluggable binder, they port
it and keep those jobs firing, on both versions and during a rolling upgrade. The contract matches what the stored
layout holds, so no binder has to invent a message type.

## Approach

The default binder writes exactly Axon Framework 4's layout through the converter the deadline managers share. It
stores the payload's class name as type, never an Axon Framework 5 message type.

## Options considered

| Option | Why not |
|---|---|
| **Keep the binder pluggable, binding an event message and returning payload and metadata** | Selected. |
| Keep Axon Framework 4's contract of plain objects | The default binder would need a message type it cannot know, and the contract stays untyped. |
| Drop the extension point, as the deadline managers do | Jobs of a custom Axon Framework 4 binder fail on Axon Framework 5, and Quartz deletes them. |

## Consequences

- With the default binder, Axon Framework 4 and Axon Framework 5 nodes fire each other's Quartz jobs.
- An application with a custom Axon Framework 4 binder ports it to the new contract and keeps its layout.
- The binder contract differs from Axon Framework 4's. It also differs from the deadline managers, which have no
  pluggable binder.
- The binder is public API. A later change to its contract breaks the binders applications ported.

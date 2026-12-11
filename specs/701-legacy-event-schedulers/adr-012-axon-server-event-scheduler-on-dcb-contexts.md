# ADR 012: The Axon Server event scheduler serves DCB contexts on Axon Server 2026.1.3 and later

- **Date:** 2026-12-02
- **Issue:** #701, "Move `EventScheduler` to `axon-legacy`".
- **Supersedes in part:** [ADR 005](adr-005-axon-server-event-scheduler.md): its decision that DCB contexts are not
  supported.
- **Builds on:** [ADR 006](adr-006-axon-server-scheduled-event-format.md): the format of the events it schedules.

## Context

ADR 005 ports the Axon Server event scheduler so that Axon Framework 5 nodes cancel and reschedule the events that
Axon Framework 4 scheduled. It left DCB contexts out, because Axon Server's scheduler then served only
aggregate-based contexts.

Axon Server has changed since. It serves the event API of Axon Framework 4 clients on DCB contexts too. It migrates an
aggregate-based context to a DCB context in place, under the same name. From 2026.1.0, events still scheduled in a
migrated context fire into the DCB context. From 2026.1.3, the scheduler API also accepts schedule, reschedule and
cancel calls for a DCB context. Axon Server appends a fired event there without tags.

So an application can migrate its context to DCB before or while it moves to Axon Framework 5. The events its Sagas
scheduled on Axon Framework 4 then wait in a DCB context.

## Decision

The Axon Server event scheduler serves DCB contexts, on Axon Server 2026.1.3 and later.

Without it, an application that migrates its context to DCB can no longer cancel the events that its Sagas scheduled.
That is the case ADR 005 ported the scheduler for. The scheduler needs no change for it: it sends the same calls to
any context, and Axon Server decides.

## Options considered

| Option | Why not |
|---|---|
| **Serve DCB contexts on Axon Server 2026.1.3 and later** | Selected. |
| Keep DCB contexts unsupported | An application that migrated its context loses the means to cancel its Axon Framework 4 schedules, although Axon Server supports them. |

## Consequences

- An application cancels and reschedules its Axon Framework 4 schedules after it migrates its context to DCB.
- A fired event in a DCB context has no tags, as it had no aggregate in an aggregate-based context. Event processors
  receive it. Sourcing an entity by tags, and the consistency checks of a DCB append, do not see it.
- Applications on a DCB context need Axon Server 2026.1.3 or later. On 2026.1.0 to 2026.1.2, migrated events fire but
  cannot be cancelled. Older versions reject each call for a DCB context at once.
- The migration path states the Axon Server version an application needs.

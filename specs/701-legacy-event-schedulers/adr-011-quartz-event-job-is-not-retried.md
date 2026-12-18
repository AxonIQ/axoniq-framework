# ADR 011: A failing Quartz event job is not retried, as in Axon Framework 4

- **Date:** 2026-12-02
- **Issue:** #701, "Move `EventScheduler` to `axon-legacy`".
- **Builds on:** [ADR 003](adr-003-fired-event-message-type.md): a payload class that cannot be loaded fails the
  firing. ADR 003 remains accepted. Only its statement that Quartz's refire policy retries such an event is
  corrected here.

## Context

ADR 003 decides that a stored event whose payload class cannot be loaded fails the firing. It expects each
scheduling library to retry the event, and names a Quartz refire policy for that.

Axon Framework 4's Quartz event job had no refire policy. On any failure, it logged the error and failed the job
without asking Quartz to refire it. Quartz then completed the one-shot trigger and deleted the job, so the event was
lost. Only Axon Framework 4's Quartz deadline job had a refire policy, and that one refires immediately, without a
delay.

Quartz itself offers no delayed retry. A job that fails can only be refired at once, or rescheduled by the job.

## Decision

A failing Quartz event job is not retried, as in Axon Framework 4. The job logs the failure, and Quartz deletes it.

Nodes of both versions then handle a failing job the same way during a rolling upgrade. An immediate refire would
loop without pause while a payload class is missing. A delayed retry would be new behaviour that Axon Framework 4
applications never relied on.

## Options considered

| Option | Why not |
|---|---|
| **No retry, as in Axon Framework 4** | Selected. |
| A refire policy as the Quartz deadline manager has | It refires at once and loops while a payload class is missing, which floods the logs and keeps a thread busy. |
| Reschedule the job some minutes later | Departs from Axon Framework 4, and needs a retry setting nobody asked for. |

## Consequences

- With Quartz, an event whose payload class cannot be loaded, or whose publication fails, is lost. The log names the
  job.
- Applications with Quartz keep scheduled payload classes until their events have fired. The migration path says so,
  as for the other libraries in ADR 003.
- The Quartz event scheduler and the Quartz deadline manager handle failures differently, as in Axon Framework 4.

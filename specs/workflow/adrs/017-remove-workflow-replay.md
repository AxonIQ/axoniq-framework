# ADR-017: Remove Workflow Replay

- Name: Remove workflow replay
- Status: Proposed
- Date: 2026-08-31

## Context

The workflow engine currently couples durable workflow restoration to event-processor replay. Restored state is only
current up to a segment's stored token. Events after that token can start, complete, or otherwise change a workflow
before the segment reaches the head of the stream.

Holding workflow bodies until a segment catches up makes a quiet segment hang. A segment notices catch-up only when it
handles one of its own events at or past the startup head, and its backlog may hold only events of other segments.

## Decision

The library deletes `WorkflowEngineReplaySupport` and replaces it with the smaller internal
`WorkflowEngineCatchUpSupport`. The replacement retains only per-segment token catch-up state, with no replay-status
listener, processor-token scanning, or checkpoint responsibility. A segment restores durable workflow state when claimed
and starts workflow bodies at once, also while it still processes its startup backlog.

```mermaid
flowchart LR
    A[Processor startup] --> B[Read per-segment stored tokens]
    B --> C[Capture stream head token]
    C --> D[Segment claimed]
    D --> E[Restore durable workflow state]
    E --> F[Start restored workflow bodies]
    F --> G[Process backlog events]
```

This is safe without a gate. Restore reads the store head, so a workflow that is terminal in the backlog is not
restored; `WorkflowReplayPreparedStateTest` demonstrates this case. A backlog start event for a used workflow id is
rejected by the `ORIGIN`-anchored first append before the body runs ([ADR-015](./015-dcb-append-conditions.md)). A
running workflow now also receives its own older events, so status listeners are notified only on a status change.

Per-segment catch-up state remains for event routing: until a segment's token covers the startup head, each event goes
to every workflow the segment owns, because the wait index may miss a wait.

### Concurrency and ordering

The startup head is captured before processor delivery starts. A segment claim restores its workflows before that
segment begins event delivery. Only the claim path starts restored bodies, so a body never starts twice.

Segment release removes its caught-up state. A later claim therefore repeats restoration and token-based catch-up for
the new owner.

Workflow state remains event sourced and workflows remain recoverable after shutdown, failover, and segment
reassignment. Checkpoint coordination remains in place, but it is independent of replay.

This decision does not change state rehydration, replay-drift protection, or the `migrateVersion` API: those protect the
re-execution of a restored workflow body and are not tied to processor catch-up.

## Consequences

- The standalone replay support component and its configuration API are removed.
- Internal catch-up state remains necessary until the processor proves each claimed segment is current through token
  coverage, without replay-status callbacks.
- Applications must not rely on processor replay as a workflow migration mechanism.
- Durable state restoration, segment ownership, cancellation, and checkpoint safety remain supported.

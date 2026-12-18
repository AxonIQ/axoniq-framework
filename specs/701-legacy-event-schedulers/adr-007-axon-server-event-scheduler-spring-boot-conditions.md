# ADR 007: Spring Boot registers the Axon Server event scheduler without a check for the kind of context

- **Date:** 2026-11-20
- **Issue:** #701, "Move `EventScheduler` to `axon-legacy`".
- **Builds on:** [ADR 005](adr-005-axon-server-event-scheduler.md): with Axon Server, the Axon Server event scheduler
  wins over JobRunr and db-scheduler, as in Axon Framework 4.
- **Builds on:** [ADR 012](adr-012-axon-server-event-scheduler-on-dcb-contexts.md): the scheduler serves DCB
  contexts on Axon Server 2026.1.3 and later.

## Context

In Axon Framework 4, Spring Boot registered the Axon Server event scheduler when Axon Server was the event store. An
event scheduler that the application defined itself took precedence.

Axon Server's event scheduler serves aggregate-based contexts, and DCB contexts from Axon Server 2026.1.3 on (ADR
012). Older versions reject each call for a DCB context at once.

An Axon Framework 5 application on Axon Server uses a DCB event store by default. An application migrated from Axon
Framework 4 uses the aggregate-based event store while its context stays aggregate-based. The Axon configuration holds
this choice, not a Spring bean. So a Spring Boot condition cannot easily see which event store the application uses.

## Decision

Spring Boot registers the Axon Server event scheduler on the Axon Framework 4 conditions. It does not check whether the
context is aggregate-based.

A migrated application gets the scheduler it had, without configuration, whatever kind its context is now. A check
for the kind of context would have to look into the Axon configuration. An application that sets up its event store in
another way would then lose its scheduler without notice. On an older Axon Server, a failing call is better than a
missing scheduler, because Axon Server's error names the cause.

Under multi-tenancy, an application without its own event scheduler gets one that rejects each call. The Axon Server
scheduler uses one context, so it would schedule the events of every tenant in the default context. The application
still starts, so one that never schedules or cancels an event is not affected.

## Approach

The auto-configuration backs off when the application defines its own event scheduler, or switches Axon Server or
its event store off. It runs before the JobRunr and db-scheduler event scheduler auto-configurations, so it wins as in
Axon Framework 4. Under multi-tenancy, it registers an event scheduler that rejects each call in place of the Axon
Server event scheduler, which keeps JobRunr and db-scheduler from taking its place as well.

## Options considered

| Option | Why not |
|---|---|
| **Axon Framework 4 conditions** | Selected. |
| **Reject each call under multi-tenancy** | Selected. |
| Register the scheduler under multi-tenancy too | The events of every tenant would fire in the default context, without an error. |
| Fail the start under multi-tenancy | Every multi-tenant application with `axoniq-legacy` must then define an event scheduler, even one that never schedules or cancels an event. |
| Also require the aggregate-based event store | The condition must look into the Axon configuration, and an application configured in another way loses its scheduler without notice. |

## Consequences

- A migrated application keeps its event scheduler with no configuration.
- An application on a DCB context gets a working event scheduler on Axon Server 2026.1.3 and later. On an older Axon
  Server, its calls fail with Axon Server's error. To use another scheduler, the application defines its own.
- A multi-tenant application that schedules or cancels events defines its own event scheduler, or disables
  multi-tenancy. Otherwise its first call fails with an error that names both ways.
- As in Axon Framework 4, an application on Axon Server that wants JobRunr or db-scheduler defines that scheduler
  itself.

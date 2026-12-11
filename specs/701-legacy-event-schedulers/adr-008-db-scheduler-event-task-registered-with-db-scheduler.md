# ADR 008: Spring Boot registers the db-scheduler event task whenever db-scheduler is present

- **Date:** 2026-11-20
- **Issue:** #701, "Move `EventScheduler` to `axon-legacy`"; #624, db-scheduler events on Axon Framework 5 nodes.
- **Builds on:** [ADR 001](adr-001-event-scheduler-packages-and-stored-format.md): the task name and task data keep
  the Axon Framework 4 format.

## Context

Axon Framework 4 stored each event scheduled with db-scheduler as an execution of the task `AxonScheduledEvent`. A
db-scheduler scheduler only runs the tasks it was built with. It treats an execution of an unknown task as
unresolved. After `deleteUnresolvedAfter`, 14 days by default, it deletes all executions of that task.

Axon Framework 4's Spring Boot auto-configuration registered this task whenever db-scheduler was present. It did so
whichever event scheduler the application used. The task looked up the db-scheduler event scheduler only when an
execution fired. Without that scheduler, the execution failed, and db-scheduler retried it every five minutes.

`axoniq-legacy` registers only the deadline task so far. So Axon Framework 5 nodes leave the scheduled events of Axon
Framework 4 unresolved, and db-scheduler deletes them (#624).

Without Spring Boot, the application builds the scheduler with its tasks. The framework cannot add a task afterwards.

## Decision

Spring Boot registers the event task whenever db-scheduler and `axoniq-legacy` are present, as Axon Framework 4 did.
The task fires through the application's db-scheduler event scheduler. When the application uses another event
scheduler, an execution fails and db-scheduler retries it.

Every node then knows the task, so no execution becomes unresolved. This fixes #624. It also keeps the behavior Axon
Framework 4 applications know, including how they replace the task with one of their own.

## Approach

A Spring Boot auto-configuration of its own, next to the deadline one, provides the task. It backs off when the
application defines its own task under the Axon Framework 4 name. Without Spring Boot, the application passes the
task to its scheduler, as in Axon Framework 4.

## Options considered

| Option                                                                                                                | Why not                                                                                                              |
|-----------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------|
| **Register the task whenever db-scheduler is present, firing through the application's db-scheduler event scheduler** | Selected.                                                                                                            |
| Register the task only with the db-scheduler event scheduler                                                          | An application with another event scheduler loses its db-scheduler scheduled Axon Framework 4 events, which is #624. |
| Fire through an instance of the task's own when the application uses another event scheduler                          | Departs from Axon Framework 4, and adds wiring for a case one bean of the application solves.                        |

## Consequences

- Spring Boot applications with `axoniq-legacy` keep the db-scheduler events Axon Framework 4 scheduled.
- An application without `axoniq-legacy` still loses them. The migration path says so.
- An application with another event scheduler keeps its Axon Framework 4 executions, but they do not fire. It
  defines a db-scheduler event scheduler bean until they have fired. The migration path says so.
- Every application with db-scheduler and `axoniq-legacy` gets the task, also when it schedules no events. The task
  is idle then.
- Applications without Spring Boot keep registering the task themselves.

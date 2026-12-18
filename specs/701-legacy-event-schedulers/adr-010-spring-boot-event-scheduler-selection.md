# ADR 010: Spring Boot picks the event scheduler in Axon Framework 4's order, declared explicitly

- **Date:** 2026-11-20
- **Issue:** #701, "Move `EventScheduler` to `axon-legacy`".
- **Builds on:** [ADR 005](adr-005-axon-server-event-scheduler.md): the Axon Server event scheduler is ported.
  [ADR 008](adr-008-db-scheduler-event-task-registered-with-db-scheduler.md): the db-scheduler task does not depend
  on this choice.

## Context

An application has at most one event scheduler. Axon Framework 4's Spring Boot auto-configuration chose it in this
order:

1. an event scheduler bean of the application;
2. Axon Server, when it was the event store;
3. db-scheduler, then JobRunr, when their schedulers were present.

Quartz and the in-memory scheduler had no auto-configuration.

Axon Framework 4 declared no order between db-scheduler and JobRunr. Spring Boot sorts auto-configurations by class
name first, so db-scheduler won by its name alone.

A migrated application must get the same kind of event scheduler. Otherwise its stored schedules stop firing, and its
tokens no longer cancel. `axoniq-legacy` gives each backend an auto-configuration of its own. The Axon Server one
comes separately, so neither may depend on the other being present.

## Decision

Spring Boot picks the event scheduler in Axon Framework 4's order, and the auto-configurations declare that order
explicitly.

The order keeps each migrated application on the event scheduler it had. Declaring it keeps a class rename from
silently changing which scheduler wins.

## Approach

Each backend's auto-configuration backs off when an event scheduler already exists. The JobRunr one runs after the
db-scheduler one. The Axon Server one declares, by name, that it runs before both. Quartz and the in-memory scheduler
stay without auto-configuration.

## Options considered

| Option | Why not |
|---|---|
| **Axon Framework 4's order, declared explicitly** | Selected. |
| Axon Framework 4's order, through Spring Boot's sorting by class name, as the deadline managers do | A rename changes the winner without notice. |
| Fail at start-up when both db-scheduler and JobRunr are present | Axon Framework 4 accepted that setup, so migrating applications would have to change it first. |

## Consequences

- A migrated Spring Boot application gets the event scheduler it had on Axon Framework 4.
- An application that moves its event store to Axon Server gets the Axon Server scheduler. It defines the library
  scheduler's bean itself until its pending schedules have fired.
- The event scheduler and deadline manager auto-configurations order the two libraries in different ways, with the
  same outcome.

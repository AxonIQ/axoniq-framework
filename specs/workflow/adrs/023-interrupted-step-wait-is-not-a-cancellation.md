# ADR-023: An interrupted step wait is not a cancellation

- Name: An interrupted step wait is not a cancellation
- Status: Accepted
- Date: 2026-12-07

## Context

Each primitive appends its own start record and then blocks the workflow driver until that record is applied. The
engine interrupts the driver when it stops running the workflow on this node: segment release, node shutdown or
whole-workflow cancel. [ADR-013](./013-cancellation-and-termination-semantics.md) and
[ADR-014](./014-workflow-instance-sharding.md) define such an interrupt as a stop, not a cancellation: no step record
is written, and the next node that claims the segment resumes the workflow.

The delegates for wait, sleep, execute, publish, modify payload and version broke that rule while they waited for
their own start record. On interrupt they returned a canceled `WorkflowStepResult`. A canceled result is how a
single-step cancellation reports, so DSL methods turned it into `StepCancellationException` and the workflow ended
`FAILED`. A segment release in that short window failed a workflow that should only have paused.

The canceled result was chosen before `StepInterruptedException` existed. The match combinators and
`StateBasedWorkflowStepResult` adopted the exception later. These delegates did not.

## Decision

An interrupt is never reported as a cancellation.

When a primitive delegate is interrupted while it waits, it restores the interrupt flag and throws
`StepInterruptedException`. It does not return a `WorkflowStepResult`.

The engine already handles that exception as a driver stop:

- with a pending workflow cancellation request, the workflow ends `CANCELLED`;
- without one, the workflow stays non-terminal and the step keeps its last recorded state, so the next owner of the
  segment resumes it.

A canceled `WorkflowStepResult` keeps its other meanings: a single-step cancellation, and an `execute` start that
another execution of the same instance won. Neither of these is an interrupt.

## Consequences

- A segment release or node shutdown while a step starts pauses the workflow. The next node resumes the step.
- A workflow cancel in the same window still ends the workflow `CANCELLED`.
- The workflow body sees `StepInterruptedException` on every interrupt path, so one catch covers the start window too.
- Tests reproduce the window by stalling the start append and releasing the segment, including a second node taking
  over the wait.

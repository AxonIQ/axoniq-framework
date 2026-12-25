# ADR-024: Workflow Index

- Name: Workflow Index
- Status: Proposed
- Date: 2026-11-24

## Context

A workflow instance belongs to one segment of the engine's pooled streaming event processor, see
[ADR-014](./014-workflow-instance-sharding.md). When a node claims a segment, the engine must learn three things:

1. which workflow instances of that segment are running, to restore them
2. which waits are open, to route an event only to the workflows that wait for it
3. which workflows are hibernated, to keep them out of memory

Without an index, each of the three comes from a different place:

- Running workflows come from `EventSourcedRunningWorkflows`, one event-sourced list for all segments, see
  [ADR-008](./008-running-workflows-event-sourced-entity.md).
- Open waits come from `EventSourcedWaitAssociations`, one event-sourced list for all segments.
- Hibernated workflows come from `HibernatedWorkflows`, one snapshot per segment, which the engine stores when it
  releases the segment.

A segment claim sources both lists in full and keeps the entries of its own segment. The cost of a claim therefore
grows with the whole application, and a node pays it once per claimed segment. The hibernation record is missing or out
of date after a crash, so a claim then loads every hibernated workflow of the segment into memory.

## Decision

The engine always reads through a **workflow index**. The default, `EventSourcedWorkflowIndex`, stores nothing: it
sources the two lists on every segment claim, and keeps no workflow hibernated. It needs no tables, and works with every
token store and processor setup, so an upgrade changes nothing.

The other workflow indexes are a store of rows, cut per segment, written with the token of the processor. The events
stay the source of truth, and the rows are derived from them. The rest of this decision is about them.

### Rows

`WorkflowIndex` is the SPI, registered through `WorkflowConfigurer.registerWorkflowIndex(...)`.
`InMemoryWorkflowIndex`, `JpaWorkflowIndex` and `JdbcWorkflowIndex` store rows. The engine and the workflow module ask
an index only whether it is event sourced or stores rows, through `isEventSourced()`. One workflow index serves every
workflow module, as each row carries the name of its module.

- one row per running workflow: module, workflow id, segment key, and a nullable `wakesAt`
- one row per open wait: module, workflow id, step name, segment key, event name, associations
- one mark per initialized workflow module
- one position per segment, a copy of its stored token for the workflow manager

Every change to a row has the same outcome when it is stored twice. A workflow starts once and ends once, and a wait
opens once and closes once, so a change that arrives late or again never hides a workflow or a wait.

### Segment key

`SegmentKeyRange` is the ownership rule of ADR-014 in a form a database can index. The segment key of a workflow id is
its hash with the bits reversed, read as an unsigned number. Reversed, the ids of one segment form one contiguous range
of keys. A split halves the range and a merge joins two neighboring ranges, so the key stored with a row never changes.

### Writing with the token

`Checkpointing.onCheckpointStore(segment, token, processingContext)` is a hook the processor invokes right before it
stores a token, inside the transaction that stores it. The engine notes row changes while it handles events. At the
hook it writes the changes that the token covers. Rows and token are committed together, or neither is, so the token is
the position of the rows. A segment claim reads no other position. Rows ahead of the token, as after a crash between a
write in a transaction of its own and the token, are harmless: applying the events after the token again gives the same
rows.

Only the node that owns a segment commits rows:

- Storing a token checks the owner, and fails the transaction of a node that lost its segment claim.
- A token that did not advance is not stored. The processor then extends the claim in the same transaction, which
  makes the same check.
- On a release, a failed store does not roll back. So the processor checks the claim before it invokes the hook.

These checks hold only when the index stores with the token. An index that writes its rows in a transaction of its own,
before the token, has no owner check: a node that lost its segment claim can still commit a row, such as the row of a
workflow that ended on another node since. Nothing is lost: the next claim of that segment restores the workflow, finds
it ended, and removes the row.

### Workflow manager

A query of the workflow manager for live workflows, such as a cancellation, needs to know which of its candidates run.
`TokenStore.fetchToken` claims the segment, so the manager cannot read the tokens. At the same hook, the engine
therefore writes the position of the token to one more table: one row per segment key range. A merged token gives its
lower position. A new position replaces every stored range that overlaps it, as after a split or a merge. While a
segment changes no row, its position moves at most every 10 seconds.

The manager reads the rows of its candidates by workflow id, and the lifecycle events after the lowest position of the
module, the way a claim of every segment at once would. While a segment key has no position, as right after a split, or
when the read fails, it sources the running workflows instead. A segment claim never reads this table.

### Segment claim

```
claim of segment S, stored token T
  -> read the rows of S                      one range query per table on the segment key
  -> read the events after T                 only those tagged workflowEvent=waitForStep or workflowEvent=lifecycle
  -> apply the events to the rows, and note what they change
  => the running workflows and the open waits of S, as of the claim
```

A split gives both new segments the token of the old segment, and a merge stores
`MergedTrackingToken.merged(lower, upper)`, which resumes from the lower token. So a claim after a split or a merge
reads every event its rows may miss, without a step of its own.

A segment claim sources the two lists instead when the module is not initialized, or when the segment has no stored
token. The sourced workflows and waits of the segment then become its rows, and are stored with the next token, under
its owner check.

### Initialization

An index introduced while the processor already stored tokens, or one that was emptied, misses the workflows that
started before those tokens. So `load` reports nothing for a module until `initialize` marked it. A claim that finds
the module not initialized sources the two lists, and initializes the index with every running workflow and open wait
of the module, in one transaction. An initialization never removes a row, as another claim may already have stored a
later change.

### Start checks

The token can only be the position of the rows while the engine decides when the processor stores a token, and while
the tokens survive a restart whenever the index does. A workflow module with an index that stores rows therefore refuses to start when
its processor has event handling components of its own, uses another progress strategy, or keeps its tokens in an
`InMemoryTokenStore` while the index is not an `InMemoryWorkflowIndex`.

### Hibernation

When a workflow hibernates, its row gets `wakesAt`, the nearest timeout of its open waits. When it wakes, its row loses
`wakesAt`. A segment claim keeps a workflow out of memory when its row carries `wakesAt` and no event after the token
belongs to it. A workflow that made progress after it hibernated closed a wait or ended, and the claim reads both
events. The rows replace the `HibernatedWorkflows` snapshot per segment: the engine stores none.

`wakesAt` is a fact of one node, not of an event, so no event corrects it. The owner check of the token guards it, as
the rows are stored in the transaction of the token. So the workflow index must be in the database of the token store.

### Alternatives considered

- **Rows for running workflows only, and no rows for waits.** Rejected. Event routing by wait association needs the
  open waits of a segment right after a segment claim, before its workflows have replayed. Without wait rows, every
  segment claim sources the full list of open waits.
- **Reading every event after the token.** Rejected. A segment claim reads only wait and lifecycle events, selected by
  tag. No other event changes a row, and the number of other events grows with the business load.
- **A claim position per segment, kept apart from the token.** Rejected. It let nodes with and without the index run
  together, at the cost of a claim rule across a split or a merge. Every node runs with the index instead.
- **A token query for the workflow manager.** Not available: Axon Framework has no read-only token query. A copy of the
  token position in the index needs no change to Axon Framework.
- **A workflow index in another database than the token store.** Rejected. Its rows need a transaction of their own, so
  the owner check of the token does not guard them. It takes an extra setting, and the rows cannot hold `wakesAt`.
- **An index that stores rows by default.** Rejected. It needs tables, and a node without it moves the tokens past
  changes the rows do not hold, so an upgrade would need new tables and a stop of every node.
- **Keeping the hibernation snapshot per segment next to the rows.** Rejected. It holds the same fact as `wakesAt` in a
  second place, it needs a `SnapshotStore`, and it is missing after a crash. `wakesAt` in the row is stored with the
  token, so it is there after a crash too.

## Consequences

- A segment claim reads the rows of one segment and the few events after its token. Its cost follows the segment, not
  the application.
- Measured with 100,000 hibernated workflows on 16 segments, a JPA token store and a JPA workflow index on PostgreSQL,
  and a clean stop and restart: the restart takes 1.9 s and reads 16 events with the workflow index, against 42.9 s and
  4,936,030 events without it. Peak heap is 451 MB against 2,107 MB. Wake latency and deadline lateness are equal.
- A hibernated workflow stays out of memory across a segment claim on any node, also after a crash, and after a split
  or a merge.
- The workflow index must be in the database of the token store. A `MongoTokenStore` is not supported: the processor
  refuses to start with both.
- The JPA and the JDBC workflow index add four tables. Each stored token also writes the rows that changed and, at
  least every 10 seconds, its position.
- A query of the workflow manager for live workflows reads the rows of its candidates and the events after the lowest
  position, instead of sourcing every running workflow.
- A row holds a workflow id of at most 255 characters, a step name of at most 1024 characters, and at most 10,000 bytes
  of associations per wait.
- The first claim with an empty workflow index sources the two lists and initializes the index for the whole module.
  Its rows carry no `wakesAt`, so the segment claims of that start load every running workflow. A split or a merge
  does not source.
- Every node of a workflow module must run with the same index. A rolling change from the default index to one that
  stores rows is not supported: stop every node first. Going back to the default index and returning later, or resetting the tokens of
  the workflow processor, means emptying the index, its initialization included.
- A workflow module with an index that stores rows refuses to start when its processor could store a token past changes the rows do
  not hold.
- The default index sources the running-workflow list and the open-wait list, so both keep their optional snapshots. An
  index that stores rows sources them only to initialize a module.
- `Checkpointing` has one more default method. It does nothing unless a component overrides it.
- An application chooses `JpaWorkflowIndex`, `JdbcWorkflowIndex` or `InMemoryWorkflowIndex`. The JPA and the JDBC index
  share their tables. In Spring Boot, `axon.workflow.index.store` chooses the JPA or the JDBC index. `WorkflowIndex` and the types of its methods are `@Internal`: they are a storage detail of the engine and may
  change with it.

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.configuration.AbstractEventSourcedEntityRepositoryTestBase.TestContext;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.history.inmemory.InMemoryWorkflowHistoryRepository;
import io.axoniq.framework.workflow.index.inmemory.InMemoryWorkflowIndex;
import io.axoniq.framework.workflow.query.api.WorkflowStateQuery;
import io.axoniq.framework.workflow.runtime.api.manager.WorkflowManager;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedRunningWorkflows;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWaitAssociations;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.SegmentKeyRange;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChanges;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.GlobalIndexPosition;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.TaggedEventMessage;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.eventsourcing.snapshot.api.Snapshot;
import org.axonframework.eventsourcing.snapshot.api.SnapshotMatch;
import org.axonframework.eventsourcing.snapshot.api.SnapshotPolicy;
import org.axonframework.eventsourcing.snapshot.api.SnapshotQuery;
import org.axonframework.eventsourcing.snapshot.inmemory.InMemorySnapshotStore;
import org.axonframework.eventsourcing.snapshot.store.SnapshotStore;
import org.axonframework.messaging.core.DelegatingMessageStream;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.UnableToClaimTokenException;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.modelling.repository.ManagedEntity;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Probes of the workflow manager's queries for live workflows, and of the stored snapshots of the running-workflow list
 * and the open-wait list, through the default {@link WorkflowConfigurer} wiring. Nodes share one in-memory event store,
 * token store, snapshot store and history repository, the way durable ones would be shared.
 * <p>
 * Lines that start with {@code PROBE} carry the measured numbers.
 */
class WorkflowManagerQueryAndListSnapshotProbeTest {

    /** Whether this branch has the workflow index; the copy on the base sets it to {@code false}. */
    private static final boolean INDEX_AVAILABLE = true;
    private static final String MODULE = "a6-probe";
    private static final int SEGMENTS = 4;
    private static final String WAIT_STEP = "awaitPaid";
    private static final WaitForStepDefinition AWAIT_PAID = new WaitForStepDefinition(
            new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
            EventConditions.fromQualifiedName(new QualifiedName("paid")),
            new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
            new Timing(Duration.ofMinutes(30))
    );

    private final CountingStorageEngine storageEngine = new CountingStorageEngine(new InMemoryEventStorageEngine());
    private final TokenStore tokenStore = new InMemoryTokenStore();
    private final Converter converter = new JacksonConverter();
    private final RecordingSnapshotStore snapshotStore =
            new RecordingSnapshotStore(new InMemorySnapshotStore(converter));
    private final InMemoryWorkflowHistoryRepository history = new InMemoryWorkflowHistoryRepository();
    private final List<AxonConfiguration> configurations = new ArrayList<>();
    private final Object index = INDEX_AVAILABLE ? new InMemoryWorkflowIndex() : new Object();

    @AfterEach
    void tearDown() {
        configurations.forEach(AxonConfiguration::shutdown);
    }

    @Nested
    class BulkCancellationOnANodeWithoutTheWorkflows {

        private static final int RUNNING = 300;
        private static final int ENDED = 300;

        @Test
        void withoutIndex() {
            run(false);
        }

        @Test
        void withIndex() {
            Assumptions.assumeTrue(INDEX_AVAILABLE, "no workflow index on this branch");
            run(true);
        }

        private void run(boolean indexed) {
            // given: node B owns every segment, ran ENDED workflows to their end and parks RUNNING ones
            var nodeB = start(new Node(indexed, true, false));
            var ended = startWorkflows(nodeB, ENDED);
            awaitInMemory(nodeB, ENDED);
            publish(nodeB, "paid", "x");
            awaitStatus(nodeB, ended, WorkflowStatus.COMPLETED);
            var running = startWorkflows(nodeB, RUNNING);
            awaitInMemory(nodeB, RUNNING);
            awaitStepStarted(nodeB, running);
            await().atMost(30, TimeUnit.SECONDS).until(() -> history.findAll(WorkflowStateQuery.all())
                                                                    .join().size() == ENDED + RUNNING);
            // and: node A runs the same module but owns no segment
            var nodeA = start(new Node(indexed, false, false));
            awaitTokenStoreQuiet();

            // when: node A requests bulk cancellations matching every workflow
            storageEngine.reset();
            long started = System.nanoTime();
            var steps = manager(nodeA).findMany(WorkflowStateQuery.all())
                                      .requestStepCancellation(WAIT_STEP, null)
                                      .orTimeout(60, TimeUnit.SECONDS).join();
            long stepMillis = (System.nanoTime() - started) / 1_000_000;
            var readByStep = storageEngine.snapshot();
            storageEngine.reset();
            started = System.nanoTime();
            var allSteps = manager(nodeA).findMany(WorkflowStateQuery.all())
                                         .requestCancellationOfAllSteps(null)
                                         .orTimeout(60, TimeUnit.SECONDS).join();
            long allMillis = (System.nanoTime() - started) / 1_000_000;
            var readByAll = storageEngine.snapshot();
            storageEngine.reset();
            started = System.nanoTime();
            var oneById = manager(nodeA).findMany(WorkflowStateQuery.byWorkflowId(running.getFirst()))
                                        .requestStepCancellation(WAIT_STEP, null)
                                        .orTimeout(60, TimeUnit.SECONDS).join();
            long byIdMillis = (System.nanoTime() - started) / 1_000_000;
            var readById = storageEngine.snapshot();

            // then: nothing is cancelled on node A, whatever it read
            System.out.println("PROBE bulk index=" + indexed + " running=" + RUNNING + " ended=" + ENDED
                                       + " requestStepCancellation=" + steps + " ms=" + stepMillis
                                       + " read=" + readByStep);
            System.out.println("PROBE bulk index=" + indexed + " requestCancellationOfAllSteps=" + allSteps
                                       + " ms=" + allMillis + " read=" + readByAll);
            System.out.println("PROBE bulk index=" + indexed + " byWorkflowId requestStepCancellation=" + oneById
                                       + " ms=" + byIdMillis + " read=" + readById);
            assertThat(steps).isFalse();
            assertThat(allSteps).isZero();
            assertThat(oneById).isFalse();
            assertThat(running).allSatisfy(id -> assertThat(durableState(nodeB, id).getStep(WAIT_STEP).status())
                    .isEqualTo(StepStatus.STARTED));
            // and: the owner cancels its own workflow through the same call, so the probe can see a cancellation
            var onOwner = manager(nodeB).findMany(WorkflowStateQuery.byWorkflowId(running.getFirst()))
                                        .requestStepCancellation(WAIT_STEP, null)
                                        .orTimeout(30, TimeUnit.SECONDS).join();
            System.out.println("PROBE bulk index=" + indexed + " ownerRequestStepCancellation=" + onOwner);
            assertThat(onOwner).isTrue();
            // and: on the owner, a bulk cancellation of every step, where the ended workflows are the only candidates it
            // does not hold
            storageEngine.reset();
            var ownerAll = manager(nodeB).findMany(WorkflowStateQuery.all()).requestCancellationOfAllSteps(null)
                                         .orTimeout(60, TimeUnit.SECONDS).join();
            System.out.println("PROBE bulk index=" + indexed + " ownerAllSteps=" + ownerAll + " read=" + storageEngine.snapshot());
        }
    }

    @Nested
    class ManagerTailAfterALaggingPosition {

        private static final int RUNNING = 200;
        private static final int AFTER = 400;

        @Test
        void readsTheLifecycleEventsAfterTheLowestPosition() {
            Assumptions.assumeTrue(INDEX_AVAILABLE, "no workflow index on this branch");
            // given: node B owns every segment and parks RUNNING workflows
            var nodeB = start(new Node(true, true, false));
            var running = startWorkflows(nodeB, RUNNING);
            awaitInMemory(nodeB, RUNNING);
            awaitStepStarted(nodeB, running);
            var nodeA = start(new Node(true, false, false));
            awaitTokenStoreQuiet();
            storageEngine.reset();
            manager(nodeA).findMany(WorkflowStateQuery.byWorkflowId("not-running"))
                          .requestWorkflowCancellation(null).orTimeout(60, TimeUnit.SECONDS).join();
            var readFresh = storageEngine.snapshot();

            // when: segment 0 is released and stays unclaimed, so its position stops, while AFTER more workflows
            // start on the other segments
            processor(nodeB).releaseSegment(0, 10, TimeUnit.MINUTES).orTimeout(10, TimeUnit.SECONDS).join();
            var later = startWorkflows(nodeB, AFTER);
            await().atMost(60, TimeUnit.SECONDS).until(
                    () -> later.stream().filter(id -> started(nodeB, id)).count() > AFTER / 2);
            awaitTokenStoreQuiet();
            long startedLater = later.stream().filter(id -> started(nodeB, id)).count();
            storageEngine.reset();
            long t0 = System.nanoTime();
            manager(nodeA).findMany(WorkflowStateQuery.byWorkflowId("not-running"))
                          .requestWorkflowCancellation(null).orTimeout(60, TimeUnit.SECONDS).join();
            long ms = (System.nanoTime() - t0) / 1_000_000;
            var readLagging = storageEngine.snapshot();

            // then
            System.out.println("PROBE lag fresh read=" + readFresh);
            System.out.println("PROBE lag startedWhileSegment0Unclaimed=" + startedLater + " ms=" + ms
                                       + " read=" + readLagging);
            assertThat(readLagging.get("tail")).isGreaterThan(readFresh.getOrDefault("tail", 0L));
        }
    }

    @Nested
    class EndedWorkflowWithAStaleRow {

        @Test
        void isNeitherReportedLiveNorCancelled() {
            Assumptions.assumeTrue(INDEX_AVAILABLE, "no workflow index on this branch");
            // given: a workflow that ended on node B
            var nodeB = start(new Node(true, true, false));
            var workflowId = startWorkflows(nodeB, 1).getFirst();
            awaitInMemory(nodeB, 1);
            awaitStepStarted(nodeB, List.of(workflowId));
            publish(nodeB, "paid", "x");
            awaitStatus(nodeB, List.of(workflowId), WorkflowStatus.COMPLETED);
            awaitTokenStoreQuiet();
            // and: its row says running at a position after its end, as a pending removal that never landed would
            long latest = latestPosition();
            ((InMemoryWorkflowIndex) index).store(
                    MODULE,
                    new WorkflowIndexChanges(List.of(new WorkflowIndexChange.WorkflowStarted(workflowId)),
                                             new WorkflowIndexChanges.SegmentPosition(
                                                     SegmentKeyRange.of(Segment.ROOT_SEGMENT), latest)),
                    null
            ).orTimeout(5, TimeUnit.SECONDS).join();
            var nodeA = start(new Node(true, false, false));
            int eventsBefore = storageEngine.appended.get();

            // when
            var many = manager(nodeA).findMany(WorkflowStateQuery.byWorkflowId(workflowId));
            int size = many.size().orTimeout(10, TimeUnit.SECONDS).join();
            var liveByStatus = manager(nodeA).findMany(WorkflowStateQuery.byWorkflowStatus(WorkflowStatus.STARTED))
                                             .size().orTimeout(10, TimeUnit.SECONDS).join();
            var steps = many.requestStepCancellation(WAIT_STEP, null).orTimeout(10, TimeUnit.SECONDS).join();
            var all = many.requestCancellationOfAllSteps(null).orTimeout(10, TimeUnit.SECONDS).join();
            many.requestWorkflowCancellation(null).orTimeout(10, TimeUnit.SECONDS).join();
            var single = manager(nodeA).findOne(WorkflowStateQuery.byWorkflowId(workflowId))
                                       .singleState().orTimeout(10, TimeUnit.SECONDS).join();

            // then
            System.out.println("PROBE staleRow size=" + size + " startedMatches=" + liveByStatus
                                       + " stepCancel=" + steps + " allSteps=" + all
                                       + " status=" + (single == null ? null : single.workflowStatus())
                                       + " eventsAppended=" + (storageEngine.appended.get() - eventsBefore));
            assertThat(size).isEqualTo(1);
            assertThat(liveByStatus).isZero();
            assertThat(steps).isFalse();
            assertThat(all).isZero();
            assertThat(single).isNotNull();
            assertThat(single.workflowStatus()).isEqualTo(WorkflowStatus.COMPLETED);
            assertThat(storageEngine.appended.get()).isEqualTo(eventsBefore);
        }
    }

    @Nested
    class StepCancellationOfManyInstances {

        @Test
        void ofAStepThatIsNotRunningAnswersLikeTheSingleInstance() {
            // given: a live workflow that waits in WAIT_STEP on this node
            var node = start(new Node(false, true, false));
            var workflowId = startWorkflows(node, 1).getFirst();
            awaitInMemory(node, 1);
            awaitStepStarted(node, List.of(workflowId));

            // when
            var many = manager(node).findMany(WorkflowStateQuery.byWorkflowId(workflowId))
                                    .requestStepCancellation("noSuchStep", null)
                                    .orTimeout(10, TimeUnit.SECONDS).join();
            var one = manager(node).findOne(WorkflowStateQuery.byWorkflowId(workflowId))
                                   .requestStepCancellation("noSuchStep", null)
                                   .orTimeout(10, TimeUnit.SECONDS).join();
            var real = manager(node).findMany(WorkflowStateQuery.byWorkflowId(workflowId))
                                    .requestStepCancellation(WAIT_STEP, null)
                                    .orTimeout(10, TimeUnit.SECONDS).join();
            var again = manager(node).findMany(WorkflowStateQuery.byWorkflowId(workflowId))
                                     .requestStepCancellation(WAIT_STEP, null)
                                     .orTimeout(10, TimeUnit.SECONDS).join();

            // then: false when no terminal step cancellation was recorded, as the contract says
            System.out.println("PROBE anyMatch findManyUnknownStep=" + many + " findOneUnknownStep=" + one
                                       + " findManyWaitStep=" + real + " findManyWaitStepAgain=" + again);
            assertThat(one).isFalse();
            assertThat(real).isTrue();
            assertThat(many).isFalse();
        }
    }

    @Nested
    class StoredListSnapshots {

        private static final int WORKFLOWS = 20;

        @Test
        void fromAnEarlierVersionAreNeitherReadNorNeeded() {
            // given: parked workflows of a node with snapshots on
            var first = start(new Node(false, true, true));
            var workflowIds = startWorkflows(first, WORKFLOWS);
            awaitInMemory(first, WORKFLOWS);
            awaitStepStarted(first, workflowIds);
            stop(first);
            // and: snapshots of both lists in their stored form, saying nothing runs and nothing waits, at the end
            Instant now = Instant.now();
            snapshotStore.delegate.store(nameOf(first, EventSourcedRunningWorkflows.class),
                                         EventSourcedRunningWorkflows.ENTITY_ID,
                                         new Snapshot(new GlobalIndexPosition(latestPosition()), "5.4.2",
                                                      "{\"workflowIds\":[]}".getBytes(StandardCharsets.UTF_8),
                                                      now, Map.of()),
                                         null).join();
            snapshotStore.delegate.store(nameOf(first, EventSourcedWaitAssociations.class),
                                         EventSourcedWaitAssociations.ENTITY_ID,
                                         new Snapshot(new GlobalIndexPosition(latestPosition()), "5.5.0",
                                                      "{\"waits\":[]}".getBytes(StandardCharsets.UTF_8),
                                                      now, Map.of()),
                                         null).join();
            snapshotStore.loads.clear();

            // when: the next node starts with snapshots on, and the awaited event arrives
            var restarted = start(new Node(false, true, true));
            boolean allRestored = awaitQuietly(() -> engine(restarted).workflowExecutions().size() == WORKFLOWS, 15);
            int restored = engine(restarted).workflowExecutions().size();
            publish(restarted, "paid", "x");
            boolean allCompleted = awaitQuietly(() -> workflowIds.stream().allMatch(
                    id -> durableState(restarted, id).workflowStatus() == WorkflowStatus.COMPLETED), 15);

            // then
            System.out.println("PROBE oldSnapshots restored=" + restored + " of " + WORKFLOWS
                                       + " allCompleted=" + allCompleted + " snapshotLoads=" + snapshotStore.loads);
            assertThat(allRestored).isTrue();
            assertThat(allCompleted).isTrue();
            assertThat(snapshotStore.loads.keySet()).noneMatch(name -> name.contains("RunningWorkflows")
                    || name.contains("WaitAssociations"));
        }
    }

    @Nested
    class ClaimWithoutIndex {

        private static final int[] SIZES = {1000, 4000};

        @Test
        void listSourcingOfEachClaimWithSnapshotsOn() {
            measure(true);
        }

        @Test
        void listSourcingOfEachClaimWithSnapshotsOff() {
            measure(false);
        }

        private void measure(boolean snapshots) {
            int total = 0;
            for (int size : SIZES) {
                // given: size parked workflows, then one restart so a node with list snapshots stores them
                var first = start(new Node(false, true, snapshots));
                var ids = startWorkflows(first, size - total);
                awaitInMemory(first, size);
                awaitStepStarted(first, ids);
                total = size;
                stop(first);
                var second = start(new Node(false, true, snapshots));
                awaitInMemory(second, size);
                awaitTokenStoreQuiet();
                stop(second);

                // when: a node restarts and claims every segment
                storageEngine.reset();
                long t0 = System.nanoTime();
                var restarted = start(new Node(false, true, snapshots));
                awaitInMemory(restarted, size);
                long ms = (System.nanoTime() - t0) / 1_000_000;
                var read = storageEngine.snapshot();
                System.out.println("PROBE claim snapshots=" + snapshots + " running=" + size + " restartToAllInMemoryMs="
                                           + ms + " read=" + read);
                stop(restarted);
            }
        }
    }

    private record Node(boolean indexed, boolean ownsSegments, boolean snapshots) {

    }

    private AxonConfiguration start(Node node) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d.declarative(c -> ctx -> ctx.awaitEvent(AWAIT_PAID))
                                                     .workflowName(MODULE)
                                                     .on(c -> EventConditions.fromQualifiedName(
                                                             new QualifiedName("start")))
                                                     .notCustomized())
                                   .processorConfiguration(pc -> pc.initialSegmentCount(SEGMENTS)
                                                                   .tokenClaimInterval(500))
                                   .contextFactory(c -> TestContext::new)
                                   .withHistory(c -> history);
        TokenStore nodeTokenStore = node.ownsSegments() ? tokenStore : new ClaimedElsewhereTokenStore(tokenStore);
        var nodeStorage = new NodeStorageEngine(storageEngine);
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> nodeStorage)
                .registerComponent(TokenStore.class, cfg -> nodeTokenStore)
                .registerModule(module));
        if (node.indexed()) {
            registerIndex(configurer);
        }
        if (node.snapshots()) {
            configurer.componentRegistry(cr -> cr.registerComponent(SnapshotStore.class, cfg -> snapshotStore))
                      .snapshots(s -> s.enabled(true)
                                       .runningWorkflows(SnapshotPolicy.afterEvents(50))
                                       .waitAssociations(SnapshotPolicy.afterEvents(50)));
        }
        var configuration = configurer.build();
        configurations.add(configuration);
        nodeStorages.put(configuration, nodeStorage);
        configuration.start();
        return configuration;
    }

    private final Map<AxonConfiguration, NodeStorageEngine> nodeStorages = new ConcurrentHashMap<>();

    private void registerIndex(WorkflowConfigurer configurer) {
        configurer.registerWorkflowIndex(c -> (InMemoryWorkflowIndex) index);
    }

    private void stop(AxonConfiguration configuration) {
        configuration.shutdown();
        configurations.remove(configuration);
        nodeStorages.remove(configuration).connected.set(false);
    }

    private static List<String> startWorkflows(AxonConfiguration configuration, int count) {
        return IntStream.range(0, count).mapToObj(i -> publish(configuration, "start", "o-" + i)).toList();
    }

    private static String publish(AxonConfiguration configuration, String name, String orderId) {
        var event = new GenericEventMessage(new MessageType(name), Map.of("orderId", orderId));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + name)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
        return event.identifier();
    }

    private long latestPosition() {
        return storageEngine.delegate.latestToken().orTimeout(5, TimeUnit.SECONDS).join().position().orElseThrow();
    }

    private static void awaitInMemory(AxonConfiguration configuration, int count) {
        await().atMost(120, TimeUnit.SECONDS).until(() -> engine(configuration).workflowExecutions().size() >= count);
    }

    private static void awaitStepStarted(AxonConfiguration configuration, List<String> workflowIds) {
        await().atMost(120, TimeUnit.SECONDS).ignoreExceptions().until(() -> workflowIds.stream().allMatch(
                id -> started(configuration, id)));
    }

    private static boolean started(AxonConfiguration configuration, String workflowId) {
        try {
            var state = durableState(configuration, workflowId);
            return state.containsStep(WAIT_STEP) && state.getStep(WAIT_STEP).status() == StepStatus.STARTED;
        } catch (RuntimeException e) {
            return false;
        }
    }

    private static void awaitStatus(AxonConfiguration configuration, List<String> ids, WorkflowStatus status) {
        await().atMost(120, TimeUnit.SECONDS).ignoreExceptions().until(() -> ids.stream().allMatch(
                id -> durableState(configuration, id).workflowStatus() == status));
    }

    /** Gives the processors time to store their tokens and positions, which happens at most every 10 seconds. */
    private static void awaitTokenStoreQuiet() {
        try {
            Thread.sleep(11_000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean awaitQuietly(java.util.concurrent.Callable<Boolean> condition, int seconds) {
        try {
            await().atMost(seconds, TimeUnit.SECONDS).ignoreExceptions().until(condition);
            return true;
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            return false;
        }
    }

    private static WorkflowEngine engine(AxonConfiguration configuration) {
        return configuration.getComponents(WorkflowEngine.class).get("WorkflowEngine[" + MODULE + "]");
    }

    private static WorkflowManager manager(Configuration configuration) {
        return find(configuration, WorkflowManager.class).orElseThrow();
    }

    private static PooledStreamingEventProcessor processor(Configuration configuration) {
        return find(configuration, EventProcessor.class).filter(PooledStreamingEventProcessor.class::isInstance)
                                                        .map(PooledStreamingEventProcessor.class::cast)
                                                        .orElseThrow();
    }

    private static <T> Optional<T> find(Configuration configuration, Class<T> type) {
        return configuration.getComponents(type)
                            .values()
                            .stream()
                            .filter(component -> !(component instanceof PooledStreamingEventProcessor processor)
                                    || MODULE.equals(processor.name()))
                            .findFirst()
                            .or(() -> configuration.getModuleConfigurations()
                                                   .stream()
                                                   .map(module -> find(module, type))
                                                   .flatMap(Optional::stream)
                                                   .findFirst());
    }

    private static QualifiedName nameOf(AxonConfiguration configuration, Class<?> entityType) {
        return configuration.getComponent(MessageTypeResolver.class).resolveOrThrow(entityType).qualifiedName();
    }

    @SuppressWarnings("unchecked")
    private static EventSourcedWorkflowState durableState(AxonConfiguration configuration, String workflowId) {
        var repository = (Repository<String, EventSourcedWorkflowState>) configuration
                .getComponents(Repository.class)
                .values()
                .stream()
                .filter(candidate -> candidate.entityType().equals(EventSourcedWorkflowState.class))
                .findFirst()
                .orElseThrow();
        return configuration.getComponent(UnitOfWorkFactory.class)
                            .create("read-" + workflowId)
                            .executeWithResult(ctx -> repository.loadOrCreate(workflowId, ctx)
                                                                .thenApply(ManagedEntity::entity))
                            .orTimeout(5, TimeUnit.SECONDS)
                            .join();
    }

    /**
     * Counts the events each kind of sourcing reads: the running-workflow list, the open-wait list, the tail after a
     * stored position (the index), and everything else (single workflows).
     */
    private static final class CountingStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;
        private final Map<String, AtomicLong> read = new ConcurrentHashMap<>();
        private final java.util.concurrent.atomic.AtomicInteger appended =
                new java.util.concurrent.atomic.AtomicInteger();

        private CountingStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        void reset() {
            read.clear();
        }

        Map<String, Long> snapshot() {
            var result = new java.util.TreeMap<String, Long>();
            read.forEach((key, value) -> result.put(key, value.get()));
            return result;
        }

        private String kind(SourcingCondition condition) {
            if (condition.criteria().equals(EventSourcedRunningWorkflows.criteriaBuilder())) {
                return "runningList";
            }
            if (condition.criteria().equals(EventSourcedWaitAssociations.criteriaBuilder())) {
                return condition.start() instanceof GlobalIndexPosition ? "tail" : "waitList";
            }
            return "workflow";
        }

        @Override
        public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                    @Nullable ProcessingContext processingContext,
                                                                    List<TaggedEventMessage<?>> events) {
            appended.addAndGet(events.size());
            return delegate.appendEvents(condition, processingContext, events);
        }

        @Override
        public MessageStream<EventMessage> source(SourcingCondition condition,
                                                  @Nullable ProcessingContext processingContext) {
            var kind = kind(condition);
            read.computeIfAbsent(kind + "Calls", k -> new AtomicLong()).incrementAndGet();
            var counter = read.computeIfAbsent(kind, k -> new AtomicLong());
            return delegate.source(condition, processingContext).onNext(entry -> counter.incrementAndGet());
        }

        @Override
        public MessageStream<EventMessage> stream(StreamingCondition condition) {
            return delegate.stream(condition);
        }

        @Override
        public CompletableFuture<TrackingToken> firstToken() {
            return delegate.firstToken();
        }

        @Override
        public CompletableFuture<TrackingToken> latestToken() {
            return delegate.latestToken();
        }

        @Override
        public CompletableFuture<TrackingToken> tokenAt(Instant at) {
            return delegate.tokenAt(at);
        }

        @Override
        public void describeTo(ComponentDescriptor descriptor) {
            descriptor.describeWrapperOf(delegate);
        }
    }

    /**
     * The shared store as one node sees it: it stops notifying the node once the node stopped, the way the connection
     * of a stopped process ends.
     */
    private static final class NodeStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;
        private final AtomicBoolean connected = new AtomicBoolean(true);

        private NodeStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                    @Nullable ProcessingContext processingContext,
                                                                    List<TaggedEventMessage<?>> events) {
            return delegate.appendEvents(condition, processingContext, events);
        }

        @Override
        public MessageStream<EventMessage> source(SourcingCondition condition,
                                                  @Nullable ProcessingContext processingContext) {
            return delegate.source(condition, processingContext);
        }

        @Override
        public MessageStream<EventMessage> stream(StreamingCondition condition) {
            return new DelegatingMessageStream<EventMessage, EventMessage>(delegate.stream(condition)) {
                @Override
                public Optional<Entry<EventMessage>> next() {
                    return delegate().next();
                }

                @Override
                public Optional<Entry<EventMessage>> peek() {
                    return delegate().peek();
                }

                @Override
                public void setCallback(Runnable callback) {
                    super.setCallback(() -> {
                        if (connected.get()) {
                            callback.run();
                        }
                    });
                }
            };
        }

        @Override
        public CompletableFuture<TrackingToken> firstToken() {
            return delegate.firstToken();
        }

        @Override
        public CompletableFuture<TrackingToken> latestToken() {
            return delegate.latestToken();
        }

        @Override
        public CompletableFuture<TrackingToken> tokenAt(Instant at) {
            return delegate.tokenAt(at);
        }

        @Override
        public void describeTo(ComponentDescriptor descriptor) {
            descriptor.describeWrapperOf(delegate);
        }
    }

    /**
     * Records which snapshots the engine loads, by qualified name.
     */
    private static final class RecordingSnapshotStore implements SnapshotStore {

        private final SnapshotStore delegate;
        private final Map<String, AtomicLong> loads = new ConcurrentHashMap<>();

        private RecordingSnapshotStore(SnapshotStore delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletableFuture<Void> store(QualifiedName qualifiedName, Object identifier, Snapshot snapshot,
                                             @Nullable ProcessingContext context) {
            return delegate.store(qualifiedName, identifier, snapshot, context);
        }

        @Override
        public CompletableFuture<@Nullable SnapshotMatch> load(List<SnapshotQuery> queries, Object identifier,
                                                               @Nullable ProcessingContext context) {
            queries.forEach(q -> loads.computeIfAbsent(q.qualifiedName().toString(), k -> new AtomicLong())
                                      .incrementAndGet());
            return delegate.load(queries, identifier, context);
        }

        @Override
        @SuppressWarnings("removal")
        public CompletableFuture<@Nullable Snapshot> load(QualifiedName qualifiedName, Object identifier,
                                                          @Nullable ProcessingContext context) {
            loads.computeIfAbsent(qualifiedName.toString(), k -> new AtomicLong()).incrementAndGet();
            return delegate.load(qualifiedName, identifier, context);
        }

        @Override
        public void describeTo(ComponentDescriptor descriptor) {
            descriptor.describeWrapperOf(delegate);
        }
    }

    /**
     * The shared token store as a node sees it while another node holds every claim: it claims nothing.
     */
    private record ClaimedElsewhereTokenStore(TokenStore delegate) implements TokenStore {

        @Override
        public CompletableFuture<List<Segment>> initializeTokenSegments(String processorName, int segmentCount,
                                                                        @Nullable TrackingToken initialToken,
                                                                        @Nullable ProcessingContext context) {
            return delegate.initializeTokenSegments(processorName, segmentCount, initialToken, context);
        }

        @Override
        public CompletableFuture<Void> storeToken(@Nullable TrackingToken token, String processorName, int segment,
                                                  @Nullable ProcessingContext context) {
            return CompletableFuture.failedFuture(new UnableToClaimTokenException("claimed by another node"));
        }

        @Override
        public CompletableFuture<TrackingToken> fetchToken(String processorName, int segment,
                                                           @Nullable ProcessingContext context) {
            return CompletableFuture.failedFuture(new UnableToClaimTokenException("claimed by another node"));
        }

        @Override
        public CompletableFuture<Void> releaseClaim(String processorName, int segment,
                                                    @Nullable ProcessingContext context) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Void> initializeSegment(@Nullable TrackingToken token, String processorName,
                                                         Segment segment, @Nullable ProcessingContext context) {
            return delegate.initializeSegment(token, processorName, segment, context);
        }

        @Override
        public CompletableFuture<Void> deleteToken(String processorName, int segment,
                                                   @Nullable ProcessingContext context) {
            return CompletableFuture.failedFuture(new UnableToClaimTokenException("claimed by another node"));
        }

        @Override
        public CompletableFuture<Segment> fetchSegment(String processorName, int segment,
                                                       @Nullable ProcessingContext context) {
            return delegate.fetchSegment(processorName, segment, context);
        }

        @Override
        public CompletableFuture<List<Segment>> fetchSegments(String processorName,
                                                              @Nullable ProcessingContext context) {
            return delegate.fetchSegments(processorName, context);
        }

        @Override
        public CompletableFuture<List<Segment>> fetchAvailableSegments(String processorName,
                                                                       @Nullable ProcessingContext context) {
            return CompletableFuture.completedFuture(List.of());
        }

        @Override
        public CompletableFuture<String> retrieveStorageIdentifier(@Nullable ProcessingContext context) {
            return delegate.retrieveStorageIdentifier(context);
        }
    }
}

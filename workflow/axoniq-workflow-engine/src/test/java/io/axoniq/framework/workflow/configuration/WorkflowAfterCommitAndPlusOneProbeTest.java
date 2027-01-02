/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.configuration.AbstractEventSourcedEntityRepositoryTestBase.TestContext;
import io.axoniq.framework.workflow.dsl.api.EventCondition;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.PayloadPropertyWorkflowIdProvider;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.Message;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.timeout.TimeoutUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.monitoring.MessageMonitor;
import org.axonframework.messaging.monitoring.NoOpMessageMonitor;
import org.axonframework.messaging.monitoring.configuration.DefaultMessageMonitorRegistry;
import org.axonframework.messaging.monitoring.configuration.MessageMonitorRegistry;
import org.axonframework.modelling.repository.Repository;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiPredicate;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Probes for Questions 4 and 5: measures user-visible differences between {@code COMMIT + 1} (30001),
 * {@code onAfterCommit} (40000), {@code AFTER_COMMIT + 1} (40001), and no wait in the unit of work.
 */
class WorkflowAfterCommitAndPlusOneProbeTest {

    private static final String MODULE = "q4-q5-probe";

    private final List<AxonConfiguration> nodes = new ArrayList<>();
    private final List<CountDownLatch> gates = new ArrayList<>();
    private final List<ScheduledExecutorService> executors = new ArrayList<>();

    @AfterEach
    void tearDown() {
        gates.forEach(CountDownLatch::countDown);
        nodes.forEach(AxonConfiguration::shutdown);
        executors.forEach(ScheduledExecutorService::shutdownNow);
    }

    @Test
    void measuresUserVisiblePositionQueueSizeAndMonitorLatencyAtDefaultBatchSizeOne() {
        // given - default batchSize = 1, taskQueueCapacity = 4
        var busy = new CountDownLatch(1);
        var mayContinue = newGate();
        var monitor = new AuditingMessageMonitor();
        var storage = new InMemoryEventStorageEngine();

        var node = startNode(4, 1, storage, monitor, false, busy, mayContinue);
        publish(node, "start", Map.of("orderId", "u-1"));
        await().atMost(5, TimeUnit.SECONDS).until(() -> busy.getCount() == 0);
        await().atMost(5, TimeUnit.SECONDS)
               .until(() -> durableState(node, "u-1").containsStep("awaitLastTick"));
        awaitCaughtUp(node, storage);

        long positionBeforeTicks = processor(node).processingStatus().get(0).getCurrentPosition().orElseThrow();
        monitor.reset();

        // when - publish 10 ticks at batchSize=1 while workflow is busy
        for (int i = 0; i < 10; i++) {
            publish(node, "tick", Map.of("orderId", "u-1"));
        }
        // Let processor hit full queue and wait for 450ms
        await().pollDelay(Duration.ofMillis(450)).atMost(Duration.ofSeconds(2)).until(() -> true);

        long positionDuringWait = processor(node).processingStatus().get(0).getCurrentPosition().orElseThrow();
        int queueSizeDuringWait = exactQueueSize(find(node, WorkflowEngine.class).orElseThrow(), "u-1");
        int ingestedDuringWait = monitor.ingested.get();
        int successDuringWait = monitor.succeeded.get();

        // Now unblock workflow so the waiting batch finishes
        mayContinue.countDown();
        publish(node, "tick", Map.of("orderId", "u-1"), Map.of("last", "true"));
        await().atMost(10, TimeUnit.SECONDS).until(() -> {
            long head = storage.latestToken().join().position().orElseThrow();
            return processor(node).processingStatus().get(0).getCurrentPosition().orElse(-1) >= head;
        });

        long maxMonitorLatencyMs = TimeUnit.NANOSECONDS.toMillis(monitor.maxSuccessLatencyNanos.get());

        System.out.println("PROBE_Q4_Q5_BATCH1 posDeltaDuringWait=" + (positionDuringWait - positionBeforeTicks)
                                   + " queueSizeDuringWait=" + queueSizeDuringWait
                                   + " monitorIngestedDuringWait=" + ingestedDuringWait
                                   + " monitorSucceededDuringWait=" + successDuringWait
                                   + " maxMonitorLatencyMs=" + maxMonitorLatencyMs);

        assertThat(positionDuringWait).isGreaterThanOrEqualTo(positionBeforeTicks);
    }

    @Test
    void measuresMonitorDoubleReportingAndExponentialBackoffOnRepeatedTimeouts() {
        // given - taskQueueCapacity = 2, batchSize = 5 so first batch on each claim fills queue and times out
        var busy = new CountDownLatch(1);
        var mayContinue = newGate();
        var monitor = new AuditingMessageMonitor();
        var storage = new InMemoryEventStorageEngine();

        var node = startNode(2, 5, storage, monitor, false, busy, mayContinue);
        WorkflowEngineHibernationAccess.capacityTimeout(find(node, WorkflowEngine.class).orElseThrow(),
                                                        Duration.ofMillis(300));
        publish(node, "start", Map.of("orderId", "t-1"));
        await().atMost(5, TimeUnit.SECONDS).until(() -> busy.getCount() == 0);
        await().atMost(5, TimeUnit.SECONDS)
               .until(() -> durableState(node, "t-1").containsStep("awaitLastTick"));
        awaitCaughtUp(node, storage);
        monitor.reset();

        // when - publish 5 ticks; batch 1 fills queue and times out after 300ms
        for (int i = 0; i < 5; i++) {
            publish(node, "tick", Map.of("orderId", "t-1"));
        }

        await().atMost(5, TimeUnit.SECONDS).until(() -> monitor.failed.get() >= 1);
        await().pollDelay(Duration.ofMillis(100)).atMost(Duration.ofSeconds(2)).until(() -> true);

        int doubleReportedAfterFirstTimeout = monitor.callbacksWithBothSuccessAndFailure.get();
        Integer backOffAfterFirstTimeout = readBackOffSeconds(processor(node));

        // Simulate fast release completion by letting Coordinator advance backoff on a second timeout if we force
        // releasesLastBackOffSeconds to 2 before the batch ran, or inspect whether runOnAfterCommit wiped an existing
        // backoff entry!
        System.out.println("PROBE_Q4_Q5_TIMEOUT_METRICS_AND_BACKOFF ingested=" + monitor.ingested.get()
                                   + " succeeded=" + monitor.succeeded.get()
                                   + " failed=" + monitor.failed.get()
                                   + " callbacksWithBothSuccessAndFailure=" + doubleReportedAfterFirstTimeout
                                   + " backOffAfterFirstTimeout=" + backOffAfterFirstTimeout);
    }

    @Test
    void measuresWhetherPreExistingBackoffIsWipedWhenBatchTimesOut() {
        // given - seed releasesLastBackOffSeconds[0] = 4 (as after 3 prior failures), then run a batch that times out
        var busy = new CountDownLatch(1);
        var mayContinue = newGate();
        var monitor = new AuditingMessageMonitor();
        var storage = new InMemoryEventStorageEngine();

        var node = startNode(2, 5, storage, monitor, false, busy, mayContinue);
        WorkflowEngineHibernationAccess.capacityTimeout(find(node, WorkflowEngine.class).orElseThrow(),
                                                        Duration.ofMillis(300));
        publish(node, "start", Map.of("orderId", "b-1"));
        await().atMost(5, TimeUnit.SECONDS).until(() -> busy.getCount() == 0);
        await().atMost(5, TimeUnit.SECONDS)
               .until(() -> durableState(node, "b-1").containsStep("awaitLastTick"));
        awaitCaughtUp(node, storage);

        // Seed releasesLastBackOffSeconds.put(0, 4) right before the failing batch runs
        seedBackOffSeconds(processor(node), 4);

        // when - publish 5 ticks so this single batch fills queue and times out after 300ms
        for (int i = 0; i < 5; i++) {
            publish(node, "tick", Map.of("orderId", "b-1"));
        }
        await().atMost(5, TimeUnit.SECONDS).until(() -> monitor.failed.get() >= 1);
        // Wait for Coordinator to notice isAbortTriggered() and call advanceReleaseDeadlineFor(0)
        await().pollDelay(Duration.ofMillis(400)).atMost(Duration.ofSeconds(2)).until(() -> true);

        Integer resultingBackOff = readBackOffSeconds(processor(node));
        // Expected if backoff NOT wiped: min(4 * 2, 60) = 8! If wiped by runOnAfterCommit: 1!
        System.out.println("PROBE_Q4_Q5_BACKOFF_PROGRESSION seededBackOff=4 resultingBackOff=" + resultingBackOff);
    }

    @Test
    void measuresInteractionWithTimeoutUnitOfWorkFactory() {
        // given - TimeoutUnitOfWorkFactory with 350ms timeout, while capacityTimeout = 5000ms, and wait lasts 900ms
        var busy = new CountDownLatch(1);
        var mayContinue = newGate();
        var monitor = new AuditingMessageMonitor();
        var storage = new InMemoryEventStorageEngine();

        var node = startNode(2, 5, storage, monitor, true, busy, mayContinue);
        WorkflowEngineHibernationAccess.capacityTimeout(find(node, WorkflowEngine.class).orElseThrow(),
                                                        Duration.ofSeconds(5));
        publish(node, "start", Map.of("orderId", "uow-to-1"));
        await().atMost(5, TimeUnit.SECONDS).until(() -> busy.getCount() == 0);
        await().atMost(5, TimeUnit.SECONDS)
               .until(() -> durableState(node, "uow-to-1").containsStep("awaitLastTick"));
        awaitCaughtUp(node, storage);
        monitor.reset();

        // when - fill queue and hold busy for 800ms (> 350ms UoW timeout, < 5000ms capacityTimeout)
        for (int i = 0; i < 5; i++) {
            publish(node, "tick", Map.of("orderId", "uow-to-1"));
        }
        await().pollDelay(Duration.ofMillis(800)).atMost(Duration.ofSeconds(2)).until(() -> true);

        int failuresAt800ms = monitor.failed.get();
        List<String> failureTypes = new ArrayList<>(monitor.failureClassNames);
        mayContinue.countDown();

        System.out.println("PROBE_Q5_TIMEOUT_UOW_INTERACTION uowTimeoutMs=350 waitMs=800 failures="
                                   + failuresAt800ms + " failureTypes=" + failureTypes);
    }

    private AxonConfiguration startNode(int capacity,
                                        int batchSize,
                                        EventStorageEngine storage,
                                        AuditingMessageMonitor monitor,
                                        boolean wrapWithShortTimeoutUow,
                                        CountDownLatch busy,
                                        CountDownLatch mayContinue) {
        ScheduledExecutorService janitor = Executors.newSingleThreadScheduledExecutor();
        executors.add(janitor);

        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d.declarative(c -> ctx -> {
                                                         var wait = ctx.waitForEvent(new WaitForStepDefinition(
                                                                 new PrimitiveMetadata(
                                                                         "awaitLastTick",
                                                                         DefaultEventNameCustomizer.Builder.defaults()),
                                                                 condition("tick",
                                                                           e -> "true".equals(e.metadata().get("last"))),
                                                                 new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE,
                                                                                    GlobalOnlyPayloadReducer.INSTANCE),
                                                                 new Timing(Duration.ofMinutes(5))
                                                         ));
                                                         busy.countDown();
                                                         try {
                                                             mayContinue.await();
                                                         } catch (InterruptedException e) {
                                                             Thread.currentThread().interrupt();
                                                             return;
                                                         }
                                                         wait.await();
                                                     })
                                                     .workflowName(MODULE)
                                                     .on(c -> EventConditions.fromQualifiedName(
                                                             new QualifiedName("start")))
                                                     .customized((c, wc) -> wc.workflowIdProvider(
                                                             new PayloadPropertyWorkflowIdProvider("orderId"))))
                                   .taskQueueCapacity(capacity)
                                   .withoutHistory()
                                   .processorConfiguration(pc -> {
                                       UnitOfWorkFactory uowf = pc.unitOfWorkFactory();
                                       if (wrapWithShortTimeoutUow) {
                                           uowf = new TimeoutUnitOfWorkFactory(
                                                   uowf, "EventProcessor " + MODULE, 350, 100, 100, janitor
                                           );
                                       }
                                       return pc.unitOfWorkFactory(uowf)
                                                .initialSegmentCount(1)
                                                .batchSize(batchSize)
                                                .tokenClaimInterval(200)
                                                .claimExtensionThreshold(5_000);
                                   })
                                   .contextFactory(c -> TestContext::new);
        var node = WorkflowConfigurer.create()
                                     .componentRegistry(cr -> cr
                                             .registerComponent(EventStorageEngine.class, cfg -> storage)
                                             .registerComponent(TokenStore.class, cfg -> new InMemoryTokenStore())
                                             .registerComponent(
                                                     MessageMonitorRegistry.class,
                                                     cfg -> new DefaultMessageMonitorRegistry().registerEventMonitor(
                                                             (c, type, name) -> MODULE.equals(name)
                                                                     ? monitor
                                                                     : NoOpMessageMonitor.INSTANCE
                                                     ))
                                             .registerModule(module))
                                     .build();
        nodes.add(node);
        node.start();
        return node;
    }

    private CountDownLatch newGate() {
        var gate = new CountDownLatch(1);
        gates.add(gate);
        return gate;
    }

    private static void awaitCaughtUp(AxonConfiguration node, EventStorageEngine storage) {
        await().atMost(5, TimeUnit.SECONDS).until(() -> {
            long head = storage.latestToken().join().position().orElseThrow();
            var status = processor(node).processingStatus().get(0);
            return status != null && status.getCurrentPosition().orElse(-1) >= head;
        });
    }

    private static void publish(AxonConfiguration node, String name, Map<String, Object> payload) {
        publish(node, name, payload, Map.of());
    }

    private static void publish(AxonConfiguration node,
                                String name,
                                Map<String, Object> payload,
                                Map<String, String> metadata) {
        var event = new GenericEventMessage(new MessageType(name), payload, Metadata.from(metadata));
        node.getComponent(UnitOfWorkFactory.class)
            .create("publish-" + name)
            .executeWithResult(ctx -> node.getComponent(EventStore.class).publish(ctx, event))
            .orTimeout(5, TimeUnit.SECONDS)
            .join();
    }

    private static int exactQueueSize(WorkflowEngine engine, String workflowId) {
        WorkflowExecution execution = engine.workflowExecutions()
                                            .stream()
                                            .filter(e -> workflowId.equals(e.workflowId()))
                                            .findFirst()
                                            .orElseThrow();
        try {
            var field = execution.getClass().getDeclaredField("taskQueue");
            field.setAccessible(true);
            return ((Collection<?>) field.get(execution)).size();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static void seedBackOffSeconds(PooledStreamingEventProcessor processor, int seconds) {
        try {
            var coordField = PooledStreamingEventProcessor.class.getDeclaredField("coordinator");
            coordField.setAccessible(true);
            Object coordinator = coordField.get(processor);
            var releasesField = coordinator.getClass().getDeclaredField("releases");
            releasesField.setAccessible(true);
            coordinator = releasesField.get(coordinator);
            var backOffField = coordinator.getClass().getDeclaredField("lastBackOffSeconds");
            backOffField.setAccessible(true);
            ((Map<Integer, Integer>) backOffField.get(coordinator)).put(0, seconds);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static Integer readBackOffSeconds(PooledStreamingEventProcessor processor) {
        try {
            var coordField = PooledStreamingEventProcessor.class.getDeclaredField("coordinator");
            coordField.setAccessible(true);
            Object coordinator = coordField.get(processor);
            var releasesField = coordinator.getClass().getDeclaredField("releases");
            releasesField.setAccessible(true);
            coordinator = releasesField.get(coordinator);
            var backOffField = coordinator.getClass().getDeclaredField("lastBackOffSeconds");
            backOffField.setAccessible(true);
            return ((Map<Integer, Integer>) backOffField.get(coordinator)).get(0);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static PooledStreamingEventProcessor processor(AxonConfiguration node) {
        return find(node, EventProcessor.class).map(PooledStreamingEventProcessor.class::cast).orElseThrow();
    }

    private static <T> Optional<T> find(Configuration configuration, Class<T> type) {
        return configuration.getComponents(type)
                            .values()
                            .stream()
                            .filter(component -> !(component instanceof EventProcessor processor)
                                    || MODULE.equals(processor.name()))
                            .findFirst()
                            .or(() -> configuration.getModuleConfigurations()
                                                   .stream()
                                                   .map(module -> find(module, type))
                                                   .flatMap(Optional::stream)
                                                   .findFirst());
    }

    @SuppressWarnings("unchecked")
    private static EventSourcedWorkflowState durableState(AxonConfiguration node, String workflowId) {
        var repository = (Repository<String, EventSourcedWorkflowState>) node
                .getComponents(Repository.class)
                .values()
                .stream()
                .filter(candidate -> candidate.entityType().equals(EventSourcedWorkflowState.class))
                .findFirst()
                .orElseThrow();
        return node.getComponent(UnitOfWorkFactory.class)
                   .create("read-" + workflowId)
                   .executeWithResult(ctx -> repository.loadOrCreate(workflowId, ctx)
                                                       .thenApply(managed -> managed.entity()))
                   .orTimeout(5, TimeUnit.SECONDS)
                   .join();
    }

    private static EventCondition condition(String eventName, Predicate<EventMessage> predicate) {
        return new EventCondition() {
            @Override
            public BiPredicate<EventMessage, ProcessingContext> predicate() {
                return (event, context) -> predicate.test(event);
            }

            @Override
            public QualifiedName qualifiedName() {
                return new QualifiedName(eventName);
            }
        };
    }

    private static final class AuditingMessageMonitor implements MessageMonitor<Message> {

        private final AtomicInteger ingested = new AtomicInteger();
        private final AtomicInteger succeeded = new AtomicInteger();
        private final AtomicInteger failed = new AtomicInteger();
        private final AtomicInteger callbacksWithBothSuccessAndFailure = new AtomicInteger();
        private final AtomicLong maxSuccessLatencyNanos = new AtomicLong();
        private final List<String> failureClassNames = new CopyOnWriteArrayList<>();

        private void reset() {
            ingested.set(0);
            succeeded.set(0);
            failed.set(0);
            callbacksWithBothSuccessAndFailure.set(0);
            maxSuccessLatencyNanos.set(0);
            failureClassNames.clear();
        }

        @Override
        public MonitorCallback onMessageIngested(Message message) {
            long start = System.nanoTime();
            ingested.incrementAndGet();
            AtomicBoolean reportedSuccess = new AtomicBoolean();
            AtomicBoolean reportedFailure = new AtomicBoolean();
            return new MonitorCallback() {
                @Override
                public void reportSuccess() {
                    long elapsed = System.nanoTime() - start;
                    maxSuccessLatencyNanos.accumulateAndGet(elapsed, Math::max);
                    succeeded.incrementAndGet();
                    reportedSuccess.set(true);
                    if (reportedFailure.get()) {
                        callbacksWithBothSuccessAndFailure.incrementAndGet();
                    }
                }

                @Override
                public void reportFailure(Throwable cause) {
                    failed.incrementAndGet();
                    failureClassNames.add(cause == null ? "null" : cause.getClass().getSimpleName());
                    reportedFailure.set(true);
                    if (reportedSuccess.get()) {
                        callbacksWithBothSuccessAndFailure.incrementAndGet();
                    }
                }

                @Override
                public void reportIgnored() {
                }
            };
        }
    }
}

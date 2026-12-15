/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.dsl.simple;

import io.axoniq.framework.workflow.configuration.WorkflowConfigurer;
import io.axoniq.framework.workflow.configuration.WorkflowModule;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.WorkflowState;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.query.api.WorkflowStateQuery;
import io.axoniq.framework.workflow.runtime.api.manager.WorkflowManager;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.TaggedEventMessage;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static io.axoniq.framework.workflow.dsl.base.BaseWorkflowContext.equalsTo;
import static io.axoniq.framework.workflow.runtime.association.Associations.associate;
import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Tests a segment release while a workflow is starting a wait, so the started event of the wait is appended but not
 * yet applied. A release stops the workflow on this node, it does not end it: the workflow stays non-terminal and
 * resumes when its segment is claimed again.
 *
 * @author Stefan Dragisic
 */
class StopWhileWaitStartsTest {

    private static final String MODULE = "orders";
    private static final String AWAIT_PAID = "awaitPaid";
    private static final String SLEEP = "coolDown";
    private static final Consumer<SimpleWorkflowContext> AWAITS_PAID = ctx -> ctx.awaitEvent(
            AWAIT_PAID,
            Paid.class,
            associate(payloadProperty("orderId"), equalsTo(String.valueOf(ctx.workflowPayload().get("orderId")))),
            step -> step.timeout(Duration.ofMinutes(5))
    );

    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final GatedStorageEngine storageEngine = new GatedStorageEngine(new InMemoryEventStorageEngine());
    private final List<AxonConfiguration> configurations = new ArrayList<>();

    @AfterEach
    void tearDown() {
        storageEngine.releaseStalledAppend();
        configurations.forEach(AxonConfiguration::shutdown);
    }

    @Nested
    class SegmentIsReleasedWhileTheWaitForPaidStarts {

        @Test
        void workflowStaysNonTerminalAndCompletesWhenPaidArrivesAfterTheSegmentIsClaimedAgain() {
            // given
            storageEngine.stallNextStartedAppendOf(AWAIT_PAID);
            var node = start(AWAITS_PAID);
            var workflowId = publish(node, new MessageType("start"), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS).until(storageEngine::startedAppendStalled);

            // when
            releaseTheSegmentWhileTheAppendIsInFlight(node);

            // then
            await().during(Duration.ofSeconds(2)).atMost(5, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(durableStatus(node, workflowId))
                           .as("durable status of the order workflow after its segment was released")
                           .isEqualTo(WorkflowStatus.STARTED));
            await().atMost(10, TimeUnit.SECONDS).until(() -> waitsForPaid(node));
            publish(node, new MessageType(Paid.class), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS)
                   .ignoreExceptions()
                   .until(() -> durableStatus(node, workflowId) == WorkflowStatus.COMPLETED);
        }
    }

    @Nested
    class WorkflowIsCancelledWhileTheWaitForPaidStarts {

        @Test
        void workflowEndsCancelled() {
            // given
            storageEngine.stallNextStartedAppendOf(AWAIT_PAID);
            var node = start(AWAITS_PAID);
            var workflowId = publish(node, new MessageType("start"), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS).until(storageEngine::startedAppendStalled);

            // when
            var cancellation = manager(node).findOne(WorkflowStateQuery.byWorkflowId(workflowId))
                                            .requestWorkflowCancellation(null);
            storageEngine.releaseStalledAppend();
            cancellation.orTimeout(10, TimeUnit.SECONDS).join();

            // then
            await().during(Duration.ofSeconds(2)).atMost(5, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(durableStatus(node, workflowId))
                           .as("durable status of the order workflow after it was cancelled")
                           .isEqualTo(WorkflowStatus.CANCELLED));
        }
    }

    @Nested
    class SegmentIsReleasedWhileASleepStarts {

        @Test
        void workflowStaysNonTerminal() {
            // given
            Consumer<SimpleWorkflowContext> body = ctx -> ctx.awaitSleep(SLEEP, Duration.ofMinutes(5));
            storageEngine.stallNextStartedAppendOf(SLEEP);
            var node = start(body);
            var workflowId = publish(node, new MessageType("start"), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS).until(storageEngine::startedAppendStalled);

            // when
            releaseTheSegmentWhileTheAppendIsInFlight(node);

            // then
            await().during(Duration.ofSeconds(2)).atMost(5, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(durableStatus(node, workflowId))
                           .as("durable status of the sleeping workflow after its segment was released")
                           .isEqualTo(WorkflowStatus.STARTED));
        }
    }

    @Nested
    class AnotherNodeTakesOverTheWaitForPaid {

        @Test
        void afterTheFirstNodeStopsDuringTheWait() {
            // given
            var nodeA = start(AWAITS_PAID);
            var workflowId = publish(nodeA, new MessageType("start"), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS).until(() -> waitsForPaid(nodeA));

            // when
            stopProcessing(nodeA);
            var nodeB = start(AWAITS_PAID);

            // then
            await().atMost(10, TimeUnit.SECONDS).until(() -> waitsForPaid(nodeB));
            publish(nodeB, new MessageType(Paid.class), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS)
                   .ignoreExceptions()
                   .until(() -> durableStatus(nodeB, workflowId) == WorkflowStatus.COMPLETED);
        }

        @Test
        void afterTheFirstNodeStopsWhileTheWaitStarts() {
            // given
            storageEngine.stallNextStartedAppendOf(AWAIT_PAID);
            var nodeA = start(AWAITS_PAID);
            var workflowId = publish(nodeA, new MessageType("start"), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS).until(storageEngine::startedAppendStalled);

            // when
            stopProcessingWhileTheAppendIsInFlight(nodeA);
            var nodeB = start(AWAITS_PAID);

            // then
            await().atMost(10, TimeUnit.SECONDS).until(() -> waitsForPaid(nodeB));
            publish(nodeB, new MessageType(Paid.class), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS)
                   .ignoreExceptions()
                   .until(() -> durableStatus(nodeB, workflowId) == WorkflowStatus.COMPLETED);
        }
    }

    /**
     * Stops the event processor of the node, which releases its segment the same way a node shutdown does. The rest of
     * the node stays up, because the shared in-memory event store keeps notifying its event stream on every append.
     */
    private static void stopProcessing(AxonConfiguration node) {
        processorOf(node).shutdown().orTimeout(10, TimeUnit.SECONDS).join();
    }

    /**
     * Stops the event processor of the node, and lets the stalled append land once the engine has stopped the workflow
     * body.
     */
    private void stopProcessingWhileTheAppendIsInFlight(AxonConfiguration node) {
        var engine = engine(node);
        var shutdown = processorOf(node).shutdown();
        await().atMost(10, TimeUnit.SECONDS).until(() -> engine.workflowExecutions().isEmpty());
        storageEngine.releaseStalledAppend();
        shutdown.orTimeout(10, TimeUnit.SECONDS).join();
    }

    private static boolean waitsForPaid(AxonConfiguration node) {
        return engine(node).workflowExecutions().stream().anyMatch(
                execution -> execution.isRunning() && execution.state().containsStep(AWAIT_PAID)
        );
    }

    /**
     * Releases the only segment for a short while, and lets the stalled append land once the engine has stopped the
     * workflow body. The node claims the segment again afterwards.
     */
    private void releaseTheSegmentWhileTheAppendIsInFlight(AxonConfiguration node) {
        var engine = engine(node);
        var release = processorOf(node).releaseSegment(0, 500, TimeUnit.MILLISECONDS);
        await().atMost(10, TimeUnit.SECONDS).until(() -> engine.workflowExecutions().isEmpty());
        release.orTimeout(10, TimeUnit.SECONDS).join();
        storageEngine.releaseStalledAppend();
    }

    private static PooledStreamingEventProcessor processorOf(Configuration configuration) {
        return findProcessor(configuration).orElseThrow();
    }

    private static Optional<PooledStreamingEventProcessor> findProcessor(Configuration configuration) {
        return configuration.getComponents(EventProcessor.class)
                            .values()
                            .stream()
                            .filter(processor -> processor instanceof PooledStreamingEventProcessor)
                            .map(PooledStreamingEventProcessor.class::cast)
                            .filter(processor -> MODULE.equals(processor.name()))
                            .findFirst()
                            .or(() -> configuration.getModuleConfigurations()
                                                   .stream()
                                                   .map(StopWhileWaitStartsTest::findProcessor)
                                                   .flatMap(Optional::stream)
                                                   .findFirst());
    }

    private AxonConfiguration start(Consumer<SimpleWorkflowContext> body) {
        var module = WorkflowModule.configure(MODULE, SimpleWorkflowContext.class)
                                   .definition(d -> d
                                           .declarative(c -> body::accept)
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized()
                                   )
                                   .processorConfiguration(pc -> pc.initialSegmentCount(1))
                                   .contextFactory(c -> new SimpleWorkflowContextFactory());
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
        var configuration = configurer.build();
        configurations.add(configuration);
        configuration.start();
        return configuration;
    }

    private static WorkflowEngine engine(AxonConfiguration configuration) {
        return configuration.getComponents(WorkflowEngine.class).get("WorkflowEngine[" + MODULE + "]");
    }

    /**
     * Publishes an event and returns its identifier, which is the default workflow id of a start event.
     */
    private static String publish(AxonConfiguration configuration, MessageType type, Object payload) {
        var event = new GenericEventMessage(type, payload);
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + type.name())
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
        return event.identifier();
    }

    @Nullable
    private static WorkflowStatus durableStatus(AxonConfiguration configuration, String workflowId) {
        WorkflowState state = manager(configuration).findOne(WorkflowStateQuery.byWorkflowId(workflowId))
                                                    .singleState()
                                                    .orTimeout(5, TimeUnit.SECONDS)
                                                    .join();
        return state == null ? null : state.workflowStatus();
    }

    private static WorkflowManager manager(AxonConfiguration configuration) {
        return configuration.getComponents(WorkflowManager.class).get("WorkflowManager[" + MODULE + "]");
    }

    public record Paid(String orderId) {

    }

    /**
     * Holds back the first append of a given step's started event until the test releases it, the way an event store
     * under load leaves the start of a wait in flight for a while.
     */
    private static final class GatedStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;
        private final CompletableFuture<Void> gate = new CompletableFuture<>();
        private final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicBoolean stalled = new AtomicBoolean();
        private volatile String stepName;

        private GatedStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        private void stallNextStartedAppendOf(String stepName) {
            this.stepName = stepName;
            armed.set(true);
        }

        private boolean startedAppendStalled() {
            return stalled.get();
        }

        private void releaseStalledAppend() {
            gate.complete(null);
        }

        @Override
        public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                    ProcessingContext processingContext,
                                                                    List<TaggedEventMessage<?>> events) {
            if (events.stream().anyMatch(this::isArmedStartedStep) && armed.compareAndSet(true, false)) {
                stalled.set(true);
                return gate.thenCompose(ignored -> delegate.appendEvents(condition, processingContext, events));
            }
            return delegate.appendEvents(condition, processingContext, events);
        }

        private boolean isArmedStartedStep(TaggedEventMessage<?> tagged) {
            var metadata = tagged.event().metadata();
            return stepName != null
                    && stepName.equals(metadata.get(MetadataUtils.METADATA_KEY_STEP_NAME))
                    && "STARTED".equals(metadata.get(MetadataUtils.METADATA_KEY_TYPE));
        }

        @Override
        public MessageStream<EventMessage> source(SourcingCondition condition, ProcessingContext processingContext) {
            return delegate.source(condition, processingContext);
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
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.dsl.kotlin;

import io.axoniq.framework.workflow.configuration.WorkflowConfigurer;
import io.axoniq.framework.workflow.configuration.WorkflowModule;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.WorkflowState;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.dsl.api.WorkflowStepResult;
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
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Tests a segment release while a {@link Kontext#block} step waits for its own append. A release stops the workflow
 * on this node, it does not end it: the workflow stays non-terminal.
 *
 * @author Stefan Dragisic
 */
class KontextStopWhileStepStartsTest {

    private static final String MODULE = "orders";
    private static final String STEP = "chargePayment";

    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final GatedStorageEngine storageEngine = new GatedStorageEngine(new InMemoryEventStorageEngine());
    private final List<AxonConfiguration> configurations = new ArrayList<>();

    @AfterEach
    void tearDown() {
        storageEngine.releaseStalledAppend();
        configurations.forEach(AxonConfiguration::shutdown);
    }

    @Nested
    class SegmentIsReleasedWhileABlockStepStarts {

        @Test
        void executeKeepsTheWorkflowNonTerminal() {
            // given
            var node = startWithStalledStep(
                    ctx -> k -> k.execute(ctx.defaultExecuteStepDefinition(STEP, Map.of(), (pc, payload) -> payload))
            );
            var workflowId = publish(node, new MessageType("start"), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS).until(storageEngine::appendStalled);

            // when
            processorOf(node).releaseSegment(0, 10, TimeUnit.SECONDS);
            await().atMost(10, TimeUnit.SECONDS).until(() -> engine(node).workflowExecutions().isEmpty());
            storageEngine.releaseStalledAppend();

            // then
            assertStaysStarted(node, workflowId);
        }

        @Test
        void publishKeepsTheWorkflowNonTerminal() {
            // given
            var node = startWithStalledStep(ctx -> k -> k.publish(ctx.defaultPublishStepDefinition(
                    STEP, new GenericEventMessage(new MessageType("paymentRequested"), Map.of("orderId", "order-1"))
            )));
            var workflowId = publish(node, new MessageType("start"), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS).until(storageEngine::appendStalled);

            // when
            releaseTheSegmentAndLetTheAppendLand(node);

            // then
            assertStaysStarted(node, workflowId);
        }

        @Test
        void modifyPayloadKeepsTheWorkflowNonTerminal() {
            // given
            var node = startWithStalledStep(ctx -> k -> k.modifyPayload(ctx.defaultPayloadStepDefinition(
                    STEP, payload -> Map.of("charged", true)
            )));
            var workflowId = publish(node, new MessageType("start"), Map.of("orderId", "order-1"));
            await().atMost(10, TimeUnit.SECONDS).until(storageEngine::appendStalled);

            // when
            releaseTheSegmentAndLetTheAppendLand(node);

            // then
            assertStaysStarted(node, workflowId);
        }
    }

    /**
     * Releases the only segment while the workflow driver blocks on its own append, and lets the append land once the
     * release has started. The segment stays released while the test checks the durable status.
     */
    private void releaseTheSegmentAndLetTheAppendLand(AxonConfiguration node) {
        processorOf(node).releaseSegment(0, 10, TimeUnit.SECONDS);
        await().pollDelay(Duration.ofMillis(300)).until(() -> true);
        storageEngine.releaseStalledAppend();
        await().atMost(10, TimeUnit.SECONDS).until(() -> engine(node).workflowExecutions().isEmpty());
    }

    private static void assertStaysStarted(AxonConfiguration node, String workflowId) {
        await().during(Duration.ofSeconds(2)).atMost(5, TimeUnit.SECONDS)
               .untilAsserted(() -> assertThat(durableStatus(node, workflowId))
                       .as("durable status of the order workflow after its segment was released")
                       .isEqualTo(WorkflowStatus.STARTED));
    }

    private AxonConfiguration startWithStalledStep(
            Function<WorkflowKontext, Function<Kontext, WorkflowStepResult>> step
    ) {
        storageEngine.stallNextAppendOf(STEP);
        var module = WorkflowModule.configure(MODULE, WorkflowKontext.class)
                                   .definition(d -> d
                                           .declarative(c -> ctx -> new Kontext(ctx).block(step.apply(ctx)::apply))
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized()
                                   )
                                   .processorConfiguration(pc -> pc.initialSegmentCount(1))
                                   .contextFactory(c -> new WorkflowKontextFactory());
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
                                                   .map(KontextStopWhileStepStartsTest::findProcessor)
                                                   .flatMap(Optional::stream)
                                                   .findFirst());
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
        WorkflowState state = configuration.getComponents(WorkflowManager.class)
                                           .get("WorkflowManager[" + MODULE + "]")
                                           .findOne(WorkflowStateQuery.byWorkflowId(workflowId))
                                           .singleState()
                                           .orTimeout(5, TimeUnit.SECONDS)
                                           .join();
        return state == null ? null : state.workflowStatus();
    }

    /**
     * Holds back the first append that carries an event of the given step until the test releases it, the way an
     * event store under load leaves a step's own append in flight for a while.
     */
    private static final class GatedStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;
        private final CompletableFuture<Void> gate = new CompletableFuture<>();
        private final AtomicBoolean armed = new AtomicBoolean();
        private final AtomicBoolean stalled = new AtomicBoolean();
        private volatile @Nullable String stepName;

        private GatedStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        private void stallNextAppendOf(String stepName) {
            this.stepName = stepName;
            armed.set(true);
        }

        private boolean appendStalled() {
            return stalled.get();
        }

        private void releaseStalledAppend() {
            gate.complete(null);
        }

        @Override
        public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                    ProcessingContext processingContext,
                                                                    List<TaggedEventMessage<?>> events) {
            if (events.stream().anyMatch(this::isArmedStep) && armed.compareAndSet(true, false)) {
                stalled.set(true);
                return gate.thenCompose(ignored -> delegate.appendEvents(condition, processingContext, events));
            }
            return delegate.appendEvents(condition, processingContext, events);
        }

        private boolean isArmedStep(TaggedEventMessage<?> tagged) {
            var armedStep = stepName;
            return armedStep != null
                    && armedStep.equals(tagged.event().metadata().get(MetadataUtils.METADATA_KEY_STEP_NAME));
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

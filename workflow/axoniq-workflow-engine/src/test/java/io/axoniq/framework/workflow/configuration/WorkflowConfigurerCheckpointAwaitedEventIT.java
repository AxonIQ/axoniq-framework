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
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineCheckpointingSupport;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.TaggedEventMessage;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Drives the default {@link WorkflowConfigurer} wiring, with a real event processor, token store and event store, to
 * check that a wait step's awaited event is only passed by the stored token once the wake is durable.
 * <p>
 * The oracle is the stored token of the single segment compared with the position of the awaited event.
 *
 * @author Mateusz Nowak
 */
class WorkflowConfigurerCheckpointAwaitedEventIT {

    private static final SimpleUnitOfWorkFactory UNIT_OF_WORK_FACTORY =
            new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE);

    private static final String MODULE = "wake-checkpoint";
    private static final String PROCESSOR = MODULE;
    private static final String WAIT_STEP = "awaitPaid";
    private static final WaitForStepDefinition AWAIT_PAID = new WaitForStepDefinition(
            new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
            EventConditions.fromQualifiedName(new QualifiedName("paid")),
            new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
            new Timing(Duration.ofMinutes(5))
    );
    private static final Consumer<TestContext> AWAIT_PAID_BODY = ctx -> ctx.awaitEvent(AWAIT_PAID);

    private GatedStorageEngine storageEngine = new GatedStorageEngine(new InMemoryEventStorageEngine());
    private final List<AxonConfiguration> configurations = new ArrayList<>();

    @AfterEach
    void tearDown() {
        storageEngine.failStalledAppend();
        configurations.forEach(AxonConfiguration::shutdown);
    }

    @Nested
    class StoredToken {

        @Test
        void neverCoversTheAwaitedEventWhileItsCompletedStepAppendIsHeldAndMovesPastItOnceReleased() {
            // given / when
            // 100 nodes each receive the awaited event while the completed step append is held
            var covered = 0;
            for (int i = 0; i < 100; i++) {
                storageEngine = new GatedStorageEngine(new InMemoryEventStorageEngine());
                var nodeTokenStore = new InMemoryTokenStore();
                var checkpoints = new RecordingCheckpointing();
                var node = start(nodeTokenStore, checkpoints, AWAIT_PAID_BODY);
                startWorkflow(node);
                storageEngine.stallNextCompletedAppendOf(WAIT_STEP);
                publish(node, "paid");
                var paidPosition = latestToken();
                await().atMost(5, TimeUnit.SECONDS).until(storageEngine::completedAppendStalled);
                // the checkpoint of the awaited event is requested, and is then held back or already stored
                await().atMost(5, TimeUnit.SECONDS)
                       .until(() -> checkpoints.requestedAt(paidPosition)
                                               .map(held -> !held.isDone() || covers(storedToken(nodeTokenStore),
                                                                                     paidPosition))
                                               .orElse(false));
                if (covers(storedToken(nodeTokenStore), paidPosition)) {
                    covered++;
                }

                // then
                storageEngine.releaseStalledAppend();
                await().atMost(5, TimeUnit.SECONDS)
                       .untilAsserted(() -> assertThat(storedToken(nodeTokenStore)).satisfies(
                               stored -> assertThat(covers(stored, paidPosition))
                                       .as("stored token covers the awaited event once its completed step is durable")
                                       .isTrue()));
                node.shutdown();
                configurations.remove(node);
            }
            assertThat(covered)
                    .as("nodes whose stored token covered the awaited event while the completed step was not durable")
                    .isZero();
        }
    }

    private AxonConfiguration start(TokenStore tokenStore,
                                    RecordingCheckpointing checkpointing,
                                    Consumer<TestContext> body) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> body::accept)
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized()
                                   )
                                   .processorConfiguration(pc -> pc.initialSegmentCount(1))
                                   .contextFactory(c -> TestContext::new);
        ((SimpleWorkflowModule<TestContext>) module).componentRegistry(cr -> cr.registerComponent(
                WorkflowEngineCheckpointingSupport.class,
                c -> checkpointing.delegatingTo(c.getComponent(WorkflowEngine.class, "WorkflowEngine[" + MODULE + "]"))
        ));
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

    /**
     * Starts one workflow and returns its id once its wait step is durably started.
     */
    private String startWorkflow(AxonConfiguration configuration) {
        publish(configuration, "start");
        var engine = configuration.getComponents(WorkflowEngine.class).get("WorkflowEngine[" + MODULE + "]");
        await().atMost(5, TimeUnit.SECONDS).until(() -> engine.workflowExecutions().size() == 1);
        var workflowId = engine.workflowExecutions().iterator().next().workflowId();
        await().atMost(5, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).containsStep(WAIT_STEP));
        return workflowId;
    }

    private static String publish(AxonConfiguration configuration, String eventName) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", "order-1"));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
        return event.identifier();
    }

    private TrackingToken latestToken() {
        return storageEngine.latestToken().orTimeout(5, TimeUnit.SECONDS).join();
    }

    @Nullable
    private static TrackingToken storedToken(TokenStore tokenStore) {
        return UNIT_OF_WORK_FACTORY.create()
                                   .executeWithResult(ctx -> tokenStore.fetchToken(PROCESSOR, 0, ctx))
                                   .orTimeout(5, TimeUnit.SECONDS)
                                   .join();
    }

    private static boolean covers(@Nullable TrackingToken stored, TrackingToken position) {
        return stored != null && stored.covers(position);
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
                                                                .thenApply(managed -> managed.entity()))
                            .orTimeout(5, TimeUnit.SECONDS)
                            .join();
    }

    /**
     * Records every checkpoint the event processor asks the workflow engine to make, with the future that says when the
     * engine let it through.
     */
    private static final class RecordingCheckpointing {

        private final List<Request> requests = new CopyOnWriteArrayList<>();

        private WorkflowEngineCheckpointingSupport delegatingTo(WorkflowEngine engine) {
            return new WorkflowEngineCheckpointingSupport(engine, 0L) {
                @Override
                public CompletableFuture<TrackingToken> onCheckpointAdvanced(Segment segment,
                                                                             TrackingToken requested) {
                    var result = super.onCheckpointAdvanced(segment, requested);
                    requests.add(new Request(requested, result));
                    return result;
                }
            };
        }

        /**
         * The outcome of the first checkpoint request that covers the given position, once one was made.
         */
        private Optional<CompletableFuture<TrackingToken>> requestedAt(TrackingToken position) {
            return requests.stream()
                           .filter(request -> request.token().covers(position))
                           .findFirst()
                           .map(Request::result);
        }

        private record Request(TrackingToken token, CompletableFuture<TrackingToken> result) {

        }
    }

    /**
     * Holds back the first append of a given step's completed event until the test releases it, the way a slow or
     * crashing event store leaves a wake without its durable result.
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

        private void stallNextCompletedAppendOf(String stepName) {
            this.stepName = stepName;
            armed.set(true);
        }

        private boolean completedAppendStalled() {
            return stalled.get();
        }

        private void releaseStalledAppend() {
            gate.complete(null);
        }

        private void failStalledAppend() {
            gate.completeExceptionally(new IllegalStateException("node crashed before the append completed"));
        }

        @Override
        public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                    ProcessingContext processingContext,
                                                                    List<TaggedEventMessage<?>> events) {
            if (events.stream().anyMatch(this::isArmedCompletedStep) && armed.compareAndSet(true, false)) {
                stalled.set(true);
                return gate.thenCompose(ignored -> delegate.appendEvents(condition, processingContext, events));
            }
            return delegate.appendEvents(condition, processingContext, events);
        }

        private boolean isArmedCompletedStep(TaggedEventMessage<?> tagged) {
            var metadata = tagged.event().metadata();
            return stepName != null
                    && stepName.equals(metadata.get(MetadataUtils.METADATA_KEY_STEP_NAME))
                    && "COMPLETED".equals(metadata.get(MetadataUtils.METADATA_KEY_TYPE));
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

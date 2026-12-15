/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.AbstractWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.configuration.DecoratorDefinition;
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
import org.axonframework.messaging.core.unitofwork.UnitOfWork;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkConfiguration;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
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
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Tests that the unit of work of a wake from hibernation does no work of its own: nothing is appended to or read from
 * the event store with its context. Its commit then has nothing to send, so a failing commit, for example a dropped
 * database connection, cannot leave a workflow in memory without running, with its hibernation already replaced.
 * The history is read in the separate unit of work of the restore, and every event is appended by a step's own unit of
 * work.
 *
 * @author Stefan Dragisic
 */
class WorkflowHibernationWakeUnitOfWorkTest {

    private static final String MODULE = "hibernation";
    private static final String WAIT_STEP = "awaitPaid";

    private final Set<ProcessingContext> wakeContexts = Collections.synchronizedSet(
            Collections.newSetFromMap(new IdentityHashMap<>())
    );
    private final AtomicInteger wakes = new AtomicInteger();
    private final List<String> wakeStoreAccess = Collections.synchronizedList(new ArrayList<>());
    private @Nullable AxonConfiguration configuration;

    @AfterEach
    void tearDown() {
        if (configuration != null) {
            configuration.shutdown();
        }
    }

    @Test
    void wakeByTheAwaitedEventNeitherAppendsToNorReadsFromTheEventStoreInItsUnitOfWork() {
        // given: a hibernated workflow
        var started = start();
        var workflowId = publish(started, "start");
        awaitStepStarted(started, workflowId);
        awaitHibernated(started, workflowId);

        // when
        publish(started, "paid");

        // then
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(started, workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
        assertThat(wakes.get())
                .as("the workflow was woken in a unit of work named wake-...")
                .isPositive();
        // The wake's commit then has nothing to send to a database or to Axon Server.
        assertThat(wakeStoreAccess)
                .as("event store calls made with the context of the wake's unit of work")
                .isEmpty();
    }

    private AxonConfiguration start() {
        var module = WorkflowModule.configure(MODULE, WakeContext.class)
                                   .definition(d -> d.declarative(c -> this::body)
                                                     .workflowName(MODULE)
                                                     .on(c -> EventConditions.fromQualifiedName(
                                                             new QualifiedName("start")
                                                     ))
                                                     .notCustomized())
                                   .contextFactory(c -> WakeContext::new)
                                   .withHibernation(WorkflowHibernationConfiguration.defaults());
        var started = WorkflowConfigurer.create()
                                        .componentRegistry(cr -> cr
                                                .registerComponent(EventStorageEngine.class,
                                                                   cfg -> new RecordingStorageEngine(
                                                                           new InMemoryEventStorageEngine()))
                                                .registerComponent(TokenStore.class, cfg -> new InMemoryTokenStore())
                                                .registerDecorator(DecoratorDefinition
                                                        .forType(UnitOfWorkFactory.class)
                                                        .with((cfg, name, delegate) -> new WakeObservingFactory(
                                                                delegate)))
                                                .registerModule(module))
                                        .build();
        started.start();
        configuration = started;
        return started;
    }

    private void body(WakeContext ctx) {
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.fromQualifiedName(
                        new QualifiedName("paid"),
                        Associations.associate(
                                payloadProperty("orderId"),
                                "=",
                                String.valueOf(ctx.workflowPayload().get("orderId")))
                ),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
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

    private static void awaitStepStarted(AxonConfiguration configuration, String workflowId) {
        await().atMost(5, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).getStep(WAIT_STEP).status()
                       == StepStatus.STARTED);
    }

    private static void awaitHibernated(AxonConfiguration configuration, String workflowId) {
        var engine = engine(configuration);
        await().atMost(5, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(50)).until(() -> {
            WorkflowEngineHibernationAccess.runIdleScan(engine);
            return engine.workflowExecutions().stream().map(WorkflowExecution::workflowId)
                         .noneMatch(workflowId::equals);
        });
    }

    private static WorkflowEngine engine(Configuration configuration) {
        return configuration.getComponents(WorkflowEngine.class).values().stream().findFirst()
                            .or(() -> configuration.getModuleConfigurations().stream()
                                                   .flatMap(module -> module.getComponents(WorkflowEngine.class)
                                                                            .values().stream())
                                                   .findFirst())
                            .or(() -> configuration.getModuleConfigurations().stream()
                                                   .flatMap(module -> module.getModuleConfigurations().stream())
                                                   .flatMap(module -> module.getComponents(WorkflowEngine.class)
                                                                            .values().stream())
                                                   .findFirst())
                            .orElseThrow();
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
     * Remembers the context of every unit of work whose name starts with {@code wake-}, until that unit of work committed.
     */
    private final class WakeObservingFactory implements UnitOfWorkFactory {

        private final UnitOfWorkFactory delegate;

        private WakeObservingFactory(UnitOfWorkFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public UnitOfWork create(String identifier,
                                 Function<UnitOfWorkConfiguration, UnitOfWorkConfiguration> customization) {
            var unitOfWork = delegate.create(identifier, customization);
            if (identifier.startsWith("wake-")) {
                unitOfWork.runOnPreInvocation(ctx -> {
                    wakes.incrementAndGet();
                    wakeContexts.add(ctx);
                });
                // The woken workflow keeps using this context for its steps once the wake committed.
                unitOfWork.runOnAfterCommit(wakeContexts::remove);
            }
            return unitOfWork;
        }
    }

    /**
     * Delegates to an in-memory engine, and notes every append or read made with the context of a wake.
     */
    private final class RecordingStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;

        private RecordingStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        @Override
        public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                    ProcessingContext processingContext,
                                                                    List<TaggedEventMessage<?>> events) {
            note("append", processingContext);
            return delegate.appendEvents(condition, processingContext, events);
        }

        @Override
        public MessageStream<EventMessage> source(SourcingCondition condition, ProcessingContext processingContext) {
            note("source", processingContext);
            return delegate.source(condition, processingContext);
        }

        private void note(String call, @Nullable ProcessingContext processingContext) {
            if (processingContext != null && wakeContexts.contains(processingContext)) {
                wakeStoreAccess.add(call);
            }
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
     * Workflow context of the test workflow.
     */
    static class WakeContext extends AbstractWorkflowContext {

        WakeContext(Map<String, @Nullable Object> payload,
                    String workflowId,
                    ProcessingContext processingContext,
                    WorkflowConfiguration<?> workflowConfiguration) {
            super(workflowId, payload, processingContext, workflowConfiguration);
        }
    }
}

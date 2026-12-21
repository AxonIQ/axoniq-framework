/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.dsl.api.EventCondition;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.execution.AbstractWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.Transaction;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventstreaming.EventCriteria;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiPredicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Tests which {@link ProcessingContext} a workflow status listener gets: an open unit of work that the workflow thread
 * commits itself, never the context of the event processor batch, which the processor thread commits on its own. A
 * failure to begin that unit of work must not end the workflow.
 *
 * @author Stefan Dragisic
 */
class WorkflowStatusChangeListenerProcessingContextTest {

    private static final String MODULE = "listenerContext";

    private final List<Call> calls = new CopyOnWriteArrayList<>();
    private final AtomicReference<Thread> workflowThread = new AtomicReference<>();
    private @Nullable AxonConfiguration configuration;

    @AfterEach
    void tearDown() {
        if (configuration != null) {
            configuration.shutdown();
        }
    }

    @Nested
    class StatusChangeListener {

        @Test
        void listenerGetsAnOpenUnitOfWorkOfItsOwnThread() {
            // given: a workflow that completes right away, with a listener on STARTED and on COMPLETED
            var started = start(false);

            // when
            publish(started, "start");

            // then
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> calls.stream().anyMatch(call -> call.site().equals("listener COMPLETED")));
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> calls.stream().allMatch(call -> call.committedOn().get() != null));
            assertThat(calls).filteredOn(call -> call.site().startsWith("listener"))
                             .hasSize(2)
                             .allMatch(Call::ownsAnOpenUnitOfWork);
        }
    }

    @Nested
    class TransactionThatCannotBegin {

        @Test
        void workflowCompletesWhenTheNextTransactionOnTheWorkflowThreadCannotBegin() {
            // given: a workflow waiting for an event, and a transaction manager that fails the next transaction the
            // workflow thread begins, as a connection pool does when it times out
            var failNext = new AtomicBoolean();
            var failedBegins = new AtomicInteger();
            TransactionManager failingOnce = () -> {
                if (Thread.currentThread() == workflowThread.get() && failNext.compareAndSet(true, false)) {
                    failedBegins.incrementAndGet();
                    throw new IllegalStateException("could not begin a transaction");
                }
                return new Transaction() {
                    @Override
                    public void commit() {
                    }

                    @Override
                    public void rollback() {
                    }
                };
            };
            var started = start(true, failingOnce);
            publish(started, "start");
            await().atMost(10, TimeUnit.SECONDS)
                   .until(() -> calls.stream().anyMatch(call -> call.site().equals("listener STARTED")));

            // when
            failNext.set(true);
            await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).until(() -> {
                publish(started, "paid");
                return storedEventNames(started).stream().anyMatch(name -> name.endsWith("Completed")
                        || name.endsWith("Failed"));
            });

            // then: the awaited event arrived, so the workflow completes
            assertThat(failedBegins).hasValue(1);
            assertThat(storedEventNames(started)).anyMatch(name -> name.endsWith("ListenerContextCompleted"))
                                                 .noneMatch(name -> name.endsWith("ListenerContextFailed"));
        }
    }

    private AxonConfiguration start(boolean awaitPaid) {
        return start(awaitPaid, null);
    }

    private AxonConfiguration start(boolean awaitPaid, @Nullable TransactionManager transactionManager) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d.declarative(c -> ctx -> body(ctx, awaitPaid))
                                                     .workflowName(MODULE)
                                                     .on(c -> EventConditions.fromQualifiedName(
                                                             new QualifiedName("start")
                                                     ))
                                                     .customized((c, config) -> config
                                                             .registerWorkflowStatusChangeListener(
                                                                     WorkflowStatus.STARTED, this::onStatus)
                                                             .registerWorkflowStatusChangeListener(
                                                                     WorkflowStatus.COMPLETED, this::onStatus)))
                                   .contextFactory(c -> TestContext::new);
        var started = WorkflowConfigurer.create()
                                        .componentRegistry(cr -> cr
                                                .registerComponent(EventStorageEngine.class,
                                                                   cfg -> new InMemoryEventStorageEngine())
                                                .registerComponent(TokenStore.class, cfg -> new InMemoryTokenStore())
                                                .registerModule(module))
                                        .componentRegistry(cr -> {
                                            if (transactionManager != null) {
                                                cr.registerComponent(TransactionManager.class,
                                                                     cfg -> transactionManager);
                                            }
                                        })
                                        .build();
        started.start();
        configuration = started;
        return started;
    }

    private void body(TestContext ctx, boolean awaitPaid) {
        workflowThread.set(Thread.currentThread());
        if (!awaitPaid) {
            return;
        }
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata("awaitPaid", DefaultEventNameCustomizer.Builder.defaults()),
                new EventCondition() {
                    @Override
                    public BiPredicate<EventMessage, ProcessingContext> predicate() {
                        return (event, processingContext) -> {
                            note("condition", processingContext);
                            return true;
                        };
                    }

                    @Override
                    public QualifiedName qualifiedName() {
                        return new QualifiedName("paid");
                    }
                },
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
    }

    private void onStatus(WorkflowStatus status,
                          io.axoniq.framework.workflow.dsl.api.WorkflowContext context,
                          ProcessingContext processingContext) {
        note("listener " + status, processingContext);
    }

    /**
     * Notes the calling thread and the state of the given context at call time, and the thread that later commits the
     * unit of work behind that context.
     */
    private void note(String site, ProcessingContext processingContext) {
        var committedOn = new AtomicReference<Object>();
        var call = new Call(site,
                            Thread.currentThread(),
                            processingContext.isStarted(),
                            processingContext.isCommitted(),
                            committedOn);
        try {
            processingContext.runOnAfterCommit(c -> committedOn.set(Thread.currentThread()));
        } catch (RuntimeException e) {
            // The unit of work behind the context committed already, so nothing can be registered on it.
            committedOn.set(e);
        }
        calls.add(call);
    }

    private static List<String> storedEventNames(AxonConfiguration configuration) {
        return configuration.getComponent(EventStorageEngine.class)
                            .source(SourcingCondition.conditionFor(EventCriteria.havingAnyTag()), null)
                            .<List<String>>reduce(new ArrayList<>(), (names, entry) -> {
                                names.add(entry.message().type().name());
                                return names;
                            })
                            .orTimeout(5, TimeUnit.SECONDS)
                            .join();
    }

    private static void publish(AxonConfiguration configuration, String eventName) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", "order-1"));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
    }

    /**
     * One call made with a {@link ProcessingContext}.
     *
     * @param site        what was called
     * @param thread      the thread that made the call
     * @param started     whether the context was started at call time
     * @param committed   whether the context was committed at call time
     * @param committedOn the thread that committed the unit of work behind the context once it did, or the failure
     *                    to register on a context that committed before the call
     */
    private record Call(String site,
                        Thread thread,
                        boolean started,
                        boolean committed,
                        AtomicReference<Object> committedOn) {

        /**
         * Whether the caller worked with an open unit of work that its own thread committed afterwards.
         */
        boolean ownsAnOpenUnitOfWork() {
            return started && !committed && thread == committedOn.get();
        }
    }

    /**
     * Workflow context of the test workflow.
     */
    static class TestContext extends AbstractWorkflowContext {

        TestContext(Map<String, @Nullable Object> payload,
                    String workflowId,
                    ProcessingContext processingContext,
                    WorkflowConfiguration<?> workflowConfiguration) {
            super(workflowId, payload, processingContext, workflowConfiguration);
        }
    }
}

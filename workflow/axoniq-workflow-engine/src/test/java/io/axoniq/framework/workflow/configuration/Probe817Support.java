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
import io.axoniq.framework.workflow.dsl.api.ExecuteStepDefinition;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.dsl.api.retry.RetryPolicy;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.api.manager.WorkflowManager;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowStore;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.UnableToClaimTokenException;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventstreaming.EventCriteria;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

/**
 * Wiring shared by the PR 817 probes: a {@link WorkflowConfigurer} node with an in-memory event store. Uses nothing the
 * workflow index added, so the probes that extend it directly also compile on the base of the PR. A subclass adds the
 * index through {@link #configure(WorkflowConfigurer)}.
 */
abstract class Probe817Support {

    static final String MODULE = "probe";
    static final int SEGMENT_COUNT = 2;
    static final String WAIT_STEP = "awaitPaid";
    static final String CHARGE_STEP = "charge";

    final InMemoryEventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    final List<AxonConfiguration> configurations = new ArrayList<>();
    // How often the charge step ran per order: the side effect of a workflow.
    final Map<String, AtomicInteger> charges = new ConcurrentHashMap<>();
    // While set, no token is stored, the way a node behaves that dies before its next commit.
    final AtomicBoolean frozen = new AtomicBoolean();
    private final InMemoryTokenStore inMemoryTokenStore = new InMemoryTokenStore();
    boolean hibernation;
    // The checkpoint interval of the next node, in milliseconds; 0 keeps the default.
    long checkpointInterval;
    // How often a token was stored, and how often the frozen token store refused to.
    final AtomicInteger storedTokens = new AtomicInteger();
    final AtomicInteger refusedTokens = new AtomicInteger();
    // The store of the configuration started last, as a spy that counts what was sourced.
    @Nullable WorkflowStore workflowStore;

    @AfterEach
    void shutDown() {
        frozen.set(false);
        configurations.forEach(AxonConfiguration::shutdown);
    }

    /**
     * Applies the settings a subclass runs the probes with. Does nothing here.
     */
    void configure(WorkflowConfigurer configurer) {
    }

    /**
     * Returns the token store of a node. In memory here, and shared by the nodes of one test.
     */
    TokenStore tokenStore(Configuration configuration) {
        return inMemoryTokenStore;
    }

    /**
     * Customizes the processor of a workflow module. Does nothing here.
     */
    PooledStreamingEventProcessorConfiguration processor(PooledStreamingEventProcessorConfiguration configuration) {
        return configuration;
    }

    AxonConfiguration start() {
        return start(Map.of(MODULE, "start"));
    }

    /**
     * Starts a node with one workflow module per entry: the module name and the name of the event that starts it.
     */
    AxonConfiguration start(Map<String, String> modules) {
        var configurer = WorkflowConfigurer.create();
        configure(configurer);
        configurer.componentRegistry(cr -> {
            cr.registerComponent(EventStorageEngine.class, cfg -> guarded(storageEngine))
              .registerComponent(TokenStore.class, cfg -> freezable(tokenStore(cfg)))
              .registerDecorator(WorkflowStore.class, 0, (cfg, name, delegate) -> workflowStore = spy(delegate));
            modules.forEach((moduleName, startEvent) -> {
                var module = WorkflowModule.configure(moduleName, TestContext.class)
                                           .definition(d -> d
                                                   .declarative(c -> this::body)
                                                   .workflowName(moduleName)
                                                   .on(c -> EventConditions.fromQualifiedName(
                                                           new QualifiedName(startEvent)
                                                   ))
                                                   .notCustomized()
                                           )
                                           .processorConfiguration(pc -> processor(
                                                   pc.initialSegmentCount(SEGMENT_COUNT).tokenClaimInterval(500)
                                           ))
                                           .contextFactory(c -> TestContext::new);
                if (hibernation) {
                    module.withHibernation();
                }
                if (checkpointInterval > 0) {
                    module.checkpointInterval(checkpointInterval);
                }
                cr.registerModule(module);
            });
        });
        var configuration = configurer.build();
        configurations.add(configuration);
        configuration.start();
        return configuration;
    }

    /**
     * Charges the order, then waits for its {@code paid} event.
     */
    private void body(TestContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        ctx.awaitExecute(new ExecuteStepDefinition(
                new PrimitiveMetadata(CHARGE_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                Map.of(),
                (context, payload) -> {
                    charges.computeIfAbsent(orderId, id -> new AtomicInteger()).incrementAndGet();
                    return Map.of();
                },
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(1)),
                RetryPolicy.maxRetries(0)
        ));
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.fromQualifiedName(new QualifiedName("paid"),
                                                  Associations.associate(payloadProperty("orderId"), "=", orderId)),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
    }

    /**
     * Keeps a commit from failing on the stream callback of a node that stopped: the in-memory engine still calls the
     * coordinator of a stopped node, whose executor rejects the task. Not part of what is probed.
     */
    static EventStorageEngine guarded(EventStorageEngine delegate) {
        return (EventStorageEngine) Proxy.newProxyInstance(
                EventStorageEngine.class.getClassLoader(), new Class<?>[]{EventStorageEngine.class},
                (proxy, method, args) -> {
                    var result = invoke(delegate, method, args);
                    if (!method.getName().equals("stream")) {
                        return result;
                    }
                    return Proxy.newProxyInstance(
                            MessageStream.class.getClassLoader(), new Class<?>[]{MessageStream.class},
                            (streamProxy, streamMethod, streamArgs) -> {
                                if (!streamMethod.getName().equals("setCallback")) {
                                    return invoke(result, streamMethod, streamArgs);
                                }
                                var callback = (Runnable) streamArgs[0];
                                ((MessageStream<?>) result).setCallback(() -> {
                                    try {
                                        callback.run();
                                    } catch (RejectedExecutionException e) {
                                        // The coordinator of a stopped node.
                                    }
                                });
                                return null;
                            }
                    );
                }
        );
    }

    private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getCause();
        }
    }

    private TokenStore freezable(TokenStore delegate) {
        return (TokenStore) Proxy.newProxyInstance(
                TokenStore.class.getClassLoader(), new Class<?>[]{TokenStore.class}, (proxy, method, args) -> {
                    if (method.getName().equals("storeToken")) {
                        (frozen.get() ? refusedTokens : storedTokens).incrementAndGet();
                    }
                    if (frozen.get() && method.getName().equals("storeToken")) {
                        return CompletableFuture.failedFuture(
                                new UnableToClaimTokenException("The probe froze the token store.")
                        );
                    }
                    return invoke(delegate, method, args);
                }
        );
    }

    int charges(String orderId) {
        var count = charges.get(orderId);
        return count == null ? 0 : count.get();
    }

    long invocations(String methodName) {
        return mockingDetails(workflowStore).getInvocations()
                                            .stream()
                                            .filter(invocation -> invocation.getMethod().getName().equals(methodName))
                                            .count();
    }

    /**
     * Starts a workflow with the given start event and returns its id once its wait is durably started.
     */
    String startWaitingWorkflow(AxonConfiguration configuration, String startEvent, String orderId) {
        // The default workflow id is the identifier of the start event.
        var workflowId = publish(configuration, startEvent, orderId);
        awaitStepStatus(configuration, workflowId, WAIT_STEP, StepStatus.STARTED);
        return workflowId;
    }

    void awaitStepStatus(AxonConfiguration configuration, String workflowId, String step, StepStatus status) {
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).getStep(step).status() == status);
    }

    void awaitWorkflowStatus(AxonConfiguration configuration, String workflowId, WorkflowStatus status) {
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).workflowStatus() == status);
    }

    static String publish(AxonConfiguration configuration, String eventName, String orderId) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", orderId));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
        return event.identifier();
    }

    /**
     * Returns every event in the event store, in order, as {@code name workflowId workflowStatus stepName}.
     */
    List<String> storedEvents() {
        return storageEngine.source(SourcingCondition.conditionFor(EventCriteria.havingAnyTag()))
                            .reduce(new ArrayList<String>(), (events, entry) -> {
                                events.add(describe(entry.message()));
                                return events;
                            })
                            .orTimeout(5, TimeUnit.SECONDS)
                            .join();
    }

    private static String describe(EventMessage event) {
        var metadata = event.metadata();
        if (!MetadataUtils.hasWorkflowId().test(metadata)) {
            return event.type().name();
        }
        return event.type().name() + " wf=" + MetadataUtils.getWorkflowId(metadata)
                + " status=" + MetadataUtils.getWorkflowStatus(metadata).map(Enum::name).orElse("-")
                + " step=" + MetadataUtils.getStepName(metadata);
    }

    static boolean inMemory(Configuration configuration, String module, String workflowId) {
        return engine(configuration, module).workflowExecutions()
                                            .stream()
                                            .map(WorkflowExecution::workflowId)
                                            .anyMatch(workflowId::equals);
    }

    static WorkflowEngine engine(Configuration configuration, String module) {
        return find(configuration, WorkflowEngine.class, module);
    }

    static WorkflowManager manager(Configuration configuration, String module) {
        return find(configuration, WorkflowManager.class, module);
    }

    static PooledStreamingEventProcessor processor(Configuration configuration, String module) {
        return findAll(configuration, EventProcessor.class, name -> true)
                .stream()
                .filter(PooledStreamingEventProcessor.class::isInstance)
                .map(PooledStreamingEventProcessor.class::cast)
                .filter(processor -> module.equals(processor.name()))
                .findFirst()
                .orElseThrow();
    }

    /**
     * Finds the component of the given type that the workflow module of the given name registered.
     */
    static <T> T find(Configuration configuration, Class<T> type, String module) {
        return findAll(configuration, type, name -> name.contains("[" + module + "]")).getFirst();
    }

    static <T> List<T> findAll(Configuration configuration, Class<T> type, Predicate<String> name) {
        var found = new ArrayList<T>();
        configuration.getComponents(type).forEach((componentName, component) -> {
            if (name.test(componentName)) {
                found.add(component);
            }
        });
        configuration.getModuleConfigurations().forEach(module -> found.addAll(findAll(module, type, name)));
        return found;
    }

    @SuppressWarnings("unchecked")
    static EventSourcedWorkflowState durableState(AxonConfiguration configuration, String workflowId) {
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

    static void report(String line) {
        System.out.println("PROBE817 " + line);
    }
}

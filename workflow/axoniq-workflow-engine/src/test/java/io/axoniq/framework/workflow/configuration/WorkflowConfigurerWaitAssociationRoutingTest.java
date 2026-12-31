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
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.WaitAssociation;
import io.axoniq.framework.workflow.runtime.execution.WorkflowStore;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.MessageHandlerInterceptor;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Tests, on a real configuration with an in-memory event store, that an event reaches the workflows waiting for it
 * through the wait associations, also after a restart, and that segments receiving no events still store their
 * progress.
 *
 * @author Stefan Dragisic
 */
class WorkflowConfigurerWaitAssociationRoutingTest {

    private static final String MODULE = "wait-association-routing";
    private static final String PROCESSOR = MODULE;
    private static final int SEGMENT_COUNT = 4;
    private static final String WAIT_STEP = "awaitPaid";
    private static final SimpleUnitOfWorkFactory UNIT_OF_WORK_FACTORY =
            new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE);

    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final InMemoryEventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    private final List<AxonConfiguration> configurations = new ArrayList<>();

    @AfterEach
    void tearDown() {
        configurations.forEach(AxonConfiguration::shutdown);
    }

    /**
     * Waits for a {@code paid} event of the order the workflow was started for.
     */
    private static void awaitPaymentOfOwnOrder(TestContext ctx) {
        var orderId = String.valueOf(ctx.workflowPayload().get("orderId"));
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.fromQualifiedName(new QualifiedName("paid"),
                                                  Associations.associate(payloadProperty("orderId"), "=", orderId)),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
    }

    @Test
    void aPaidEventWakesOnlyTheWorkflowOfItsOrder() {
        // given
        var configuration = start(Duration.ofSeconds(5));
        var firstOrder = startWaitingWorkflow(configuration, "order-1");
        var secondOrder = startWaitingWorkflow(configuration, "order-2");

        // when
        publish(configuration, "paid", "order-1");

        // then
        await().atMost(5, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, firstOrder).workflowStatus() == WorkflowStatus.COMPLETED);
        await().during(Duration.ofMillis(500)).atMost(2, TimeUnit.SECONDS)
               .until(() -> durableState(configuration, secondOrder).workflowStatus() == WorkflowStatus.STARTED);
    }

    @Test
    void aPaidEventWakesEveryWorkflowWaitingForIt() {
        // given: two workflows of the same order, most likely on different segments
        var configuration = start(Duration.ofSeconds(5));
        var first = startWaitingWorkflow(configuration, "order-1");
        var second = startWaitingWorkflow(configuration, "order-1");

        // when
        publish(configuration, "paid", "order-1");

        // then
        await().atMost(5, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, first).workflowStatus() == WorkflowStatus.COMPLETED
                       && durableState(configuration, second).workflowStatus() == WorkflowStatus.COMPLETED);
    }

    @Test
    void aPaidEventWithAnUnreadablePayloadKeepsEverySegmentClaimed() {
        // given
        var configuration = start(Duration.ofSeconds(5));
        startWaitingWorkflow(configuration, "order-1");
        var processor = engineProcessor(configuration);

        // when: the open waits cannot read an order id from a payload that is not an object
        publishPayload(configuration, "paid", "not-an-object");

        // then: paid reaches every segment, and a segment whose handler throws on it is released
        await().during(Duration.ofSeconds(3))
               .atMost(4, TimeUnit.SECONDS)
               .until(() -> processor.processingStatus().size() == SEGMENT_COUNT);
    }

    @Test
    void aPaidEventScheduledBeforeTheOwningSegmentHandlesTheWaitStillWakesTheWorkflow() {
        // given: the segments hold back the wait STARTED events, as busy segments would. They also hold back the
        // workflow STARTED events until each workflow published one: a workflow runs its body only once its segment
        // handled its STARTED event, which must not queue behind a held wait of another workflow of that segment.
        var allStarted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var configuration = start(Duration.ofSeconds(5), (message, context, chain) -> {
            if (isWorkflowStarted(message)) {
                holdUntil(allStarted);
            } else if (isWaitStarted(message)) {
                holdUntil(release);
            }
            return chain.proceed(message, context);
        });
        var orderIds = IntStream.rangeClosed(1, 8).mapToObj(i -> "order-" + i).toList();
        // one append, so every segment handles its start events before any wait STARTED event
        var workflowIds = publishAll(configuration, "start", orderIds);
        await().atMost(5, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> workflowIds.stream()
                                       .allMatch(id -> durableState(configuration, id).workflowStatus()
                                               == WorkflowStatus.STARTED));
        allStarted.countDown();
        await().atMost(5, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> workflowIds.stream()
                                       .allMatch(id -> durableState(configuration, id).containsStep(WAIT_STEP)));

        // when: the paid events arrive before the owning segments handled the wait STARTED events
        publishAll(configuration, "paid", orderIds);
        // gives the processor time to schedule the paid events while the waits are held back
        await().pollDelay(Duration.ofMillis(500)).until(() -> true);
        release.countDown();

        // then
        await().atMost(5, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> workflowIds.stream()
                                       .allMatch(id -> durableState(configuration, id).workflowStatus()
                                               == WorkflowStatus.COMPLETED));
    }

    @Test
    void aWorkflowRestoredByANewClaimIsWokenThroughItsDurableWait() {
        // given
        var configuration = start(Duration.ofSeconds(5));
        var workflowId = startWaitingWorkflow(configuration, "order-1");
        var processor = engineProcessor(configuration);

        // when: every segment is released and claimed again, which restores the workflow and loads its open wait
        // from the event store, while the awaited event arrives
        IntStream.range(0, SEGMENT_COUNT)
                 .mapToObj(segment -> processor.releaseSegment(segment, 500, TimeUnit.MILLISECONDS))
                 .forEach(release -> release.orTimeout(5, TimeUnit.SECONDS).join());
        publish(configuration, "paid", "order-1");

        // then
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
    }

    @Test
    void theStoreLoadsTheOpenWaits() {
        // given
        var configuration = start(Duration.ofSeconds(5));
        var workflowId = startWaitingWorkflow(configuration, "order-1");

        // when
        var waits = configuration.getComponent(UnitOfWorkFactory.class)
                                 .create("load-waits")
                                 .executeWithResult(ctx -> configuration.getComponent(WorkflowStore.class)
                                                                        .loadWaitAssociations(ctx)
                                                                        .thenApply(loaded -> loaded.waitAssociations()))
                                 .orTimeout(5, TimeUnit.SECONDS)
                                 .join();

        // then
        assertThat(waits).extracting(WaitAssociation::workflowId, WaitAssociation::stepName)
                         .containsExactly(tuple(workflowId, WAIT_STEP));
        assertThat(waits.iterator().next().associations()).containsExactly("payload:orderId=order-1");
    }

    @Test
    void segmentsThatHandleNoEventStillStoreTheirProgress() {
        // given: workflows that finish right away, all owned by segment 0. A start event with a single candidate and
        // a workflow's own events reach only the owning segment, so segments 1 to 3 never handle an event and never
        // request a checkpoint. A short claim extension threshold paces their idle progress.
        var configuration = startCompletingWorkflows(Duration.ofMillis(200));
        var ownedBySegmentZero = IntStream.range(0, 10_000)
                                          .mapToObj(i -> "order-" + i)
                                          .filter(id -> new Segment(0, SEGMENT_COUNT - 1).matches(id))
                                          .iterator();
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(
                () -> IntStream.range(0, SEGMENT_COUNT)
                               .forEach(segment -> assertThat(storedToken(segment)).isNotNull())
        );
        publish(configuration, "start", ownedBySegmentZero.next());
        await().pollDelay(Duration.ofMillis(500)).until(() -> true);

        // when
        IntStream.range(0, 10).forEach(i -> publish(configuration, "start", ownedBySegmentZero.next()));
        var latest = storageEngine.latestToken().orTimeout(5, TimeUnit.SECONDS).join();

        // then: the other segments store a position covering those events anyway, since they only skipped them. The
        // stream keeps moving meanwhile, as it does in production: a segment stores idle progress on the first skipped
        // event after its claim extension threshold.
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            publish(configuration, "start", ownedBySegmentZero.next());
            for (int segment = 1; segment < SEGMENT_COUNT; segment++) {
                var stored = storedToken(segment);
                assertThat(stored).as("stored token of segment %d", segment).isNotNull();
                assertThat(stored.covers(latest)).as("stored token of segment %d covers the events", segment)
                                                 .isTrue();
            }
        });
    }

    /**
     * Starts a module whose workflows finish right away, with the workflow id taken from the event's {@code orderId}.
     */
    private AxonConfiguration startCompletingWorkflows(Duration claimExtensionThreshold) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> ctx -> {
                                           })
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .customized((c, customization) -> customization.workflowIdProvider(
                                                   event -> String.valueOf(event.payloadAs(Map.class).get("orderId"))
                                           ))
                                   )
                                   .processorConfiguration(pc -> pc.initialSegmentCount(SEGMENT_COUNT)
                                                                   .claimExtensionThreshold(
                                                                           claimExtensionThreshold.toMillis()
                                                                   ))
                                   .contextFactory(c -> TestContext::new);
        var configurer = WorkflowConfigurer.create();
        configure(configurer);
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
        var configuration = configurer.build();
        configurations.add(configuration);
        configuration.start();
        return configuration;
    }

    private AxonConfiguration start(Duration claimExtensionThreshold) {
        return start(claimExtensionThreshold, null);
    }

    private AxonConfiguration start(Duration claimExtensionThreshold,
                                    @Nullable MessageHandlerInterceptor<EventMessage> interceptor) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> WorkflowConfigurerWaitAssociationRoutingTest
                                                   ::awaitPaymentOfOwnOrder)
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized()
                                   )
                                   .processorConfiguration(pc -> {
                                       var processor = pc.initialSegmentCount(SEGMENT_COUNT)
                                                         .claimExtensionThreshold(claimExtensionThreshold.toMillis());
                                       return interceptor == null ? processor : processor.withInterceptor(interceptor);
                                   })
                                   .contextFactory(c -> TestContext::new);
        var configurer = WorkflowConfigurer.create();
        configure(configurer);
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
     * Starts a workflow for the given order and returns its id once its wait is durably started.
     */
    /**
     * Applies the settings a subclass runs these tests with. Does nothing here.
     *
     * @param configurer the configurer of the configuration that is about to be built
     */
    void configure(WorkflowConfigurer configurer) {
    }

    private String startWaitingWorkflow(AxonConfiguration configuration, String orderId) {
        // The default workflow id is the identifier of the start event.
        var workflowId = publish(configuration, "start", orderId);
        await().atMost(5, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).containsStep(WAIT_STEP)
                       && durableState(configuration, workflowId).getStep(WAIT_STEP).status() == StepStatus.STARTED);
        return workflowId;
    }

    private static String publish(AxonConfiguration configuration, String eventName, String orderId) {
        return publishPayload(configuration, eventName, Map.of("orderId", orderId));
    }

    private static String publishPayload(AxonConfiguration configuration, String eventName, Object payload) {
        var event = new GenericEventMessage(new MessageType(eventName), payload);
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
     * Publishes an event of the given name for each order in one append, and returns the event identifiers.
     */
    private static List<String> publishAll(AxonConfiguration configuration, String eventName, List<String> orderIds) {
        List<EventMessage> events = orderIds.stream()
                                            .<EventMessage>map(orderId -> new GenericEventMessage(
                                                    new MessageType(eventName), Map.of("orderId", orderId)
                                            ))
                                            .toList();
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, events)
                                                            .thenApply(ignored -> events))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
        return events.stream().map(EventMessage::identifier).toList();
    }

    private static void holdUntil(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean isWorkflowStarted(EventMessage event) {
        return WorkflowStatus.STARTED.name().equals(event.metadata().get(MetadataUtils.METADATA_KEY_WORKFLOW_STATUS));
    }

    private static boolean isWaitStarted(EventMessage event) {
        return WAIT_STEP.equals(event.metadata().get(MetadataUtils.METADATA_KEY_STEP_NAME))
                && StepStatus.STARTED.name().equals(event.metadata().get(MetadataUtils.METADATA_KEY_TYPE));
    }

    /**
     * Finds the workflow engine's processor, registered in a nested module of the workflow module.
     */
    private static PooledStreamingEventProcessor engineProcessor(Configuration configuration) {
        return findProcessor(configuration).orElseThrow();
    }

    private static Optional<PooledStreamingEventProcessor> findProcessor(Configuration configuration) {
        return configuration.getComponents(EventProcessor.class)
                            .values()
                            .stream()
                            .filter(processor -> processor instanceof PooledStreamingEventProcessor)
                            .map(PooledStreamingEventProcessor.class::cast)
                            .filter(processor -> PROCESSOR.equals(processor.name()))
                            .findFirst()
                            .or(() -> configuration.getModuleConfigurations()
                                                   .stream()
                                                   .map(WorkflowConfigurerWaitAssociationRoutingTest::findProcessor)
                                                   .flatMap(Optional::stream)
                                                   .findFirst());
    }

    @Nullable
    private TrackingToken storedToken(int segment) {
        return UNIT_OF_WORK_FACTORY.create()
                                   .executeWithResult(ctx -> tokenStore.fetchToken(PROCESSOR, segment, ctx))
                                   .orTimeout(5, TimeUnit.SECONDS)
                                   .join();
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
}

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
import io.axoniq.framework.workflow.dsl.api.PublishStepDefinition;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.association.Associations;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.modelling.repository.Repository;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static io.axoniq.framework.workflow.runtime.association.MetadataPropertyValueRetriever.metadataProperty;
import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Tests, on a real configuration with an in-memory event store, that a waiting workflow receives every event its wait
 * accepts: association kinds, events published by another workflow, and waits that live through segment splits,
 * merges and moves between nodes. Runs unchanged against a build without a wait index, so both can be compared.
 *
 * @author Mateusz Nowak
 */
class WorkflowConfigurerWaitDeliveryParityTest {

    private static final String MODULE = "wait-delivery-parity";
    private static final String WAIT_STEP = "awaitPaid";
    private static final QualifiedName PAID = new QualifiedName("paid");
    private static final int SEGMENT_COUNT = 4;

    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final InMemoryEventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    private final List<AxonConfiguration> nodes = new ArrayList<>();

    @AfterEach
    void tearDown() {
        nodes.forEach(AxonConfiguration::shutdown);
    }

    /**
     * Waits for {@code paid}, matched in the way the start event's {@code mode} names, or publishes {@code paid} for
     * its order when the mode is {@code payer}.
     */
    private static void body(TestContext ctx) {
        var payload = ctx.workflowPayload();
        var orderId = String.valueOf(payload.get("orderId"));
        var mode = String.valueOf(payload.getOrDefault("mode", "payload"));
        if ("payer".equals(mode)) {
            ctx.awaitPublish(new PublishStepDefinition(
                    "publishPaid", new GenericEventMessage(new MessageType("paid"), Map.of("orderId", orderId))
            ));
            return;
        }
        EventCondition condition = switch (mode) {
            case "metadata" -> EventConditions.fromQualifiedName(
                    PAID, Associations.associate(metadataProperty("orderId"), "=", orderId)
            );
            case "both" -> EventConditions.fromQualifiedName(
                    PAID, Associations.associate(payloadProperty("orderId"), "=", orderId)
                                      .and(metadataProperty("channel"), "=", "web")
            );
            case "name" -> EventConditions.fromQualifiedName(PAID);
            default -> EventConditions.fromQualifiedName(
                    PAID, Associations.associate(payloadProperty("orderId"), "=", orderId)
            );
        };
        ctx.awaitEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                condition,
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5))
        ));
    }

    @Nested
    class AssociationKinds {

        @Test
        void aMetadataAssociationWakesTheWorkflow() {
            // given
            var node = startNode();
            var workflowId = startWaiting(node, "order-1", "metadata");

            // when
            publish(node, "paid", Map.of("other", "x"), Map.of("orderId", "order-1"));

            // then
            awaitCompleted(node, workflowId);
        }

        @Test
        void aPayloadAndAMetadataAssociationTogetherWakeTheWorkflow() {
            // given
            var node = startNode();
            var workflowId = startWaiting(node, "order-1", "both");

            // when
            publish(node, "paid", Map.of("orderId", "order-1"), Map.of("channel", "web"));

            // then
            awaitCompleted(node, workflowId);
        }

        @Test
        void aWaitWithoutAssociationsWakesOnTheEventNameAlone() {
            // given
            var node = startNode();
            var workflowId = startWaiting(node, "order-1", "name");

            // when
            publish(node, "paid", Map.of("orderId", "something-else"), Map.of());

            // then
            awaitCompleted(node, workflowId);
        }

        @Test
        void anEventWithAnUnreadablePayloadKeepsEverySegmentClaimed() {
            // given
            var node = startNode();
            startWaiting(node, "order-1", "payload");
            var processor = processorOf(node);

            // when: a paid event whose payload is not an object
            publish(node, "paid", "not-an-object", Map.of());

            // then: a handler that throws for this event releases every segment, since paid reaches them all
            await().during(Duration.ofSeconds(3))
                   .atMost(4, TimeUnit.SECONDS)
                   .until(() -> processor.processingStatus().size() == SEGMENT_COUNT);
        }
    }

    @Test
    void probeWhatAnUnreadablePayloadDoesToTheProcessor() {
        var node = startNode();
        var workflowId = startWaiting(node, "order-1", "payload");
        var processor = processorOf(node);
        publish(node, "paid", "not-an-object", Map.of());
        for (int i = 0; i < 40; i++) {
            await().pollDelay(Duration.ofMillis(500)).until(() -> true);
            var status = processor.processingStatus();
            System.out.println("PROBE t=" + (i + 1) * 500 + "ms segments=" + status.keySet() + " errors="
                                       + status.values().stream().filter(s -> s.isErrorState()).count()
                                       + " workflow=" + durableState(node, workflowId).workflowStatus());
        }
        publish(node, "paid", Map.of("orderId", "order-1"), Map.of());
        var started = System.nanoTime();
        awaitCompleted(node, workflowId);
        System.out.println("PROBE woken " + (System.nanoTime() - started) / 1_000_000 + " ms after the good event");
    }

    @Test
    void probeWhichWaitersGetAnEventWithAnUnreadablePayload() {
        // given: one workflow waits on the payload's orderId, another on the event name alone
        var node = startNode();
        var payloadWaiter = startWaiting(node, "order-1", "payload");
        var nameWaiter = startWaiting(node, "order-1", "name");
        var processor = processorOf(node);

        // when: one paid event whose payload is not an object
        publish(node, "paid", "not-an-object", Map.of());
        var badEventPosition = storageEngine.latestToken().join();
        var fewestClaimed = watchFewestClaimedSegments(processor, Duration.ofSeconds(8));

        // then
        System.out.println("PROBE waiters: fewest claimed segments in 8 s=" + fewestClaimed
                                   + " payloadWaiter=" + durableState(node, payloadWaiter).workflowStatus()
                                   + " nameWaiter=" + durableState(node, nameWaiter).workflowStatus()
                                   + " storedTokensCoverTheBadEvent=" + storedTokensCover(badEventPosition)
                                   + " (bad event at " + badEventPosition + ")");
    }

    @Test
    void probeWhetherAnEventWithAnUnreadablePayloadStartsAWorkflow() {
        // given: a second definition starts from every paid event, its id taken from the event identifier
        var node = startNode(true);
        startWaiting(node, "order-1", "payload");
        var processor = processorOf(node);

        // when: one paid event whose payload is not an object
        var badEventId = publish(node, "paid", "not-an-object", Map.of());
        var badEventPosition = storageEngine.latestToken().join();
        var fewestClaimed = watchFewestClaimedSegments(processor, Duration.ofSeconds(8));

        // then
        String starterStatus;
        try {
            starterStatus = String.valueOf(durableState(node, "starter-" + badEventId).workflowStatus());
        } catch (RuntimeException e) {
            starterStatus = "not started (no events for its id)";
        }
        System.out.println("PROBE starter: fewest claimed segments in 8 s=" + fewestClaimed
                                   + " starterStatus=" + starterStatus
                                   + " storedTokensCoverTheBadEvent=" + storedTokensCover(badEventPosition)
                                   + " (bad event at " + badEventPosition + ")");
    }

    record PaidRecord(String orderId) {

    }

    static final class PaidWithPrivateFieldsOnly {

        private final String orderId;

        PaidWithPrivateFieldsOnly(String orderId) {
            this.orderId = orderId;
        }
    }

    record PaidWithInstant(String orderId, java.time.Instant paidAt) {

    }

    record PaidWithOptional(String orderId, Optional<String> note) {

    }

    static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments> payloadShapes() {
        var shapes = new java.util.LinkedHashMap<String, Object>();
        shapes.put("record with orderId", new PaidRecord("order-1"));
        shapes.put("class with private fields and no getters", new PaidWithPrivateFieldsOnly("order-1"));
        shapes.put("record with an Instant", new PaidWithInstant("order-1", java.time.Instant.parse("2026-12-01T10:00:00Z")));
        shapes.put("record with an Optional", new PaidWithOptional("order-1", Optional.of("note")));
        shapes.put("number", 42);
        shapes.put("list", List.of("order-1"));
        shapes.put("map without orderId", Map.of("other", "x"));
        shapes.put("string", "not-an-object");
        return shapes.entrySet().stream().flatMap(shape -> java.util.stream.Stream.of(
                org.junit.jupiter.params.provider.Arguments.of(shape.getKey(), shape.getValue(), false),
                org.junit.jupiter.params.provider.Arguments.of(shape.getKey(), shape.getValue(), true)
        ));
    }

    /**
     * Publishes one paid event of the given payload shape to a workflow waiting on {@code payload:orderId=order-1}, as
     * the in-memory store hands it over (no converter) and as a persistent store hands it over (with the
     * configuration's {@code EventConverter}), and prints what happens to the segments and the waiter.
     */
    @org.junit.jupiter.params.ParameterizedTest(name = "{0}, with converter: {2}")
    @org.junit.jupiter.params.provider.MethodSource("payloadShapes")
    void probeWhichPayloadShapesStallTheSegments(String shape, Object payload, boolean withConverter) {
        // given
        var node = startNode();
        var waiter = startWaiting(node, "order-1", "payload");
        var processor = processorOf(node);
        var eventConverter = node.getComponent(org.axonframework.messaging.eventhandling.conversion.EventConverter.class);
        var converterChain = eventConverter.getClass().getSimpleName();
        if (eventConverter instanceof org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter delegating) {
            var messageConverter = delegating.delegate();
            converterChain += " > " + messageConverter.getClass().getSimpleName();
            if (messageConverter instanceof org.axonframework.messaging.core.conversion.DelegatingMessageConverter inner) {
                converterChain += " > " + inner.delegate().getClass().getSimpleName();
            }
        }
        var event = new GenericEventMessage(new MessageType("paid"), payload, Metadata.emptyInstance());
        if (withConverter) {
            event = event.withConverter(eventConverter);
        }
        String readsAsMap;
        try {
            readsAsMap = "ok " + event.payloadAs(Map.class);
        } catch (RuntimeException e) {
            readsAsMap = e.getClass().getSimpleName() + ": " + e.getMessage();
        }

        // when
        var published = event;
        node.getComponent(UnitOfWorkFactory.class)
            .create("publish-paid")
            .executeWithResult(ctx -> node.getComponent(EventStore.class).publish(ctx, published))
            .orTimeout(5, TimeUnit.SECONDS)
            .join();
        var fewestClaimed = watchFewestClaimedSegments(processor, Duration.ofSeconds(4));

        // then
        System.out.println("PROBE shape=[" + shape + "] converter="
                                   + (withConverter ? converterChain : "none")
                                   + " fewestClaimed=" + fewestClaimed
                                   + " waiter=" + durableState(node, waiter).workflowStatus()
                                   + " readsAsMap=" + readsAsMap.substring(0, Math.min(140, readsAsMap.length()))
                                                                .replace('\n', ' '));
    }

    private static int watchFewestClaimedSegments(PooledStreamingEventProcessor processor, Duration duration) {
        var fewest = new java.util.concurrent.atomic.AtomicInteger(Integer.MAX_VALUE);
        var end = System.nanoTime() + duration.toNanos();
        await().pollInterval(Duration.ofMillis(100))
               .atMost(duration.plusSeconds(2))
               .until(() -> {
                   fewest.accumulateAndGet(processor.processingStatus().size(), Math::min);
                   return System.nanoTime() >= end;
               });
        return fewest.get();
    }

    private String storedTokensCover(org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken position) {
        var result = new ArrayList<String>();
        for (int segment = 0; segment < SEGMENT_COUNT; segment++) {
            int id = segment;
            var stored = new org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory(
                    org.axonframework.messaging.core.EmptyApplicationContext.INSTANCE
            ).create().executeWithResult(ctx -> tokenStore.fetchToken(MODULE, id, ctx)).join();
            result.add(segment + ":" + (stored != null && stored.covers(position)));
        }
        return String.join(",", result);
    }

    @Test
    void anEventPublishedByAnotherWorkflowWakesTheWaitingWorkflow() {
        // given
        var node = startNode();
        var waiter = startWaiting(node, "order-1", "payload");

        // when
        var payer = publish(node, "start", Map.of("orderId", "order-1", "mode", "payer"), Map.of());

        // then
        awaitCompleted(node, payer);
        awaitCompleted(node, waiter);
    }

    @RepeatedTest(10)
    void waitsSurviveSplittingAndMergingEverySegment() {
        // given
        var node = startNode();
        var processor = processorOf(node);
        var orderIds = IntStream.rangeClosed(1, 16).mapToObj(i -> "order-" + i).toList();
        var workflowIds = new HashMap<String, String>();
        orderIds.forEach(orderId -> workflowIds.put(orderId, startWaiting(node, orderId, "payload")));

        // when: split every segment, wake half, merge back, wake the rest, each event right after the change
        IntStream.range(0, SEGMENT_COUNT)
                 .forEach(segment -> assertThat(processor.splitSegment(segment).orTimeout(10, TimeUnit.SECONDS)
                                                         .join()).as("split %d", segment).isTrue());
        orderIds.subList(0, 8).forEach(orderId -> publish(node, "paid", Map.of("orderId", orderId), Map.of()));
        IntStream.range(0, SEGMENT_COUNT)
                 .forEach(segment -> assertThat(processor.mergeSegment(segment).orTimeout(10, TimeUnit.SECONDS)
                                                         .join()).as("merge %d", segment).isTrue());
        orderIds.subList(8, 16).forEach(orderId -> publish(node, "paid", Map.of("orderId", orderId), Map.of()));

        // then
        try {
            await().atMost(20, TimeUnit.SECONDS).ignoreExceptions().until(() -> workflowIds.values().stream()
                    .allMatch(id -> durableState(node, id).workflowStatus() == WorkflowStatus.COMPLETED));
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            // reported below
        }
        var notWoken = workflowIds.entrySet().stream()
                .filter(entry -> durableState(node, entry.getValue()).workflowStatus() != WorkflowStatus.COMPLETED)
                .map(entry -> entry.getKey() + "/" + entry.getValue() + " wait="
                        + durableState(node, entry.getValue()).getStep(WAIT_STEP).status()
                        + " seg4=" + (entry.getValue().hashCode() & 3) + " seg8=" + (entry.getValue().hashCode() & 7))
                .toList();
        System.out.println("PROBE split-merge woken " + (16 - notWoken.size()) + " of 16; not woken: " + notWoken);
        assertThat(notWoken).isEmpty();
    }

    @Test
    void waitsSurviveMovingBetweenTwoNodes() {
        // given
        var first = startNode();
        var second = startNode();
        var rounds = Integer.getInteger("probe.rounds", 10);
        var woken = 0;

        for (int round = 0; round < rounds; round++) {
            var orderId = "order-" + round;
            var workflowId = startWaiting(first, orderId, "payload");

            // when: every segment is released on both nodes, so they are claimed again by either, and the awaited
            // event is appended while that happens
            var releases = new ArrayList<java.util.concurrent.CompletableFuture<Void>>();
            for (var node : List.of(first, second)) {
                var processor = processorOf(node);
                processor.processingStatus().keySet().forEach(
                        segment -> releases.add(processor.releaseSegment(segment, 200, TimeUnit.MILLISECONDS))
                );
            }
            publish(first, "paid", Map.of("orderId", orderId), Map.of());
            releases.forEach(release -> release.orTimeout(10, TimeUnit.SECONDS).join());

            // then
            try {
                await().atMost(10, TimeUnit.SECONDS)
                       .ignoreExceptions()
                       .until(() -> durableState(first, workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
                woken++;
            } catch (org.awaitility.core.ConditionTimeoutException e) {
                System.out.println("PROBE round " + round + ": workflow " + workflowId + " not woken");
            }
        }
        System.out.println("PROBE waitsSurviveMovingBetweenTwoNodes: woken " + woken + " of " + rounds);
        assertThat(woken).isEqualTo(rounds);
    }

    @Test
    void anAwaitedEventThatStartsExactlyOneOtherWorkflowWakesEveryWaiter() {
        // given: a second definition starts from the awaited paid event, so paid has exactly one start candidate
        var node = startNode(true);
        var orderIds = IntStream.rangeClosed(1, 8).mapToObj(i -> "order-" + i).toList();
        var waiters = orderIds.stream().map(orderId -> startWaiting(node, orderId, "payload")).toList();

        // when
        orderIds.forEach(orderId -> publish(node, "paid", Map.of("orderId", orderId), Map.of()));

        // then
        try {
            await().atMost(10, TimeUnit.SECONDS)
                   .ignoreExceptions()
                   .until(() -> waiters.stream().allMatch(
                           id -> durableState(node, id).workflowStatus() == WorkflowStatus.COMPLETED));
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            // reported below
        }
        var woken = waiters.stream()
                           .filter(id -> durableState(node, id).workflowStatus() == WorkflowStatus.COMPLETED)
                           .count();
        System.out.println("PROBE start-candidate waiters woken " + woken + " of " + waiters.size());
        assertThat(woken).isEqualTo(waiters.size());
    }

    @Test
    void probeHowManyEventsAClaimOfEverySegmentSources() {
        // given: workflows that waited once and finished
        var counting = new CountingStorageEngine(storageEngine);
        var node = startNode(false, counting);
        var workflowCount = Integer.getInteger("probe.workflows", 100);
        var workflowIds = new ArrayList<String>();
        for (int i = 0; i < workflowCount; i++) {
            workflowIds.add(publish(node, "start", Map.of("orderId", "order-" + i, "mode", "payload"), Map.of()));
        }
        await().atMost(60, TimeUnit.SECONDS).ignoreExceptions().until(() -> workflowIds.stream().allMatch(
                id -> durableState(node, id).containsStep(WAIT_STEP)));
        IntStream.range(0, workflowCount)
                 .forEach(i -> publish(node, "paid", Map.of("orderId", "order-" + i), Map.of()));
        await().atMost(60, TimeUnit.SECONDS).ignoreExceptions().until(() -> workflowIds.stream().allMatch(
                id -> durableState(node, id).workflowStatus() == WorkflowStatus.COMPLETED));
        var stored = storageEngine.latestToken().join();

        // when: every segment is released and claimed again
        var processor = processorOf(node);
        await().pollDelay(Duration.ofMillis(500)).until(() -> true);
        counting.sourced.set(0);
        IntStream.range(0, SEGMENT_COUNT)
                 .mapToObj(segment -> processor.releaseSegment(segment, 200, TimeUnit.MILLISECONDS))
                 .forEach(release -> release.orTimeout(10, TimeUnit.SECONDS).join());
        await().atMost(20, TimeUnit.SECONDS).until(() -> processor.processingStatus().size() == SEGMENT_COUNT);
        await().pollDelay(Duration.ofSeconds(2)).until(() -> true);

        // then
        System.out.println("PROBE claim of " + SEGMENT_COUNT + " segments after " + workflowCount
                                   + " finished workflows (store head " + stored + ") sourced "
                                   + counting.sourced.get() + " events");
    }

    /**
     * Counts the events sourced through the wrapped storage engine; streaming is not counted.
     */
    private static final class CountingStorageEngine implements EventStorageEngine {

        private final EventStorageEngine delegate;
        private final java.util.concurrent.atomic.AtomicLong sourced = new java.util.concurrent.atomic.AtomicLong();

        private CountingStorageEngine(EventStorageEngine delegate) {
            this.delegate = delegate;
        }

        @Override
        public java.util.concurrent.CompletableFuture<AppendTransaction<?>> appendEvents(
                org.axonframework.eventsourcing.eventstore.AppendCondition condition,
                @Nullable ProcessingContext context,
                List<org.axonframework.eventsourcing.eventstore.TaggedEventMessage<?>> events) {
            return delegate.appendEvents(condition, context, events);
        }

        @Override
        public org.axonframework.messaging.core.MessageStream<org.axonframework.messaging.eventhandling.EventMessage> source(
                org.axonframework.eventsourcing.eventstore.SourcingCondition condition,
                @Nullable ProcessingContext context) {
            return delegate.source(condition, context).onNext(entry -> sourced.incrementAndGet());
        }

        @Override
        public org.axonframework.messaging.core.MessageStream<org.axonframework.messaging.eventhandling.EventMessage> stream(
                org.axonframework.messaging.eventstreaming.StreamingCondition condition) {
            return delegate.stream(condition);
        }

        @Override
        public java.util.concurrent.CompletableFuture<org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken> firstToken() {
            return delegate.firstToken();
        }

        @Override
        public java.util.concurrent.CompletableFuture<org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken> latestToken() {
            return delegate.latestToken();
        }

        @Override
        public java.util.concurrent.CompletableFuture<org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken> tokenAt(
                java.time.Instant at) {
            return delegate.tokenAt(at);
        }

        @Override
        public void describeTo(org.axonframework.common.infra.ComponentDescriptor descriptor) {
            delegate.describeTo(descriptor);
        }
    }

    private AxonConfiguration startNode() {
        return startNode(false);
    }

    private AxonConfiguration startNode(boolean paidStartsAnotherWorkflow) {
        return startNode(paidStartsAnotherWorkflow, storageEngine);
    }

    private AxonConfiguration startNode(boolean paidStartsAnotherWorkflow, EventStorageEngine engine) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> WorkflowConfigurerWaitDeliveryParityTest::body)
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized()
                                   )
                                   .processorConfiguration(pc -> pc.initialSegmentCount(SEGMENT_COUNT)
                                                                   .claimExtensionThreshold(1000))
                                   .contextFactory(c -> TestContext::new);
        if (paidStartsAnotherWorkflow) {
            module.definition(d -> d.declarative(c -> ctx -> {
                                    })
                                    .workflowName("paid-starter")
                                    .on(c -> EventConditions.fromQualifiedName(PAID))
                                    .customized((c, customization) -> customization.workflowIdProvider(
                                            event -> "starter-" + event.identifier()
                                    )));
        }
        return register(module, engine);
    }

    private AxonConfiguration register(WorkflowModule<TestContext> module, EventStorageEngine engine) {
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> engine)
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
        var configuration = configurer.build();
        nodes.add(configuration);
        configuration.start();
        return configuration;
    }

    private String startWaiting(AxonConfiguration node, String orderId, String mode) {
        var workflowId = publish(node, "start", Map.of("orderId", orderId, "mode", mode), Map.of());
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(node, workflowId).containsStep(WAIT_STEP)
                       && durableState(node, workflowId).getStep(WAIT_STEP).status() == StepStatus.STARTED);
        return workflowId;
    }

    private static String publish(AxonConfiguration node, String name, Object payload, Map<String, String> metadata) {
        var event = new GenericEventMessage(new MessageType(name), payload, Metadata.from(metadata));
        node.getComponent(UnitOfWorkFactory.class)
            .create("publish-" + name)
            .executeWithResult(ctx -> node.getComponent(EventStore.class).publish(ctx, event)
                                          .thenApply(ignored -> event))
            .orTimeout(5, TimeUnit.SECONDS)
            .join();
        return event.identifier();
    }

    private static void awaitCompleted(AxonConfiguration node, String workflowId) {
        await().atMost(10, TimeUnit.SECONDS)
               .ignoreExceptions()
               .until(() -> durableState(node, workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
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
                                                   .map(WorkflowConfigurerWaitDeliveryParityTest::findProcessor)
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
}

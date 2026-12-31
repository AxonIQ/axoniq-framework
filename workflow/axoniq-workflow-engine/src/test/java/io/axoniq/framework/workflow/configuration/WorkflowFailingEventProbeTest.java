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
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.EventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.junit.jupiter.api.*;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiPredicate;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Probe for PR 896: what happens to the events behind one the engine fails on every time? Here the start condition of the
 * workflow throws for "order-0".
 */
class WorkflowFailingEventProbeTest {

    private static final String MODULE = "failing-event-probe";

    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final Set<String> started = ConcurrentHashMap.newKeySet();
    private final AtomicInteger deliveries = new AtomicInteger();
    private AxonConfiguration node;

    @AfterEach
    void tearDown() {
        node.shutdown();
    }

    @Test
    void workflowsBehindAnEventThatAlwaysFailsStart() {
        // given
        node = build(1);
        node.start();
        var processor = processorIn(node);
        await().atMost(10, TimeUnit.SECONDS).until(() -> !processor.processingStatus().isEmpty());

        // when
        publishStarts(2);

        // then
        try {
            awaitStarted(IntStream.range(1, 2));
        } finally {
            System.out.println("PROBE deliveries of order-0: " + deliveries.get() + ", started: " + started);
        }
    }

    private EventCondition failingForOrder0() {
        return new EventCondition() {
            @Override
            public BiPredicate<EventMessage, ProcessingContext> predicate() {
                return (event, context) -> {
                    if (event.payload() instanceof Map<?, ?> payload && "order-0".equals(payload.get("orderId"))) {
                        deliveries.incrementAndGet();
                        throw new IllegalStateException("The start condition cannot read this order.");
                    }
                    return true;
                };
            }

            @Override
            public QualifiedName qualifiedName() {
                return new QualifiedName("start");
            }
        };
    }

    private AxonConfiguration build(int segments) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> ctx -> started.add(
                                                   String.valueOf(ctx.workflowPayload().get("orderId"))))
                                           .workflowName(MODULE)
                                           .on(c -> failingForOrder0())
                                           .notCustomized())
                                   .processorConfiguration(pc -> pc.initialSegmentCount(segments)
                                                                   .tokenClaimInterval(500))
                                   .contextFactory(c -> TestContext::new);
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> new InMemoryEventStorageEngine())
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
        return configurer.build();
    }

    private void publishStarts(int count) {
        for (int i = 0; i < count; i++) {
            var event = new GenericEventMessage(new MessageType("start"), Map.of("orderId", "order-" + i));
            node.getComponent(UnitOfWorkFactory.class)
                .create("publish-" + i)
                .executeWithResult(ctx -> node.getComponent(EventStore.class).publish(ctx, event))
                .orTimeout(5, TimeUnit.SECONDS)
                .join();
        }
    }

    private void awaitStarted(IntStream orders) {
        var expected = orders.mapToObj(i -> "order-" + i).toList();
        await().atMost(20, TimeUnit.SECONDS).untilAsserted(() -> {
            var missing = expected.stream().filter(order -> !started.contains(order)).toList();
            assertThat(missing).as("%d of %d workflows never started", missing.size(), expected.size()).isEmpty();
        });
    }

    private static PooledStreamingEventProcessor processorIn(Configuration configuration) {
        return processorsIn(configuration).findFirst().orElseThrow();
    }

    private static Stream<PooledStreamingEventProcessor> processorsIn(Configuration configuration) {
        return Stream.concat(
                configuration.getComponents(EventProcessor.class).values().stream()
                             .filter(PooledStreamingEventProcessor.class::isInstance)
                             .map(PooledStreamingEventProcessor.class::cast),
                configuration.getModuleConfigurations().stream()
                             .flatMap(WorkflowFailingEventProbeTest::processorsIn)
        );
    }
}

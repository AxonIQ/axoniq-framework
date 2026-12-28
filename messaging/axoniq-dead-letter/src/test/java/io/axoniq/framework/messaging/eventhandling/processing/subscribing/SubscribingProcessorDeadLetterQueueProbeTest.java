/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.eventhandling.processing.subscribing;

import io.axoniq.framework.messaging.deadletter.InMemorySequencedDeadLetterQueue;
import io.axoniq.framework.messaging.eventhandling.deadletter.DeadLetterQueueConfiguration;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.eventhandling.EventHandlingComponent;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventhandling.SimpleEventHandlingComponent;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorModule;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.ReplayToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessorModule;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Probes of the dead letter queue on a subscribing processor, through the configuration API.
 */
class SubscribingProcessorDeadLetterQueueProbeTest {

    private final List<String> handled = new CopyOnWriteArrayList<>();
    private final SimpleEventBus eventBus = new SimpleEventBus();
    private InMemorySequencedDeadLetterQueue<EventMessage> queue = InMemorySequencedDeadLetterQueue.defaultQueue();
    private AxonConfiguration configuration;

    @AfterEach
    void tearDown() {
        configuration.shutdown();
    }

    /** What an application that edits nothing sees after the upgrade. Green on main, red on the pull request. */
    @Test
    void sharedDefaultsLeaveTheFailureVisibleToThePublisher() {
        // given
        start(EventProcessorModule.subscribing("orders")
                                  .eventHandlingComponents(c -> c.declarative("orders", cfg -> perPayload()))
                                  .customized((cfg, c) -> c.eventSource(eventBus)), true);

        // when / then
        assertThatThrownBy(() -> publish("bad-1")).hasMessageContaining("Failing on bad-1");
    }

    /** One failing order, 20 healthy ones, no sequencing policy on the component. Red: 0 of 20 are handled. */
    @Test
    void componentWithoutSequencingPolicyKeepsHandlingOtherEvents() {
        // given
        class Orders {

            @EventHandler
            void on(String event) {
                if (event.startsWith("bad")) {
                    throw new IllegalStateException("Failing on " + event);
                }
                handled.add(event);
            }
        }
        start(EventProcessorModule.subscribing("orders")
                                  .eventHandlingComponents(c -> c.autodetected("orders", cfg -> new Orders()))
                                  .customized((cfg, c) -> c.eventSource(eventBus)
                                                           .extend(DeadLetterQueueConfiguration.class, this::enabled)),
              false);

        // when
        publish("bad-1");
        IntStream.range(0, 20).forEach(i -> publish("ok-" + i));

        // then
        assertThat(handled).hasSize(20);
    }

    /** A full queue without a stream: the healthy event of the parked sequence fails its publisher. Red. */
    @Test
    void fullQueueLeavesThePublisherOfHealthyEventsAlone() {
        // given
        queue = InMemorySequencedDeadLetterQueue.<EventMessage>builder().maxSequenceSize(1).build();
        SimpleEventHandlingComponent oneSequence = component((event, context) -> Optional.of("one"));
        start(EventProcessorModule.subscribing("orders")
                                  .eventHandlingComponents(c -> c.declarative("orders", cfg -> oneSequence))
                                  .customized((cfg, c) -> c.eventSource(eventBus)
                                                           .extend(DeadLetterQueueConfiguration.class, this::enabled)),
              false);

        // when
        publish("bad-1");

        // then
        publish("ok-1");
    }

    /**
     * Replays event 5, 6 or 7 of a sequence with event 6 parked, with the token a persistent stream gives after a reset:
     * the token at reset is one ahead. Green: every decision is exact, also right at the reset point.
     */
    @ParameterizedTest
    @ValueSource(longs = {5, 6, 7})
    void replayDecisionIsExactAtTheResetPoint(long position) {
        // given
        SimpleEventHandlingComponent oneSequence = component((event, context) -> Optional.of("one"));
        start(EventProcessorModule.subscribing("orders")
                                  .eventHandlingComponents(c -> c.declarative("orders", cfg -> oneSequence))
                                  .customized((cfg, c) -> c.eventSource(eventBus)
                                                           .extend(DeadLetterQueueConfiguration.class, this::enabled)),
              false);
        EventHandlingComponent decorated = configuration.getModuleConfiguration("EventProcessor[orders]").orElseThrow()
                                                        .getComponent(EventHandlingComponent.class,
                                                                      "EventHandlingComponent[orders][orders]");
        EventMessage parked = EventTestUtils.asEventMessage("bad-6");
        handle(decorated, parked, new GlobalSequenceTrackingToken(6));

        // when
        EventMessage replayed = position == 6 ? parked : EventTestUtils.asEventMessage("ok-" + position);
        handle(decorated, replayed, ReplayToken.createReplayToken(new GlobalSequenceTrackingToken(position + 1),
                                                                  new GlobalSequenceTrackingToken(position)));

        // then
        assertThat(handled).isEqualTo(position == 5 ? List.of("ok-5") : List.of());
        assertThat(queue.size(null).orTimeout(5, TimeUnit.SECONDS).join()).isEqualTo(position == 7 ? 2 : 1);
    }

    private DeadLetterQueueConfiguration enabled() {
        return new DeadLetterQueueConfiguration().enabled().factory((name, cfg) -> queue);
    }

    private void start(SubscribingEventProcessorModule module, boolean sharedDefaults) {
        configuration = MessagingConfigurer
                .create()
                .eventProcessing(processing -> {
                    if (sharedDefaults) {
                        processing.defaults(d -> d.extend(DeadLetterQueueConfiguration.class, this::enabled));
                    }
                    processing.subscribing(subscribing -> subscribing.processor(module));
                })
                .build();
        configuration.start();
    }

    private SimpleEventHandlingComponent perPayload() {
        return component((event, context) -> Optional.of(event.payload()));
    }

    private SimpleEventHandlingComponent component(
            org.axonframework.messaging.core.sequencing.SequencingPolicy<EventMessage> policy
    ) {
        SimpleEventHandlingComponent component = SimpleEventHandlingComponent.create("orders", policy);
        component.subscribe(new QualifiedName(String.class), (event, context) -> {
            String payload = (String) event.payload();
            if (payload.startsWith("bad")) {
                return MessageStream.failed(new IllegalStateException("Failing on " + payload));
            }
            handled.add(payload);
            return MessageStream.empty();
        });
        return component;
    }

    private void publish(String payload) {
        eventBus.publish(null, EventTestUtils.asEventMessage(payload)).orTimeout(10, TimeUnit.SECONDS).join();
    }

    private static void handle(EventHandlingComponent component, EventMessage event, TrackingToken token) {
        component.handle(event, new StubProcessingContext().withResource(TrackingToken.RESOURCE_KEY, token))
                 .asCompletableFuture().orTimeout(5, TimeUnit.SECONDS).join();
    }
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */


package io.axoniq.framework.messaging.eventhandling.processing.subscribing;

import io.axoniq.framework.messaging.deadletter.InMemorySequencedDeadLetterQueue;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterProcessor;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterQueue;
import io.axoniq.framework.messaging.eventhandling.deadletter.CachingSequencedDeadLetterQueue;
import io.axoniq.framework.messaging.eventhandling.deadletter.DeadLetterQueueConfiguration;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.eventhandling.EventHandlingComponent;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventhandling.SimpleEventHandlingComponent;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorModule;
import org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessorModule;
import org.junit.jupiter.api.*;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test class validating dead letter queue configuration, decoration and behavior within the
 * {@link SubscribingEventProcessorModule}.
 *1
 * @author Steven van Beelen
 */
class SubscribingEventProcessorModuleDeadLetterQueueTest {

    private static final String PROCESSOR_NAME = "testProcessor";
    private static final String COMPONENT_NAME = "component";
    private static final String COMPONENT_KEY =
            "EventHandlingComponent[" + PROCESSOR_NAME + "][" + COMPONENT_NAME + "]";
    private static final String DLQ_NAME = "DeadLetterQueue[" + COMPONENT_KEY + "]";
    private static final String MODULE_KEY = "EventProcessor[" + PROCESSOR_NAME + "]";

    private AxonConfiguration configuration;

    @AfterEach
    void tearDown() {
        if (configuration != null) {
            configuration.shutdown();
        }
    }

    @Nested
    class ComponentRegistration {

        @Test
        void wrapsEventHandlingComponentWithDeadLetterProcessorWhenDlqEnabled() {
            // given
            configuration = build(new SimpleEventBus(), noOpComponent(), new DeadLetterQueueConfiguration().enabled());

            // when
            Optional<EventHandlingComponent> registeredComponent =
                    module().getOptionalComponent(EventHandlingComponent.class, COMPONENT_KEY);

            // then
            assertThat(registeredComponent).isPresent();
            assertThat(registeredComponent.get()).isInstanceOf(SequencedDeadLetterProcessor.class);
        }

        @Test
        void resolvesSequencedDeadLetterProcessorViaFactoryWhenDlqEnabled() {
            // given
            configuration = build(new SimpleEventBus(), noOpComponent(), new DeadLetterQueueConfiguration().enabled());

            // when
            Optional<SequencedDeadLetterProcessor> dlp =
                    module().getOptionalComponent(SequencedDeadLetterProcessor.class, COMPONENT_KEY);

            // then
            assertThat(dlp).isPresent();
        }

        @Test
        void doesNotWrapEventHandlingComponentWhenDlqNotConfigured() {
            // given
            configuration = build(new SimpleEventBus(), noOpComponent(), null);

            // when
            Optional<EventHandlingComponent> registeredComponent =
                    module().getOptionalComponent(EventHandlingComponent.class, COMPONENT_KEY);
            Optional<SequencedDeadLetterProcessor> dlp =
                    module().getOptionalComponent(SequencedDeadLetterProcessor.class, COMPONENT_KEY);

            // then
            assertThat(registeredComponent).isPresent();
            assertThat(registeredComponent.get()).isNotInstanceOf(SequencedDeadLetterProcessor.class);
            assertThat(dlp).isEmpty();
        }

        @Test
        void doesNotWrapEventHandlingComponentWhenDlqDisabled() {
            // given
            configuration = build(new SimpleEventBus(), noOpComponent(), new DeadLetterQueueConfiguration().disabled());

            // when
            Optional<EventHandlingComponent> registeredComponent =
                    module().getOptionalComponent(EventHandlingComponent.class, COMPONENT_KEY);

            // then
            assertThat(registeredComponent).isPresent();
            assertThat(registeredComponent.get()).isNotInstanceOf(SequencedDeadLetterProcessor.class);
        }

        @Test
        void usesConfiguredQueueFactoryNamedAfterTheEventHandlingComponent() {
            // given
            List<String> requestedNames = new CopyOnWriteArrayList<>();
            DeadLetterQueueConfiguration dlqConfig =
                    new DeadLetterQueueConfiguration().enabled().factory((name, ignored) -> {
                        requestedNames.add(name);
                        return InMemorySequencedDeadLetterQueue.defaultQueue();
                    });
            configuration = build(new SimpleEventBus(), noOpComponent(), dlqConfig);

            // when
            module().getOptionalComponent(EventHandlingComponent.class, COMPONENT_KEY);

            // then
            assertThat(requestedNames).containsExactly(DLQ_NAME);
        }

        @Test
        void doesNotWrapQueueWithCacheEvenWhenCacheSizeIsConfigured() {
            // given
            DeadLetterQueueConfiguration dlqConfig = new DeadLetterQueueConfiguration().enabled().cacheMaxSize(10);
            configuration = build(new SimpleEventBus(), noOpComponent(), dlqConfig);

            // when
            Optional<SequencedDeadLetterQueue> dlq =
                    module().getOptionalComponent(SequencedDeadLetterQueue.class, DLQ_NAME);

            // then
            assertThat(dlq).isPresent();
            assertThat(dlq.get()).isNotInstanceOf(CachingSequencedDeadLetterQueue.class);
        }
    }

    @Nested
    class FailureHandling {

        @Test
        void enqueuesFailedEventsAndKeepsHandlingOtherEvents() {
            // given
            CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<String>();
            AtomicBoolean healthy = new AtomicBoolean(false);
            InMemorySequencedDeadLetterQueue<EventMessage> queue =
                    InMemorySequencedDeadLetterQueue.<EventMessage>defaultQueue();
            SimpleEventBus bus = new SimpleEventBus();
            configuration = build(bus, component(handled, healthy), enabledWith(queue));

            // when
            for (String payload : List.of("ok-1", "bad-1", "ok-2", "bad-2")) {
                bus.publish(null, EventTestUtils.asEventMessage(payload)).orTimeout(10, TimeUnit.SECONDS).join();
            }

            // then
            assertThat(handled).containsExactly("ok-1", "ok-2");
            assertThat(queue.size(null).orTimeout(10, TimeUnit.SECONDS).join()).isEqualTo(2L);
        }

        @Test
        void processesEnqueuedEventsOnceTheHandlerRecovers() {
            // given
            CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<String>();
            AtomicBoolean healthy = new AtomicBoolean(false);
            InMemorySequencedDeadLetterQueue<EventMessage> queue =
                    InMemorySequencedDeadLetterQueue.<EventMessage>defaultQueue();
            SimpleEventBus bus = new SimpleEventBus();
            configuration = build(bus, component(handled, healthy), enabledWith(queue));
            for (String payload : List.of("ok-1", "bad-1", "bad-2")) {
                bus.publish(null, EventTestUtils.asEventMessage(payload)).orTimeout(10, TimeUnit.SECONDS).join();
            }
            SequencedDeadLetterProcessor<EventMessage> dlp = deadLetterProcessor();

            // when
            healthy.set(true);
            boolean firstRetry = dlp.processAny().orTimeout(10, TimeUnit.SECONDS).join();
            boolean secondRetry = dlp.processAny().orTimeout(10, TimeUnit.SECONDS).join();

            // then
            assertThat(firstRetry).isTrue();
            assertThat(secondRetry).isTrue();
            assertThat(handled).containsExactlyInAnyOrder("ok-1", "bad-1", "bad-2");
            assertThat(queue.size(null).orTimeout(10, TimeUnit.SECONDS).join()).isZero();
        }

        @Test
        void enqueuesLaterEventsOfTheSameSequenceBehindTheFailedEvent() {
            // given
            CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<String>();
            AtomicBoolean healthy = new AtomicBoolean(false);
            InMemorySequencedDeadLetterQueue<EventMessage> queue =
                    InMemorySequencedDeadLetterQueue.<EventMessage>defaultQueue();
            SimpleEventBus bus = new SimpleEventBus();
            // the default sequencing policy places every event in a single sequence
            SimpleEventHandlingComponent component = SimpleEventHandlingComponent.create(COMPONENT_NAME);
            component.subscribe(new QualifiedName(String.class), (event, context) -> {
                String payload = (String) event.payload();
                if (payload.startsWith("bad") && !healthy.get()) {
                    return MessageStream.failed(new IllegalStateException("Failing on " + payload));
                }
                handled.add(payload);
                return MessageStream.empty();
            });
            configuration = build(bus, component, enabledWith(queue));

            // when
            for (String payload : List.of("bad-1", "ok-1")) {
                bus.publish(null, EventTestUtils.asEventMessage(payload)).orTimeout(10, TimeUnit.SECONDS).join();
            }

            // then
            assertThat(handled).isEmpty();
            assertThat(queue.size(null).orTimeout(10, TimeUnit.SECONDS).join()).isEqualTo(2L);
        }

        @Test
        void keepsFailedEventsEnqueuedWhenTheRetryFailsAgain() {
            // given
            CopyOnWriteArrayList<String> handled = new CopyOnWriteArrayList<String>();
            AtomicBoolean healthy = new AtomicBoolean(false);
            InMemorySequencedDeadLetterQueue<EventMessage> queue =
                    InMemorySequencedDeadLetterQueue.<EventMessage>defaultQueue();
            SimpleEventBus bus = new SimpleEventBus();
            configuration = build(bus, component(handled, healthy), enabledWith(queue));
            bus.publish(null, EventTestUtils.asEventMessage("bad-1")).orTimeout(10, TimeUnit.SECONDS).join();
            SequencedDeadLetterProcessor<EventMessage> dlp = deadLetterProcessor();

            // when
            dlp.processAny().orTimeout(10, TimeUnit.SECONDS).join();

            // then
            assertThat(handled).isEmpty();
            assertThat(queue.size(null).orTimeout(10, TimeUnit.SECONDS).join()).isEqualTo(1L);
        }
    }

    private DeadLetterQueueConfiguration enabledWith(SequencedDeadLetterQueue<EventMessage> queue) {
        return new DeadLetterQueueConfiguration().enabled().factory((name, ignored) -> queue);
    }

    @SuppressWarnings("unchecked")
    private SequencedDeadLetterProcessor<EventMessage> deadLetterProcessor() {
        return module().getComponent(SequencedDeadLetterProcessor.class, COMPONENT_KEY);
    }

    private org.axonframework.common.configuration.Configuration module() {
        return configuration.getModuleConfiguration(MODULE_KEY).orElseThrow();
    }

    private static SimpleEventHandlingComponent noOpComponent() {
        SimpleEventHandlingComponent component = SimpleEventHandlingComponent.create(COMPONENT_NAME);
        component.subscribe(new QualifiedName(String.class), (event, context) -> MessageStream.empty());
        return component;
    }

    /**
     * Every payload is its own sequence, so a failed event only blocks events carrying the very same payload.
     */
    private static SimpleEventHandlingComponent component(List<String> handled, AtomicBoolean healthy) {
        SimpleEventHandlingComponent component = SimpleEventHandlingComponent.create(
                COMPONENT_NAME, (event, context) -> Optional.of(event.payload())
        );
        component.subscribe(new QualifiedName(String.class), (event, context) -> {
            String payload = (String) event.payload();
            if (payload.startsWith("bad") && !healthy.get()) {
                return MessageStream.failed(new IllegalStateException("Failing on " + payload));
            }
            handled.add(payload);
            return MessageStream.empty();
        });
        return component;
    }

    private static AxonConfiguration build(SimpleEventBus eventBus,
                                           SimpleEventHandlingComponent component,
                                           DeadLetterQueueConfiguration dlqConfig) {
        SubscribingEventProcessorModule module = EventProcessorModule
                .subscribing(PROCESSOR_NAME)
                .eventHandlingComponents(components -> components.declarative(COMPONENT_NAME, cfg -> component))
                .customized((cfg, c) -> {
                    c.eventSource(eventBus);
                    return dlqConfig == null ? c : c.extend(DeadLetterQueueConfiguration.class, () -> dlqConfig);
                });
        MessagingConfigurer configurer = MessagingConfigurer.create();
        configurer.eventProcessing(ep -> ep.subscribing(sp -> sp.processor(module)));
        AxonConfiguration configuration = configurer.build();
        configuration.start();
        return configuration;
    }
}

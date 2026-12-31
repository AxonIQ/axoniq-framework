/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.axonserverconnector;

import io.axoniq.axonserver.connector.event.PersistentStreamProperties;
import io.axoniq.framework.axonserver.connector.event.PersistentStreamEventSourceFactory;
import io.axoniq.framework.axonserver.connector.event.PersistentStreamScheduledExecutorBuilder;
import io.axoniq.framework.axonserver.connector.event.PersistentStreamSequencingPolicy;
import io.axoniq.framework.integrationtests.testsuite.infrastructure.AxonServerTestInfrastructure;
import io.axoniq.framework.messaging.deadletter.DeadLetter;
import io.axoniq.framework.messaging.deadletter.InMemorySequencedDeadLetterQueue;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterProcessor;
import io.axoniq.framework.messaging.eventhandling.deadletter.DeadLetterQueueConfiguration;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.configuration.EventSourcingConfigurer;
import org.axonframework.integrationtests.testsuite.infrastructure.TestInfrastructure;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.SubscribableEventSource;
import org.axonframework.messaging.core.sequencing.SequencingPolicy;
import org.axonframework.messaging.core.sequencing.SequentialPolicy;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventHandlingComponent;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventHandlingComponent;
import org.axonframework.messaging.eventhandling.annotation.Event;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorModule;
import org.axonframework.messaging.eventhandling.gateway.EventAppender;
import org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessorModule;
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Integration test verifying the persistent stream integration with Axon Server, grouped in the following nested
 * classes:
 * <ul>
 *     <li>{@link EventDelivery} - events published to Axon Server reach the subscriber</li>
 *     <li>{@link AckTokenPersistence} - a restarted subscriber only receives events published after the restart</li>
 *     <li>{@link DeadLetterQueue} - failed events are enqueued, other events keep flowing, and enqueued events can be
 *     processed again once the handler recovers</li>
 * </ul>
 * <p>
 * Each test uses a unique stream name (UUID suffix) to prevent cross-test contamination when the shared Axon Server
 * container is reused across test runs in the same JVM.
 * <p>
 * Run with:
 * <pre>{@code
 * ./mvnw -Pintegration-test verify -pl integrationtests -Dit.test=PersistentStreamAxonServerIT
 * }</pre>
 *
 * @author Jakob Hatzl
 * @author Steven van Beelen
 */
class PersistentStreamAxonServerIT {

    private static final TestInfrastructure INFRASTRUCTURE = new AxonServerTestInfrastructure();

    private AxonConfiguration configuration;
    private String streamName;
    private CopyOnWriteArrayList<EventMessage> received = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setUp() {
        INFRASTRUCTURE.start();
        INFRASTRUCTURE.purgeData();
        streamName = "stream-" + UUID.randomUUID();
        received = new CopyOnWriteArrayList<>();
        configuration = buildConfiguration(PersistentStreamSequencingPolicy.SEQUENTIAL_POLICY,
                                           Collections.emptyList());
    }

    @AfterEach
    void tearDown() {
        if (configuration != null) {
            configuration.shutdown();
            configuration = null;
        }
        INFRASTRUCTURE.stop();
    }

    @Nested
    class EventDelivery {

        @Test
        void subscriberReceivesSinglePublishedEvent() {
            // when
            publishEvents(new StreamTestEvent("event-1"));

            // then
            await().atMost(15, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(received).hasSize(1));
        }

        @Test
        void subscriberReceivesMultiplePublishedEvents() {
            // when
            publishEvents(
                    new StreamTestEvent("event-1"),
                    new StreamTestEvent("event-2"),
                    new StreamTestEvent("event-3")
            );

            // then
            await().atMost(15, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(received).hasSize(3));
        }
    }

    @Nested
    class AckTokenPersistence {

        @Test
        void resubscribingWithSameStreamNameReceivesOnlyNewEvents() {
            // given
            String streamName = "restart-test-" + UUID.randomUUID();

            // Phase 1: subscribe and receive initial events with the first configuration
            publishEvents(new StreamTestEvent("initial-1"), new StreamTestEvent("initial-2"));
            await().atMost(15, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(received).hasSize(2));

            // when - shut down the entire configuration (simulates application restart) and clear received events
            configuration.shutdown();
            configuration = null;
            received.clear();

            // start a fresh second configuration (new connection, new beans)
            configuration = buildConfiguration(PersistentStreamSequencingPolicy.SEQUENTIAL_POLICY,
                                               Collections.emptyList());

            // publish two new events via the second configuration
            publishEvents(new StreamTestEvent("after-restart-1"), new StreamTestEvent("after-restart-2"));

            // then - only the two post-restart events arrive; initial events are not re-delivered
            await().atMost(15, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(received).hasSize(2));
        }
    }

    @Nested
    class SequencingPolicies {

        static Stream<Arguments> sequencingPolicies() {
            return Stream.of(
                    Arguments.of(PersistentStreamSequencingPolicy.SEQUENTIAL_POLICY, List.of()),
                    Arguments.of(PersistentStreamSequencingPolicy.SEQUENTIAL_PER_AGGREGATE_POLICY, List.of()),
                    Arguments.of(PersistentStreamSequencingPolicy.FULL_CONCURRENCY_POLICY, List.of()),
                    Arguments.of(PersistentStreamSequencingPolicy.METADATA_SEQUENCING_POLICY, List.of("tenant")),
                    // format, payload type pattern, property expression, fallback policy
                    Arguments.of(PersistentStreamSequencingPolicy.PROPERTY_SEQUENCING_POLICY,
                                 List.of("JSON", ".*", "$.id", PersistentStreamSequencingPolicy.SEQUENTIAL_POLICY))
            );
        }

        @ParameterizedTest
        @MethodSource("sequencingPolicies")
        void axonServerAcceptsSequencingPolicyConstant(String sequencingPolicy, List<String> parameters) {
            // given - a new stream, as Axon Server only applies the policy on creation and rejects unknown names
            configuration.shutdown();
            streamName = "policy-test-" + UUID.randomUUID();
            configuration = buildConfiguration(sequencingPolicy, parameters);

            // when
            publishEvents(new StreamTestEvent("event-1"), new StreamTestEvent("event-2"));

            // then
            await().atMost(15, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(received).hasSize(2));
        }
    }

    @Nested
    class DeadLetterQueue {

        private static final String DLQ_PROCESSOR_NAME = "persistent-stream-dlq-test-module";
        private static final String DLQ_COMPONENT_NAME = "persistent-stream-dlq-component";

        private CopyOnWriteArrayList<String> handled;
        private AtomicBoolean healthy;
        private InMemorySequencedDeadLetterQueue<EventMessage> deadLetterQueue;

        @BeforeEach
        void setUpDeadLetterQueue() {
            // replace the configuration of the outer setup, as these tests need a dead-letter queue
            configuration.shutdown();
            configuration = null;
            streamName = "dlq-stream-" + UUID.randomUUID();
            handled = new CopyOnWriteArrayList<>();
            healthy = new AtomicBoolean(false);
            deadLetterQueue = InMemorySequencedDeadLetterQueue.defaultQueue();
        }

        @Test
        void enqueuesFailedEventsAndKeepsHandlingOtherEvents() {
            // given
            configuration = buildDeadLetterQueueConfiguration(event -> event.id());

            // when
            publishEvents(new StreamTestEvent("ok-1"),
                          new StreamTestEvent("bad-1"),
                          new StreamTestEvent("ok-2"),
                          new StreamTestEvent("bad-2"));

            // then
            await().atMost(15, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(handled).containsExactlyInAnyOrder("ok-1", "ok-2"));
            await().atMost(15, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(enqueuedEventIds()).containsExactlyInAnyOrder("bad-1", "bad-2"));
            assertThat(deadLetters()).allSatisfy(letter -> assertThat(letter.cause())
                    .hasValueSatisfying(cause -> assertThat(cause.message())
                            .contains("Failing on " + eventIdOf(letter))));
        }

        @Test
        void enqueuesLaterEventsOfTheSameSequenceBehindTheFailedEvent() {
            // given
            configuration = buildDeadLetterQueueConfiguration(event -> "single-sequence");

            // when
            publishEvents(new StreamTestEvent("bad-1"), new StreamTestEvent("ok-1"));

            // then
            await().atMost(15, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(enqueuedEventIds()).containsExactlyInAnyOrder("bad-1", "ok-1"));
            assertThat(handled).isEmpty();
            // the failed event is first in the sequence, with the later event enqueued behind it
            assertThat(eventIdsOf(deadLetterSequence("single-sequence"))).containsExactly("bad-1", "ok-1");
        }

        @Test
        void processesEnqueuedEventsOnceTheHandlerRecovers() {
            // given
            configuration = buildDeadLetterQueueConfiguration(StreamTestEvent::id);
            publishEvents(new StreamTestEvent("ok-1"), new StreamTestEvent("bad-1"), new StreamTestEvent("bad-2"));
            await().atMost(15, TimeUnit.SECONDS)
                   .untilAsserted(() -> assertThat(enqueuedEventIds()).containsExactlyInAnyOrder("bad-1", "bad-2"));
            SequencedDeadLetterProcessor<EventMessage> processor = deadLetterProcessor();

            // when
            healthy.set(true);
            boolean firstRetry = processor.processAny().orTimeout(10, TimeUnit.SECONDS).join();
            boolean secondRetry = processor.processAny().orTimeout(10, TimeUnit.SECONDS).join();

            // then
            assertThat(firstRetry).isTrue();
            assertThat(secondRetry).isTrue();
            assertThat(handled).containsExactlyInAnyOrder("ok-1", "bad-1", "bad-2");
            assertThat(deadLetters()).isEmpty();
        }

        private List<DeadLetter<? extends EventMessage>> deadLetters() {
            List<DeadLetter<? extends EventMessage>> letters = new ArrayList<>();
            deadLetterQueue.deadLetters(null)
                           .orTimeout(10, TimeUnit.SECONDS)
                           .join()
                           .forEach(sequence -> sequence.forEach(letters::add));
            return letters;
        }

        private Iterable<DeadLetter<? extends EventMessage>> deadLetterSequence(Object sequenceIdentifier) {
            return deadLetterQueue.deadLetterSequence(sequenceIdentifier, null)
                                  .orTimeout(10, TimeUnit.SECONDS)
                                  .join();
        }

        private List<String> enqueuedEventIds() {
            return eventIdsOf(deadLetters());
        }

        private List<String> eventIdsOf(Iterable<DeadLetter<? extends EventMessage>> letters) {
            List<String> ids = new ArrayList<>();
            letters.forEach(letter -> ids.add(eventIdOf(letter)));
            return ids;
        }

        private String eventIdOf(DeadLetter<? extends EventMessage> letter) {
            return letter.message().payloadAs(StreamTestEvent.class).id();
        }

        @SuppressWarnings("unchecked")
        private SequencedDeadLetterProcessor<EventMessage> deadLetterProcessor() {
            return configuration.getModuleConfiguration("EventProcessor[" + DLQ_PROCESSOR_NAME + "]")
                                .orElseThrow()
                                .getComponent(SequencedDeadLetterProcessor.class,
                                              "EventHandlingComponent[" + DLQ_PROCESSOR_NAME + "]["
                                                      + DLQ_COMPONENT_NAME + "]");
        }

        /**
         * Builds a configuration with a subscribing processor on a persistent stream and a dead-letter queue. The
         * stream's sequencing policy is sequential, which is at least as strict as the policy of the component.
         *
         * @param sequenceOf resolves the sequence identifier of an event, as used by the dead-letter queue
         */
        private AxonConfiguration buildDeadLetterQueueConfiguration(Function<StreamTestEvent, Object> sequenceOf) {
            SubscribingEventProcessorModule module =
                    EventProcessorModule.subscribing(DLQ_PROCESSOR_NAME)
                                        .eventHandlingComponents(components -> components.declarative(
                                                DLQ_COMPONENT_NAME, cfg -> buildDeadLetterQueueComponent(sequenceOf)
                                        ))
                                        .customized((c, subscribing) -> subscribing
                                                .eventSource(buildPersistentStreamSource(
                                                        streamName,
                                                        PersistentStreamSequencingPolicy.SEQUENTIAL_POLICY,
                                                        Collections.emptyList(),
                                                        c
                                                ))
                                                .extend(DeadLetterQueueConfiguration.class,
                                                        () -> new DeadLetterQueueConfiguration()
                                                                .enabled()
                                                                .factory((name, ignored) -> deadLetterQueue)));
            return EventSourcingConfigurer.create()
                                          .componentRegistry(INFRASTRUCTURE::configureInfrastructure)
                                          .messaging(msg -> msg.eventProcessing(
                                                  ep -> ep.subscribing(subscribing -> subscribing.processor(module))
                                          ))
                                          .start();
        }

        private SimpleEventHandlingComponent buildDeadLetterQueueComponent(
                Function<StreamTestEvent, Object> sequenceOf
        ) {
            SequencingPolicy<EventMessage> policy =
                    (event, context) -> Optional.of(sequenceOf.apply(event.payloadAs(StreamTestEvent.class)));
            SimpleEventHandlingComponent component = SimpleEventHandlingComponent.create(DLQ_COMPONENT_NAME, policy);
            component.subscribe(new QualifiedName("test", "StreamTestEvent"), (event, context) -> {
                StreamTestEvent payload = event.payloadAs(StreamTestEvent.class);
                if (payload.id().startsWith("bad") && !healthy.get()) {
                    return MessageStream.failed(new IllegalStateException("Failing on " + payload.id()));
                }
                handled.add(payload.id());
                return MessageStream.empty();
            });
            return component;
        }
    }

    // ----- helpers -------------------------------------------------------
    private @NonNull AxonConfiguration buildConfiguration(String sequencingPolicy,
                                                          List<String> sequencingPolicyParameters) {
        var module = buildProcessorModule(sequencingPolicy, sequencingPolicyParameters);
        return EventSourcingConfigurer.create()
                                      .componentRegistry(INFRASTRUCTURE::configureInfrastructure)
                                      .messaging(msg -> msg.eventProcessing(
                                                         ep ->
                                                                 ep.subscribing(
                                                                         subscribing -> subscribing.processor(module))
                                                 )
                                      )
                                      .start();
    }

    private @NonNull SubscribingEventProcessorModule buildProcessorModule(String sequencingPolicy,
                                                                          List<String> sequencingPolicyParameters) {
        return EventProcessorModule.subscribing("persistent-stream-test-module")
                                   .eventHandlingComponents(components -> components.declarative(
                                           "persistent-streams-handling-component",
                                           cfg -> buildPersistentStreamsTestComponent()
                                   )).customized((c, subscribing) -> subscribing.eventSource(
                        buildPersistentStreamSource(streamName, sequencingPolicy, sequencingPolicyParameters, c)
                ));
    }

    /**
     * {@link SimpleEventHandlingComponent} to test persistent stream connection
     *
     * @return the {@link SimpleEventHandlingComponent}
     */
    private EventHandlingComponent buildPersistentStreamsTestComponent() {
        SimpleEventHandlingComponent handlingComponent =
                SimpleEventHandlingComponent.create("persistent-streams-test-handling", SequentialPolicy.INSTANCE);
        handlingComponent.subscribe(

                new QualifiedName("test", "StreamTestEvent"),
                (eventMsg, ctx) -> {
                    received.add(eventMsg);
                    return MessageStream.empty();
                }
        );
        return handlingComponent;
    }

    /**
     * Constructs a persistent stream event source for the given {@code streamName} using the same pattern as the
     * declarative configuration documented in the connector reference guide.
     *
     * @param streamName                 the unique persistent stream identifier in Axon Server
     * @param sequencingPolicy           the name of the sequencing policy Axon Server creates the stream with
     * @param sequencingPolicyParameters the parameters of the sequencing policy
     * @param c                          the running application configuration
     * @return a ready-to-subscribe {@link SubscribableEventSource}
     */
    private SubscribableEventSource buildPersistentStreamSource(String streamName,
                                                                String sequencingPolicy,
                                                                List<String> sequencingPolicyParameters,
                                                                Configuration c) {
        int segmentCount = 1;
        int batchSize = 100;

        PersistentStreamProperties properties = new PersistentStreamProperties(
                streamName,
                segmentCount,
                sequencingPolicy,
                sequencingPolicyParameters,
                // Properties are only considered when Axon Server creates the stream. Opening the stream does not wait
                // for that, so with HEAD the stream could start after the events a test publishes right after
                // startup, and miss them. TAIL loses nothing: the context is purged before every test and the
                // stream name is unique, so the stream only ever sees this test's events.
                "TAIL",
                null  // no server-side filter
        );

        return PersistentStreamEventSourceFactory.defaultFactory()
                                                 .build(streamName,
                                                        properties,
                                                        PersistentStreamScheduledExecutorBuilder.defaultFactory().build(
                                                                segmentCount,
                                                                streamName),
                                                        batchSize,
                                                        c);
    }

    /**
     * Publishes the given {@code events} to Axon Server via {@link EventAppender} inside a
     * {@link org.axonframework.messaging.core.unitofwork.UnitOfWork}. The call blocks until Axon Server acknowledges
     * the append (or times out after 10 seconds).
     *
     * @param events the event payloads to publish
     */
    private void publishEvents(Object... events) {
        UnitOfWorkFactory unitOfWorkFactory = configuration.getComponent(UnitOfWorkFactory.class);
        var uow = unitOfWorkFactory.create();
        uow.runOnInvocation(ctx -> EventAppender.forContext(ctx).append(events));
        uow.execute().orTimeout(10, TimeUnit.SECONDS).join();
    }

    /**
     * Simple event payload used in the persistent stream tests.
     *
     * @param id a human-readable event identifier
     */
    @Event(namespace = "test",
            name = "StreamTestEvent",
            version = "1.0.0")
    record StreamTestEvent(String id) {

    }
}

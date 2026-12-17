/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.publishing;

import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.common.KafkaAxoniqAddon;
import io.axoniq.framework.kafka.common.KafkaClientFactory;
import io.axoniq.license.entitlement.EntitlementManager;
import io.axoniq.license.entitlement.EntitlementMessageType;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.messaging.core.Context.ResourceKey;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventSink;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * An {@link EventSink} that publishes events to Kafka topics.
 * <p>
 * Events are published to the sink explicitly, typically from an event handler. The
 * {@link io.axoniq.framework.kafka.configuration.KafkaConnector} registers the sink as an {@link EventSink} component
 * under its name. Inject it into a handler method with
 * {@link org.axonframework.messaging.core.annotation.InjectComponent @InjectComponent}, which works with plain
 * configuration and in Spring alike (Spring ignores a {@code @Qualifier} on a handler parameter), and append to it
 * with a {@link KafkaEventAppender}:
 * <pre>{@code
 * @EventHandler
 * void on(OrderShipped event,
 *         @InjectComponent(name = "outbound") EventSink outbound,
 *         ProcessingContext context) {
 *     if (event.international()) {
 *         KafkaEventAppender.forContext(context, outbound)
 *                           .append(new ParcelDispatched(event.parcelId(), event.destinationCountry()));
 *     }
 * }
 * }</pre>
 * The appender resolves the type of each payload with the application's
 * {@link org.axonframework.messaging.core.MessageTypeResolver}, which honors the
 * {@link org.axonframework.messaging.eventhandling.annotation.Event @Event} annotation, and makes it explicit that the
 * events leave the application. A plain {@link org.axonframework.messaging.eventhandling.gateway.EventAppender} or a
 * {@link org.axonframework.messaging.eventhandling.gateway.DefaultEventGateway} over the sink publishes the same
 * events.
 * <p>
 * For every event, the sink resolves the topic (skipping the event when there is none) and the record key, and
 * encodes the event with the configured {@link KafkaEventCodec}. The {@link ConfirmationMode} decides how publishing
 * relates to the given {@link ProcessingContext}. Outside a processing context, the sink sends right away, and the
 * returned future completes when the chosen mode has confirmed the events. Within a processing context, the returned
 * future completes once the records are handed to Kafka, and the confirmation is part of committing the context. The
 * producer's {@code max.block.ms} setting bounds how long sending may block.
 * <p>
 * In the {@link ConfirmationMode#WAIT_FOR_ACK} and {@link ConfirmationMode#TRANSACTIONAL} modes, publishing in a
 * context that has started to commit is rejected with an {@link IllegalStateException} before anything is sent, and
 * failures to publish are reported as {@link KafkaPublicationException KafkaPublicationExceptions}. The
 * {@link ConfirmationMode#NONE} mode ignores the context, so it does not reject publishing in a committing context, and
 * it only logs failed sends. In every mode, publishing after {@link #shutdown()} is rejected with an
 * {@link IllegalStateException}.
 * <p>
 * From a pooled streaming processor's handler, {@link ConfirmationMode#WAIT_FOR_ACK} and
 * {@link ConfirmationMode#TRANSACTIONAL} deliver events at least once only when the processor's token store takes part
 * in the processing context's transaction, as the JPA and JDBC token stores do with a transaction manager. Otherwise, a
 * failed confirmation can lose that context's events.
 * <p>
 * The {@link io.axoniq.framework.kafka.configuration.KafkaConnector} registers each sink as an {@link EventSink}
 * component under the sink's name, separate from the application's own event sink. The registered component may be
 * decorated: depend on {@link EventSink}, not on {@code KafkaEventSink}. Call {@link #shutdown()} to close the sink's
 * producers when the application stops.
 * <p>
 * The sink creates its producers when it first needs them. In the {@link ConfirmationMode#TRANSACTIONAL} mode, the
 * first transactional publication therefore also waits for the producer to initialize its transactions with the
 * broker.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
public class KafkaEventSink implements EventSink {

    private static final Logger logger = LoggerFactory.getLogger(KafkaEventSink.class);
    /**
     * The longest time closing the producers takes, below the 30 seconds that Spring Boot gives a lifecycle phase by
     * default.
     */
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(29);

    private final KafkaEventSinkConfiguration configuration;
    private final Publisher<?> publisher;
    private final EntitlementManager entitlementManager;

    /**
     * Constructs a sink that publishes events as the given {@code configuration} describes, with producers created by
     * the given {@code clientFactory}.
     *
     * @param clientFactory the factory creating the producers of this sink
     * @param configuration the settings of this sink
     * @throws AxonConfigurationException if the configuration uses the {@link ConfirmationMode#TRANSACTIONAL} mode
     *                                    without a transactional identifier prefix
     */
    public KafkaEventSink(KafkaClientFactory clientFactory, KafkaEventSinkConfiguration configuration) {
        this(clientFactory, configuration, EntitlementManager.INSTANCE);
    }

    /**
     * Constructs a sink that claims published events against the given {@code entitlementManager}.
     *
     * @param clientFactory      the factory creating the producers of this sink
     * @param configuration      the settings of this sink
     * @param entitlementManager the entitlement manager published events are claimed against
     * @throws AxonConfigurationException if the configuration uses the {@link ConfirmationMode#TRANSACTIONAL} mode
     *                                    without a transactional identifier prefix
     */
    KafkaEventSink(KafkaClientFactory clientFactory,
                   KafkaEventSinkConfiguration configuration,
                   EntitlementManager entitlementManager) {
        Objects.requireNonNull(clientFactory, "The clientFactory must not be null.");
        this.configuration = Objects.requireNonNull(configuration, "The configuration must not be null.");
        this.entitlementManager = Objects.requireNonNull(entitlementManager,
                                                         "The entitlementManager must not be null.");
        if (configuration.confirmationMode() == ConfirmationMode.TRANSACTIONAL
                && configuration.transactionalIdPrefix() == null) {
            throw new AxonConfigurationException(
                    "The TRANSACTIONAL confirmation mode requires a transactional identifier prefix."
            );
        }
        if (configuration.confirmationMode() != ConfirmationMode.TRANSACTIONAL
                && configuration.transactionalIdPrefix() != null) {
            logger.warn("The transactional identifier prefix [{}] of the Kafka sink is not used: only the "
                                + "TRANSACTIONAL confirmation mode publishes in Kafka transactions, and the sink "
                                + "uses {}.",
                        configuration.transactionalIdPrefix(), configuration.confirmationMode());
        }
        this.publisher = new Publisher<>(clientFactory, configuration, configuration.codec());
        entitlementManager.registerAddon(KafkaAxoniqAddon.class);
    }

    /**
     * Publishes the given {@code events} to Kafka, as the configured {@link ConfirmationMode} describes.
     * <p>
     * The events are encoded, claimed against the entitlement and handed to a Kafka producer on the calling thread.
     * Only events that are sent are claimed: events that cannot be encoded, or whose publication is rejected, are not.
     * Handing a record to a producer may block that thread for up to the producer's {@code max.block.ms}, while the
     * producer fetches topic metadata or waits for room in its buffer, in every confirmation mode. In the
     * {@link ConfirmationMode#TRANSACTIONAL} mode, the calling thread also begins the processing context's Kafka
     * transaction. Outside a processing context, a configured
     * {@link KafkaEventSinkConfiguration#commitExecutor(java.util.concurrent.Executor) commit executor} runs the
     * transaction instead, so that the calling thread does not wait for Kafka.
     *
     * @param context the processing context the events are published in, or {@code null} to publish them right away
     * @param events  the events to publish
     * @return a future that completes when the events are published, as the confirmation mode describes
     */
    @Override
    public CompletableFuture<Void> publish(@Nullable ProcessingContext context,
                                           List<? extends EventMessage> events) {
        Objects.requireNonNull(events, "The events must not be null.");
        try {
            return publisher.publish(context, events);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Closes the producers of this sink. Events published afterward are rejected right away with an
     * {@link IllegalStateException}; the producers are closed asynchronously and in parallel, given at most 29
     * seconds together to send what they have buffered. A producer that is in use while the sink shuts down is
     * closed once the processing context that uses it ends.
     *
     * @return a future that completes when the producers are closed
     */
    public CompletableFuture<Void> shutdown() {
        publisher.rejectPublications();
        return CompletableFuture.runAsync(publisher::close, Thread.ofVirtual().name("KafkaEventSink-shutdown")::start);
    }

    @Override
    public void describeTo(ComponentDescriptor descriptor) {
        descriptor.describeProperty("codec", configuration.codec());
        descriptor.describeProperty("topicResolver", configuration.topicResolver());
        descriptor.describeProperty("recordKeyResolver", configuration.recordKeyResolver());
        descriptor.describeProperty("confirmationMode", configuration.confirmationMode());
        descriptor.describeProperty("ackTimeout", configuration.ackTimeout());
        descriptor.describeProperty("maxIdleProducers", configuration.maxIdleProducers());
    }

    /**
     * Does the actual publishing for one record value type, so that the sink itself needs no type parameter.
     */
    private class Publisher<V> {

        private final KafkaClientFactory clientFactory;
        private final KafkaEventCodec<V> codec;
        // Present in the TRANSACTIONAL confirmation mode only.
        private final @Nullable TransactionalPublisher<V> transactional;
        private final ResourceKey<PendingAcks> pendingAcksKey = ResourceKey.withLabel("kafkaEventSinkPendingAcks");
        private volatile @Nullable Producer<String, V> sharedProducer;
        private volatile boolean closed;

        private Publisher(KafkaClientFactory clientFactory,
                          KafkaEventSinkConfiguration configuration,
                          KafkaEventCodec<V> codec) {
            this.clientFactory = clientFactory;
            this.codec = codec;
            String prefix = configuration.transactionalIdPrefix();
            this.transactional = configuration.confirmationMode() == ConfirmationMode.TRANSACTIONAL && prefix != null
                    ? new TransactionalPublisher<>(clientFactory,
                                                   configuration.producerProperties(),
                                                   codec.valueSerde().serializer(),
                                                   prefix,
                                                   configuration.maxIdleProducers(),
                                                   configuration.commitExecutor())
                    : null;
        }

        private CompletableFuture<Void> publish(@Nullable ProcessingContext context,
                                                List<? extends EventMessage> events) {
            if (closed) {
                throw PublishingSupport.sinkShutDown();
            }
            List<RoutedEvent> routed = route(context, events);
            if (routed.isEmpty()) {
                return FutureUtils.emptyCompletedFuture();
            }
            List<ProducerRecord<String, V>> records = encode(context, routed);
            // Claimed on the publishing thread once the publication is accepted, before anything is sent, so that an
            // exceeded entitlement rejects the publication instead of reporting events that are already on their
            // way, and events that are rejected or cannot be encoded are not claimed.
            Runnable claim = () -> entitlementManager.claimMessage(
                    KafkaAxoniqAddon.IDENTIFIER, EntitlementMessageType.EVENT, records.size()
            );
            return switch (configuration.confirmationMode()) {
                case NONE -> publishWithoutConfirmation(records, claim);
                case WAIT_FOR_ACK -> publishAwaitingAcks(context, records, claim);
                case TRANSACTIONAL -> publishTransactionally(context, records, claim);
            };
        }

        private List<RoutedEvent> route(@Nullable ProcessingContext context, List<? extends EventMessage> events) {
            List<RoutedEvent> routed = new ArrayList<>(events.size());
            for (EventMessage event : events) {
                configuration.topicResolver().resolve(event, context)
                             .ifPresent(topic -> routed.add(new RoutedEvent(event, topic)));
            }
            return routed;
        }

        private List<ProducerRecord<String, V>> encode(@Nullable ProcessingContext context,
                                                       List<RoutedEvent> routed) {
            List<ProducerRecord<String, V>> records = new ArrayList<>(routed.size());
            for (RoutedEvent event : routed) {
                String key = configuration.recordKeyResolver().resolve(event.event(), context);
                records.add(codec.encode(event.event(), event.topic(), key, context));
            }
            return records;
        }

        private CompletableFuture<Void> publishWithoutConfirmation(List<ProducerRecord<String, V>> records,
                                                                   Runnable claim) {
            claim.run();
            Producer<String, V> producer = sharedProducer();
            for (ProducerRecord<String, V> record : records) {
                PublishingSupport.send(producer, record).whenComplete((result, error) -> {
                    if (error != null) {
                        logger.warn("Publishing an event to Kafka topic [{}] failed.", record.topic(), error);
                    }
                });
            }
            return FutureUtils.emptyCompletedFuture();
        }

        private CompletableFuture<Void> publishAwaitingAcks(@Nullable ProcessingContext context,
                                                            List<ProducerRecord<String, V>> records,
                                                            Runnable claim) {
            if (context == null) {
                claim.run();
                Producer<String, V> producer = sharedProducer();
                List<CompletableFuture<Void>> acks = records.stream()
                                                            .map(record -> PublishingSupport.send(producer, record))
                                                            .toList();
                return awaitAll(acks);
            }
            PendingAcks pending = context.computeResourceIfAbsent(pendingAcksKey, () -> {
                PendingAcks created = new PendingAcks();
                // Registered before anything is sent, so that a publish too late in the context sends nothing.
                PublishingSupport.onPrepareCommit(context, created::await);
                return created;
            });
            pending.sendAll(records, claim);
            return FutureUtils.emptyCompletedFuture();
        }

        private CompletableFuture<Void> awaitAll(List<CompletableFuture<Void>> acks) {
            long timeout = configuration.ackTimeout().toMillis();
            return CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new))
                                    .orTimeout(timeout, TimeUnit.MILLISECONDS)
                                    .handle((result, error) -> {
                                        if (error == null) {
                                            return FutureUtils.ignoreResult(result);
                                        }
                                        Throwable cause = FutureUtils.unwrap(error);
                                        if (cause instanceof KafkaPublicationException publicationException) {
                                            throw publicationException;
                                        }
                                        if (cause instanceof TimeoutException) {
                                            throw new KafkaPublicationException(
                                                    "Kafka did not acknowledge the published events within "
                                                            + configuration.ackTimeout() + ".", cause
                                            );
                                        }
                                        throw new KafkaPublicationException("Publishing events to Kafka failed.",
                                                                            cause);
                                    });
        }

        private CompletableFuture<Void> publishTransactionally(@Nullable ProcessingContext context,
                                                               List<ProducerRecord<String, V>> records,
                                                               Runnable claim) {
            // The constructor rejects the TRANSACTIONAL mode without a transactional identifier prefix.
            TransactionalPublisher<V> transactionalPublisher = Objects.requireNonNull(transactional);
            if (context == null) {
                claim.run();
                return transactionalPublisher.publishOutsideContext(records);
            }
            transactionalPublisher.send(context, records, claim);
            return FutureUtils.emptyCompletedFuture();
        }

        private Producer<String, V> sharedProducer() {
            if (closed) {
                throw PublishingSupport.sinkShutDown();
            }
            Producer<String, V> producer = sharedProducer;
            if (producer == null) {
                synchronized (this) {
                    if (closed) {
                        throw PublishingSupport.sinkShutDown();
                    }
                    producer = sharedProducer;
                    if (producer == null) {
                        try {
                            producer = clientFactory.createProducer(configuration.producerProperties(),
                                                                    new StringSerializer(),
                                                                    codec.valueSerde().serializer());
                        } catch (RuntimeException e) {
                            throw new KafkaPublicationException("Creating a Kafka producer failed.", e);
                        }
                        sharedProducer = producer;
                    }
                }
            }
            return producer;
        }

        /**
         * Rejects publications from now on, before the producers are closed.
         */
        private void rejectPublications() {
            closed = true;
            if (transactional != null) {
                transactional.rejectTransactions();
            }
        }

        private synchronized void close() {
            closed = true;
            Producer<String, V> producer = sharedProducer;
            sharedProducer = null;
            if (producer != null) {
                producer.close(CLOSE_TIMEOUT);
            }
            if (transactional != null) {
                transactional.close(CLOSE_TIMEOUT);
            }
        }

        /**
         * The acknowledgements a processing context waits for before it commits. Once the context starts waiting,
         * further sends are rejected rather than left unconfirmed.
         */
        private class PendingAcks {

            private final List<CompletableFuture<Void>> acks = new ArrayList<>();
            private boolean awaiting;

            private synchronized void sendAll(List<ProducerRecord<String, V>> records, Runnable claim) {
                if (awaiting) {
                    throw new IllegalStateException(
                            "Events can no longer be published to Kafka in this processing context: it is already "
                                    + "waiting for Kafka to acknowledge the events it published."
                    );
                }
                claim.run();
                Producer<String, V> producer = sharedProducer();
                for (ProducerRecord<String, V> record : records) {
                    acks.add(PublishingSupport.send(producer, record));
                }
            }

            private CompletableFuture<Void> await() {
                List<CompletableFuture<Void>> snapshot;
                synchronized (this) {
                    awaiting = true;
                    snapshot = List.copyOf(acks);
                }
                return awaitAll(snapshot);
            }
        }
    }

    /**
     * An event to publish, with the topic it is published to.
     */
    private record RoutedEvent(EventMessage event, String topic) {

    }
}

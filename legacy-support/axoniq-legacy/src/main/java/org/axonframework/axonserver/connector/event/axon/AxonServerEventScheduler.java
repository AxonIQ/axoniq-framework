/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.axonserver.connector.event.axon;

import com.google.protobuf.ByteString;
import io.axoniq.axonserver.connector.event.EventChannel;
import io.axoniq.axonserver.grpc.InstructionAck;
import io.axoniq.axonserver.grpc.SerializedObject;
import io.axoniq.axonserver.grpc.event.Event;
import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import io.axoniq.framework.axonserver.connector.shared.ExceptionConverter;
import io.axoniq.framework.axonserver.connector.shared.GrpcExceptionParser;
import io.axoniq.framework.axonserver.connector.shared.MetadataConverter;
import io.axoniq.framework.legacy.LegacySupportAxoniqAddon;
import io.axoniq.license.entitlement.EntitlementManager;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.ClockUtils;
import org.axonframework.common.IdentifierFactory;
import org.axonframework.common.lifecycle.Phase;
import org.axonframework.conversion.Converter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.eventhandling.scheduling.StoredEventConverter;
import org.axonframework.eventhandling.scheduling.java.SimpleScheduleToken;
import org.axonframework.messaging.conversion.StoredMessageConverter;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.axonframework.common.BuilderUtils.*;

/**
 * An {@link EventScheduler} implementation that schedules events in Axon Server, as Axon Framework 4's
 * {@code AxonServerEventScheduler} did.
 * <p>
 * Axon Server stores a scheduled event and appends it to the context's event store when it is due. The returned
 * {@link SimpleScheduleToken} holds Axon Server's token. Applications migrated from Axon Framework 4 can cancel and
 * reschedule the events that their Axon Framework 4 nodes scheduled with the tokens their Sagas hold.
 * <p>
 * When the event is due, Axon Server appends it to the event store as it was stored. The payload therefore needs to
 * be stored as Axon Framework 4's scheduler stored it: under its class name, without a revision, in Axon Framework 4's
 * payload layout, so that Axon Framework 4 nodes load it during a rolling upgrade. An Axon Framework 5 node reads it
 * like any stored Axon Framework 4 event. As in Axon Framework 4, a scheduled {@link EventMessage} only adds its
 * identifier and metadata, and its payload is stored like a plain one: the type of the message is not stored.
 * Metadata is stored as plain text. Axon Server sets the timestamp when the event fires.
 * <p>
 * Axon Server serves scheduled events for aggregate-based contexts, and for DCB contexts from Axon Server 2026.1.3
 * on, where it appends a fired event without tags. Older versions reject each call for a DCB context.
 * <p>
 * This scheduler accepts calls only between {@link #start()} and {@link #shutdownDispatching()}. The
 * {@link AxonServerEventSchedulerLifecycleConfigurationEnhancer} calls both in the
 * {@link Phase#OUTBOUND_EVENT_CONNECTORS} phase. With Spring Boot, the {@code axoniq-legacy} auto-configuration
 * registers it when Axon Server is used. Without Spring Boot, register it yourself:
 * <pre>{@code
 * MessagingConfigurer.create().componentRegistry(registry -> registry.registerComponent(
 *         EventScheduler.class,
 *         config -> AxonServerEventScheduler.builder()
 *                                           .connectionManager(config.getComponent(AxonServerConnectionManager.class))
 *                                           .converter(config.getComponent(EventConverter.class))
 *                                           .build()
 * ));
 * }</pre>
 *
 * @author Marc Gathier
 * @author Jakob Hatzl
 * @since 4.4
 */
public class AxonServerEventScheduler implements EventScheduler {

    private static final String SHUTDOWN_MESSAGE = "Cannot dispatch new events as this scheduler is being shutdown";

    private final long requestTimeoutMillis;
    private final StoredEventConverter payloadConverter;
    private final AxonServerConnectionManager connectionManager;
    private final @Nullable String context;

    private final AtomicBoolean started = new AtomicBoolean();

    /**
     * Instantiate a {@code AxonServerEventScheduler} based on the fields contained in the {@link Builder}.
     * <p>
     * Will assert that the {@link AxonServerConnectionManager} and the {@link Converter} are not {@code null}, and
     * will throw an {@link AxonConfigurationException} if either of them is {@code null}.
     *
     * @param builder the {@link Builder} used to instantiate a {@code AxonServerEventScheduler} instance
     */
    protected AxonServerEventScheduler(Builder builder) {
        builder.validate();
        this.requestTimeoutMillis = builder.requestTimeoutMillis;
        this.payloadConverter = new StoredEventConverter(builder.converter);
        this.connectionManager = builder.connectionManager;
        this.context = builder.defaultContext;
        EntitlementManager.INSTANCE.registerAddon(LegacySupportAxoniqAddon.class);
    }

    /**
     * Instantiate a Builder to be able to create a {@code AxonServerEventScheduler}.
     * <p>
     * The request timeout is defaulted to 15 seconds. Without a default context, the connection manager's default
     * context is used. The {@link AxonServerConnectionManager} and the {@link Converter} are <b>hard requirements</b>
     * and as such should be provided.
     *
     * @return a Builder to be able to create a {@code AxonServerEventScheduler}
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Allows this scheduler to dispatch to Axon Server. The configuration calls it in the
     * {@link Phase#OUTBOUND_EVENT_CONNECTORS} phase.
     */
    public void start() {
        started.set(true);
    }

    /**
     * Stops this scheduler from dispatching to Axon Server: each later call is rejected. The configuration calls it in
     * the {@link Phase#OUTBOUND_EVENT_CONNECTORS} phase, after the event processors stopped.
     * <p>
     * Unlike {@link #shutdown()}, which the configuration calls when the event processors stop and which does
     * nothing here, this lets a Saga cancel its scheduled events until its processor has stopped.
     */
    public void shutdownDispatching() {
        started.set(false);
    }

    /**
     * {@inheritDoc}
     *
     * @deprecated scheduling new events through an {@code EventScheduler} is supported only to keep Axon Framework 4
     *             code running while migrating. Schedule with a scheduler of choice that publishes through the
     *             {@link org.axonframework.messaging.eventhandling.gateway.EventGateway} instead
     */
    @Override
    @Deprecated(since = "5.5.0")
    public ScheduleToken schedule(Instant triggerDateTime, Object event) {
        Objects.requireNonNull(triggerDateTime, "The trigger date time may not be null.");
        Objects.requireNonNull(event, "The event may not be null.");
        assertStarted();
        String token = await(eventChannel().scheduleEvent(triggerDateTime, toEvent(event)));
        return new SimpleScheduleToken(token);
    }

    /**
     * {@inheritDoc}
     *
     * @deprecated scheduling new events through an {@code EventScheduler} is supported only to keep Axon Framework 4
     *             code running while migrating. Schedule with a scheduler of choice that publishes through the
     *             {@link org.axonframework.messaging.eventhandling.gateway.EventGateway} instead
     */
    @Override
    @Deprecated(since = "5.5.0")
    public ScheduleToken schedule(Duration triggerDuration, Object event) {
        Objects.requireNonNull(triggerDuration, "The trigger duration may not be null.");
        return schedule(ClockUtils.instant().plus(triggerDuration), event);
    }

    /**
     * {@inheritDoc}
     * <p>
     * Axon Server cancels the scheduled event of the given token, also when another client scheduled it. Cancelling an
     * event that already fired succeeds without effect.
     *
     * @throws IllegalArgumentException if the given {@code scheduleToken} is not a {@link SimpleScheduleToken}, or
     *                                  this scheduler is not started
     */
    @Override
    public void cancelSchedule(ScheduleToken scheduleToken) {
        assertStarted();
        String token = tokenIdOf(scheduleToken);
        InstructionAck ack = await(eventChannel().cancelSchedule(token));
        if (!ack.getSuccess()) {
            throw ExceptionConverter.convertToAxonException(ack.getError().getErrorCode(),
                                                            ack.getError(),
                                                            SerializedObject.getDefaultInstance(),
                                                            null);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * Axon Server cancels the scheduled event of the given token and schedules the given event in one call. Without
     * a token, it only schedules the event.
     *
     * @deprecated rescheduling events through an {@code EventScheduler} is supported only to keep Axon Framework 4
     *             code running while migrating. Cancel the event with {@link #cancelSchedule(ScheduleToken)} and
     *             schedule with a scheduler of choice that publishes through the
     *             {@link org.axonframework.messaging.eventhandling.gateway.EventGateway} instead
     */
    @Override
    @Deprecated(since = "5.5.0")
    public ScheduleToken reschedule(@Nullable ScheduleToken scheduleToken, Duration triggerDuration, Object event) {
        Objects.requireNonNull(triggerDuration, "The trigger duration may not be null.");
        Objects.requireNonNull(event, "The event may not be null.");
        assertStarted();
        String token = scheduleToken == null ? "" : tokenIdOf(scheduleToken);
        String updatedToken = await(eventChannel().reschedule(token,
                                                              ClockUtils.instant().plus(triggerDuration),
                                                              toEvent(event)));
        return new SimpleScheduleToken(updatedToken);
    }

    private void assertStarted() {
        if (!started.get()) {
            throw new IllegalArgumentException(SHUTDOWN_MESSAGE);
        }
    }

    private static String tokenIdOf(ScheduleToken scheduleToken) {
        if (!(scheduleToken instanceof SimpleScheduleToken simpleScheduleToken)) {
            throw new IllegalArgumentException("Invalid schedule token type. Must be SimpleScheduleToken.");
        }
        return simpleScheduleToken.getTokenId();
    }

    // Waits interruptibly, as in Axon Framework 4: an interrupted caller stops waiting and keeps its interrupt flag
    private <R> R await(CompletableFuture<R> result) {
        try {
            return result.get(requestTimeoutMillis, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw GrpcExceptionParser.parse(e);
        } catch (ExecutionException e) {
            throw GrpcExceptionParser.parse(e.getCause() != null ? e.getCause() : e);
        } catch (TimeoutException e) {
            throw GrpcExceptionParser.parse(e);
        }
    }

    private EventChannel eventChannel() {
        return context != null
                ? connectionManager.getConnection(context).eventChannel()
                : connectionManager.getConnection().eventChannel();
    }

    private Event toEvent(Object event) {
        if (event instanceof EventMessage message) {
            return toEvent(message.identifier(), message.payload(), message.metadata());
        }
        return toEvent(IdentifierFactory.getInstance().generateIdentifier(), event, Metadata.emptyInstance());
    }

    private Event toEvent(String identifier, @Nullable Object payload, Metadata metadata) {
        byte @Nullable [] data = payloadConverter.payloadToStored(payload, byte[].class);
        SerializedObject serializedPayload =
                SerializedObject.newBuilder()
                                .setType(StoredMessageConverter.typeNameOf(payload))
                                .setData(data == null ? ByteString.EMPTY : ByteString.copyFrom(data))
                                .build();
        return Event.newBuilder()
                    .setMessageIdentifier(identifier)
                    .setPayload(serializedPayload)
                    .putAllMetaData(MetadataConverter.convertMetadataMapToGrpc(metadata))
                    .build();
    }

    /**
     * Builder class to instantiate an {@link AxonServerEventScheduler}.
     * <p>
     * The request timeout is defaulted to 15 seconds. Without a default context, the connection manager's default
     * context is used. The {@link AxonServerConnectionManager} and the {@link Converter} are <b>hard requirements</b>
     * and as such should be provided.
     */
    public static class Builder {

        private long requestTimeoutMillis = 15_000;
        private @Nullable Converter converter;
        private @Nullable AxonServerConnectionManager connectionManager;
        private @Nullable String defaultContext;

        /**
         * Sets the time to wait at most for Axon Server to confirm a call. Defaults to 15 seconds.
         *
         * @param timeout the time to wait at most for a confirmation, strictly positive
         * @param unit    the unit in which the {@code timeout} is expressed
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder requestTimeout(long timeout, TimeUnit unit) {
            assertStrictPositive(timeout, "The request timeout must be strictly positive");
            assertNonNull(unit, "The TimeUnit may not be null");
            this.requestTimeoutMillis = unit.toMillis(timeout);
            return this;
        }

        /**
         * Sets the {@link Converter} that converts the payload of a scheduled event to {@code byte[]}. Use the
         * converter of the Axon Framework 4 event serializer, the configuration's
         * {@link org.axonframework.messaging.eventhandling.conversion.EventConverter}, so that Axon Framework 4 nodes
         * read the events.
         *
         * @param converter the converter of the payload of scheduled events
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder converter(Converter converter) {
            assertNonNull(converter, "The Converter may not be null");
            this.converter = converter;
            return this;
        }

        /**
         * Sets the {@link AxonServerConnectionManager} that connects this application to Axon Server.
         *
         * @param connectionManager the connection manager to Axon Server
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder connectionManager(AxonServerConnectionManager connectionManager) {
            assertNonNull(connectionManager, "The AxonServerConnectionManager may not be null");
            this.connectionManager = connectionManager;
            return this;
        }

        /**
         * Sets the context to schedule, cancel and reschedule events in. Defaults to the connection manager's default
         * context. Events that Axon Framework 4 scheduled are cancelled in the context they were scheduled in.
         *
         * @param defaultContext the context of the scheduled events
         * @return the current Builder instance, for fluent interfacing
         */
        public Builder defaultContext(String defaultContext) {
            assertNonEmpty(defaultContext, "The context may not be null or empty");
            this.defaultContext = defaultContext;
            return this;
        }

        /**
         * Initializes a {@link AxonServerEventScheduler} as specified through this Builder.
         *
         * @return a {@link AxonServerEventScheduler} as specified through this Builder
         */
        public AxonServerEventScheduler build() {
            return new AxonServerEventScheduler(this);
        }

        /**
         * Validates whether the fields contained in this Builder are set accordingly.
         *
         * @throws AxonConfigurationException if one field is asserted to be incorrect according to the Builder's
         *                                    specifications
         */
        protected void validate() throws AxonConfigurationException {
            assertNonNull(converter, "The Converter is a hard requirement and should be provided");
            assertNonNull(connectionManager,
                          "The AxonServerConnectionManager is a hard requirement and should be provided");
        }
    }
}

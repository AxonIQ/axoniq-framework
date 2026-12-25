/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.publishing;

import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.gateway.EventAppender;

import java.util.List;
import java.util.Objects;

/**
 * An {@link EventAppender} that appends events to a Kafka sink, making it explicit in handler code that the events
 * leave the application.
 * <p>
 * Events appended to the application's own event store are internal to the application. Events published to a Kafka
 * topic reach every application in the organization that consumes that topic, and form a contract with those
 * applications. Appending through a {@code KafkaEventAppender} rather than a plain {@link EventAppender} shows that
 * difference to whoever reads the handler. It is the recommended way to publish to Kafka from a handler, not a
 * requirement: {@link EventAppender#forContext(ProcessingContext, EventSink, MessageTypeResolver)} on the same sink
 * publishes the same events.
 * <p>
 * The {@link io.axoniq.framework.kafka.configuration.KafkaConnector} registers every sink as an {@link EventSink}
 * component under the sink's name. Inject that sink into a handler method with
 * {@link org.axonframework.messaging.core.annotation.InjectComponent @InjectComponent}, and append to it:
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
 * Payloads are wrapped in event messages whose type the {@link MessageTypeResolver} of the processing context
 * resolves, honoring the {@link org.axonframework.messaging.eventhandling.annotation.Event @Event} annotation. How
 * appending relates to the processing context, for example whether the context waits for Kafka to acknowledge the
 * events before it commits, depends on the sink's {@link ConfirmationMode}, as {@link KafkaEventSink} describes.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
public interface KafkaEventAppender extends EventAppender {

    /**
     * Creates an appender that appends events to the given Kafka {@code sink} as part of the given {@code context},
     * resolving the type of payloads with the {@link MessageTypeResolver} of that context.
     * <p>
     * The given {@code sink} is not checked to be a Kafka sink: the registered sink component may be decorated, for
     * example for tracing, and a decorated sink does not reveal what it decorates.
     *
     * @param context the processing context the events are appended in
     * @param sink    the Kafka sink the events are published to, typically injected by its name
     * @return an appender appending to the given {@code sink}
     */
    static KafkaEventAppender forContext(ProcessingContext context, EventSink sink) {
        Objects.requireNonNull(context, "The context must not be null.");
        Objects.requireNonNull(sink, "The sink must not be null.");
        EventAppender delegate = EventAppender.forContext(context, sink,
                                                          context.component(MessageTypeResolver.class));
        return new KafkaEventAppender() {
            @Override
            public void append(List<?> events) {
                delegate.append(events);
            }

            @Override
            public void append(List<?> events, Metadata metadata) {
                delegate.append(events, metadata);
            }

            @Override
            public void describeTo(ComponentDescriptor descriptor) {
                descriptor.describeWrapperOf(delegate);
            }
        };
    }
}

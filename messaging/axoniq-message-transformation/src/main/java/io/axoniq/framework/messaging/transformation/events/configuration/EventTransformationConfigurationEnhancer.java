/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.events.configuration;

import io.axoniq.framework.messaging.transformation.StructuralAwareMessageTypeResolver;
import io.axoniq.framework.messaging.transformation.events.EventTransformerChain;
import io.axoniq.framework.messaging.transformation.events.TransformingEventStore;
import io.axoniq.framework.messaging.transformation.events.TransformingStreamableEventSource;
import io.axoniq.framework.messaging.transformation.events.TransformingSubscribableEventSource;
import org.axonframework.common.configuration.Component;
import org.axonframework.common.configuration.ComponentDecorator;
import org.axonframework.common.configuration.ComponentLifecycleHandler;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.configuration.ConfigurationEnhancer;
import org.axonframework.common.configuration.DecoratorDefinition;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.SubscribableEventSource;
import org.axonframework.messaging.core.conversion.MessageConverter;
import org.axonframework.messaging.eventstreaming.StreamableEventSource;

/**
 * ServiceLoader-discovered {@link ConfigurationEnhancer} that applies the application's {@link EventTransformerChain}
 * to every source of events: it installs the {@link TransformingEventStore} decorator on the application's
 * {@link EventStore}, and the {@link TransformingStreamableEventSource} and {@link TransformingSubscribableEventSource}
 * decorators on the components registered as a {@link StreamableEventSource} or {@link SubscribableEventSource}, such
 * as the sources of connectors that read events from outside the application. Connectors therefore need no knowledge
 * of event transformation: registering their sources under these types suffices.
 * <p>
 * The decorators read the user-supplied {@link EventTransformerChain}, the active {@link MessageConverter}, and the
 * active {@link MessageTypeResolver} from the {@code Configuration} at decoration time. When no chain is registered,
 * every component is left undecorated.
 * <p>
 * Source decorators only apply to components registered with exactly the {@link StreamableEventSource} or
 * {@link SubscribableEventSource} type, never to components registered as a subtype, such as the {@link EventStore}
 * or the {@link org.axonframework.messaging.eventhandling.EventBus}. A source that is itself an {@link EventStore} is
 * left as is, as the event store decorator already transforms its events.
 *
 * @author Laura Devriendt
 * @since 5.2.0
 */
public final class EventTransformationConfigurationEnhancer implements ConfigurationEnhancer {

    /**
     * Instantiated by the {@link java.util.ServiceLoader}; not intended for direct use.
     */
    public EventTransformationConfigurationEnhancer() {
    }

    @Override
    public void enhance(ComponentRegistry registry) {
        registry.registerDecorator(
                EventStore.class,
                TransformingEventStore.DECORATION_ORDER,
                (config, name, delegate) -> config.getOptionalComponent(EventTransformerChain.class)
                                                  .<EventStore>map(chain -> new TransformingEventStore(
                                                          delegate,
                                                          chain,
                                                          config.getComponent(MessageConverter.class),
                                                          typeResolver(config)))
                                                  .orElse(delegate));
        registry.registerDecorator(ExactTypeDecoratorDefinition.of(
                StreamableEventSource.class,
                (config, name, delegate) -> transforming(config, delegate, TransformingStreamableEventSource::new)
        ));
        registry.registerDecorator(ExactTypeDecoratorDefinition.of(
                SubscribableEventSource.class,
                (config, name, delegate) -> transforming(config, delegate, TransformingSubscribableEventSource::new)
        ));
    }

    private static <S> S transforming(Configuration config, S delegate, SourceDecorator<S> decorator) {
        if (delegate instanceof EventStore) {
            return delegate;
        }
        return config.getOptionalComponent(EventTransformerChain.class)
                     .map(chain -> decorator.decorate(delegate,
                                                      chain,
                                                      config.getComponent(MessageConverter.class),
                                                      typeResolver(config)))
                     .orElse(delegate);
    }

    private static MessageTypeResolver typeResolver(Configuration config) {
        return new StructuralAwareMessageTypeResolver(config.getComponent(MessageTypeResolver.class));
    }

    /**
     * Creates the transforming decorator of a source.
     */
    @FunctionalInterface
    private interface SourceDecorator<S> {

        S decorate(S delegate, EventTransformerChain chain, MessageConverter converter, MessageTypeResolver resolver);
    }

    /**
     * A decorator definition that only matches components registered with exactly the given type. A definition
     * {@link DecoratorDefinition#forType(Class) for a type} also matches components registered as a subtype, which
     * the source decorators would not be assignable to.
     */
    private record ExactTypeDecoratorDefinition<C, D extends C>(
            Class<C> type,
            DecoratorDefinition.CompletedDecoratorDefinition<C, D> delegate
    ) implements DecoratorDefinition.CompletedDecoratorDefinition<C, D> {

        private static <C, D extends C> ExactTypeDecoratorDefinition<C, D> of(Class<C> type,
                                                                             ComponentDecorator<C, D> decorator) {
            DecoratorDefinition<C, D> definition = DecoratorDefinition.forType(type)
                                                                      .with(decorator)
                                                                      .order(TransformingEventStore.DECORATION_ORDER);
            return switch (definition) {
                case DecoratorDefinition.CompletedDecoratorDefinition<C, D> completed ->
                        new ExactTypeDecoratorDefinition<>(type, completed);
            };
        }

        @Override
        public DecoratorDefinition<C, D> order(int order) {
            delegate.order(order);
            return this;
        }

        @Override
        public DecoratorDefinition<C, D> onStart(int phase, ComponentLifecycleHandler<D> handler) {
            delegate.onStart(phase, handler);
            return this;
        }

        @Override
        public DecoratorDefinition<C, D> onShutdown(int phase, ComponentLifecycleHandler<D> handler) {
            delegate.onShutdown(phase, handler);
            return this;
        }

        @Override
        public int order() {
            return delegate.order();
        }

        @Override
        public Component<C> decorate(Component<C> component) {
            return delegate.decorate(component);
        }

        @Override
        public boolean matches(Component.Identifier<?> id) {
            return id.typeAsClass() == type;
        }
    }
}

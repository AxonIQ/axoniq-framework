/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.eventhandling.deadletter;

import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterProcessor;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterQueue;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.TypeReference;
import org.axonframework.common.configuration.Component;
import org.axonframework.common.configuration.ComponentFactory;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.configuration.ConfigurationEnhancer;
import org.axonframework.common.configuration.DecoratorDefinition;
import org.axonframework.common.configuration.InstantiatedComponentDefinition;
import org.axonframework.common.configuration.LifecycleRegistry;
import org.axonframework.common.configuration.SearchScope;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.messaging.eventhandling.EventHandlingComponent;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.SegmentChangeListener;
import org.axonframework.messaging.eventhandling.processing.subscribing.SubscribingEventProcessorConfiguration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandles;
import java.util.Optional;

/**
 * A {@link ConfigurationEnhancer} that adds Dead Letter Queue (DLQ) support to
 * {@link EventHandlingComponent EventHandlingComponents} within a
 * {@link PooledStreamingEventProcessorConfiguration pooled streaming} or
 * {@link SubscribingEventProcessorConfiguration subscribing} event processor module.
 * <p>
 * This enhancer registers:
 * <ul>
 *     <li>A {@link DeadLetterProcessorRegistry} — records the {@link DeadLetteringEventHandlingComponent}
 *         created for each component name, so it remains discoverable as a {@link SequencedDeadLetterProcessor}
 *         regardless of what later decorators (e.g. messaging tracing) wrap around it</li>
 *     <li>A {@link ComponentFactory} for {@link SequencedDeadLetterQueue} — creates queue instances
 *         on demand, optionally wrapped with {@link CachingSequencedDeadLetterQueue}</li>
 *     <li>A type-level decorator for {@link EventHandlingComponent} — wraps components with
 *         {@link DeadLetteringEventHandlingComponent} when DLQ is enabled</li>
 *     <li>A {@link ComponentFactory} for {@link SequencedDeadLetterProcessor} — makes DLQ-decorated
 *         components discoverable as dead letter processors, via the {@link DeadLetterProcessorRegistry}</li>
 * </ul>
 * <p>
 * Subscribing processors do not claim segments, so the {@link CachingSequencedDeadLetterQueue} and its segment change
 * listener are only applied to pooled streaming processors.
 *
 * @author Mateusz Nowak
 * @see DeadLetterQueueConfiguration
 * @see DeadLetteringEventHandlingComponent
 * @see CachingSequencedDeadLetterQueue
 * @see DeadLetterProcessorRegistry
 * @since 5.1.0
 */
public class DeadLetterQueueConfigurationEnhancer implements ConfigurationEnhancer {

    /**
     * The order of this enhancer.
     * <p>
     * Set to {@code Integer.MAX_VALUE - 100} — after all normal enhancers but before
     * {@link org.axonframework.messaging.core.configuration.MessagingConfigurationDefaults}
     * ({@code Integer.MAX_VALUE}).
     */
    public static final int ENHANCER_ORDER = Integer.MAX_VALUE - 100;

    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    @Override
    public int order() {
        return ENHANCER_ORDER;
    }

    @Override
    public void enhance(ComponentRegistry registry) {
        registry.registerIfNotPresent(DeadLetterProcessorRegistry.class,
                                      configuration -> new DeadLetterProcessorRegistry(),
                                      SearchScope.ALL);
        registry.registerFactory(new DeadLetterQueueComponentFactory());
        registerSegmentChangeListenerDecorator(registry);
        registerDeadLetterQueueDecorator(registry);
        registry.registerFactory(new SequencedDeadLetterProcessorFactory());
    }

    /**
     * Registers a type-level decorator for {@link PooledStreamingEventProcessorConfiguration} that adds a
     * {@link SegmentChangeListener} for cache invalidation when DLQ caching is enabled.
     * <p>
     * The listener lazily looks up all {@link CachingSequencedDeadLetterQueue} instances at invocation time (segment
     * release), by which point all DLQs have been created by the {@link DeadLetterQueueComponentFactory}.
     */
    private static void registerSegmentChangeListenerDecorator(ComponentRegistry registry) {
        registry.registerDecorator(
                DecoratorDefinition
                        .forType(PooledStreamingEventProcessorConfiguration.class)
                        .with((config, name, delegate) -> {
                            DeadLetterQueueConfiguration dlqConfig =
                                    delegate.extension(DeadLetterQueueConfiguration.class);
                            if (dlqConfig != null && dlqConfig.isEnabled() && dlqConfig.cacheMaxSize() > 0) {
                                delegate.addSegmentChangeListener(SegmentChangeListener.onRelease(segment -> {
                                    var uow = delegate.unitOfWorkFactory().create();
                                    return uow.executeWithResult(context -> {
                                        config.getComponents(SequencedDeadLetterQueue.class)
                                              .values()
                                              .stream()
                                              .filter(CachingSequencedDeadLetterQueue.class::isInstance)
                                              .map(CachingSequencedDeadLetterQueue.class::cast)
                                              .forEach(dlq -> dlq.invalidateCache(
                                                      context.withResource(Segment.RESOURCE_KEY, segment)
                                              ));
                                        return FutureUtils.emptyCompletedFuture();
                                    });
                                }));
                            }
                            return delegate;
                        })
        );
    }

    /**
     * Registers a type-level decorator for {@link EventHandlingComponent} that wraps components with
     * {@link DeadLetteringEventHandlingComponent} when DLQ is enabled.
     */
    private static void registerDeadLetterQueueDecorator(ComponentRegistry registry) {
        registry.registerDecorator(
                DecoratorDefinition
                        .forType(EventHandlingComponent.class)
                        .with(DeadLetterQueueConfigurationEnhancer::decorateWithDeadLettering)
                        .order(DeadLetteringEventHandlingComponent.DECORATION_ORDER)
        );
    }

    /**
     * Decorates the given {@code delegate} with dead-lettering support if the processor configuration has DLQ enabled
     * via {@link DeadLetterQueueConfiguration}.
     */
    private static EventHandlingComponent decorateWithDeadLettering(
            Configuration config,
            String name,
            EventHandlingComponent delegate
    ) {
        if (delegate instanceof DeadLetteringEventHandlingComponent) {
            return delegate;
        }

        Optional<EventProcessorConfiguration> optionalProcessorConfig = processorConfigurationFrom(config);
        if (optionalProcessorConfig.isEmpty()) {
            return delegate;
        }
        EventProcessorConfiguration processorConfig = optionalProcessorConfig.get();

        DeadLetterQueueConfiguration dlqConfig =
                processorConfig.extension(DeadLetterQueueConfiguration.class);
        if (dlqConfig == null || !dlqConfig.isEnabled()) {
            return delegate;
        }

        String dlqName = dlqNameFrom(name);

        // Look up the DLQ from the component registry (created by DeadLetterQueueComponentFactory).
        // Must use Class-based lookup to trigger the ComponentFactory — TypeReference-based lookup
        // only returns already-registered components.
        @SuppressWarnings("unchecked")
        SequencedDeadLetterQueue<EventMessage> dlq =
                config.getComponent(SequencedDeadLetterQueue.class, dlqName);

        logger.info("Dead letter queue enabled for component [{}] with queue name [{}].", name, dlqName);

        DeadLetteringEventHandlingComponent deadLetteringComponent = new DeadLetteringEventHandlingComponent(
                delegate,
                dlq,
                dlqConfig.enqueuePolicy(),
                processorConfig.unitOfWorkFactory(),
                dlqConfig.clearOnReset()
        );
        config.getComponent(DeadLetterProcessorRegistry.class).register(name, deadLetteringComponent);
        return deadLetteringComponent;
    }

    private static Optional<EventProcessorConfiguration> processorConfigurationFrom(Configuration config) {
        Optional<EventProcessorConfiguration> pooled =
                config.getOptionalComponent(PooledStreamingEventProcessorConfiguration.class)
                      .map(EventProcessorConfiguration.class::cast);
        return pooled.isPresent()
                ? pooled
                : config.getOptionalComponent(SubscribingEventProcessorConfiguration.class)
                        .map(EventProcessorConfiguration.class::cast);
    }

    /**
     * Derives the DLQ name from the event handling component's registered name.
     * <p>
     * Wraps the component name in {@code "DeadLetterQueue["} and {@code "]"}, producing e.g.
     * {@code "DeadLetterQueue[EventHandlingComponent[myProcessor][myComponent]]"}.
     *
     * @param componentName the full component name as registered in the configuration
     * @return the DLQ name
     */
    static String dlqNameFrom(String componentName) {
        return "DeadLetterQueue[" + componentName + "]";
    }

    private static final TypeReference<SequencedDeadLetterQueue<EventMessage>> DLQ_TYPE_REF = new TypeReference<>() {};

    private static final TypeReference<SequencedDeadLetterProcessor<EventMessage>> DLP_TYPE_REF =
            new TypeReference<>() {};

    /**
     * A {@link ComponentFactory} that creates {@link SequencedDeadLetterQueue} instances on demand.
     * <p>
     * When a queue is requested by name (e.g., {@code "DeadLetterQueue[processorName][componentName]"}), this factory
     * reads the {@link DeadLetterQueueConfiguration} from the processor configuration and creates the queue using the
     * configured {@link SequencedDeadLetterQueueFactory}.
     * <p>
     * If caching is enabled and the processor is a pooled streaming processor, the queue is wrapped with
     * {@link CachingSequencedDeadLetterQueue} and a {@link SegmentChangeListener} is registered for cache invalidation.
     * Subscribing processors never use the caching wrapper.
     */
    private static class DeadLetterQueueComponentFactory
            implements ComponentFactory<SequencedDeadLetterQueue<EventMessage>> {

        @Override
        public Class<SequencedDeadLetterQueue<EventMessage>> forType() {
            return DLQ_TYPE_REF.getTypeAsClass();
        }

        @Override
        public Optional<Component<SequencedDeadLetterQueue<EventMessage>>> construct(String name,
                                                                                     Configuration config) {
            Optional<EventProcessorConfiguration> optionalProcessorConfig = processorConfigurationFrom(config);
            if (optionalProcessorConfig.isEmpty()) {
                return Optional.empty();
            }
            EventProcessorConfiguration processorConfig = optionalProcessorConfig.get();

            DeadLetterQueueConfiguration dlqConfig =
                    processorConfig.extension(DeadLetterQueueConfiguration.class);
            if (dlqConfig == null || !dlqConfig.isEnabled()) {
                return Optional.empty();
            }

            SequencedDeadLetterQueue<EventMessage> dlq = dlqConfig.factory().create(name, config);

            if (processorConfig instanceof PooledStreamingEventProcessorConfiguration
                    && dlqConfig.cacheMaxSize() > 0) {
                dlq = new CachingSequencedDeadLetterQueue<>(dlq, dlqConfig.cacheMaxSize());
            }

            return Optional.of(new InstantiatedComponentDefinition<>(
                    new Component.Identifier<>(DLQ_TYPE_REF, name),
                    dlq
            ));
        }

        @Override
        public void registerShutdownHandlers(LifecycleRegistry registry) {
            // unused
        }

        @Override
        public void describeTo(ComponentDescriptor descriptor) {
            descriptor.describeProperty("type", DLQ_TYPE_REF.getType());
            descriptor.describeProperty(
                    "description",
                    "Creates SequencedDeadLetterQueue instances per event handling component"
            );
        }
    }

    /**
     * A {@link ComponentFactory} that provides {@link SequencedDeadLetterProcessor} instances by looking them up in the
     * {@link DeadLetterProcessorRegistry}, keyed by the name of the {@link EventHandlingComponent} they were created
     * for.
     * <p>
     * First resolves the {@link EventHandlingComponent} registered under that name, to trigger its decoration -
     * including dead-lettering, if enabled - as a side effect. It does not then check whether the resolved component
     * itself is a {@link SequencedDeadLetterProcessor}, since a later decorator (e.g. messaging tracing) may wrap the
     * dead-lettering component further. Instead, it reads the processor from the {@link DeadLetterProcessorRegistry},
     * which the dead-lettering decorator populated before any such later decorator had a chance to wrap it.
     */
    private static class SequencedDeadLetterProcessorFactory
            implements ComponentFactory<SequencedDeadLetterProcessor<EventMessage>> {

        @Override
        public Class<SequencedDeadLetterProcessor<EventMessage>> forType() {
            return DLP_TYPE_REF.getTypeAsClass();
        }

        @Override
        public Optional<Component<SequencedDeadLetterProcessor<EventMessage>>> construct(String name,
                                                                                         Configuration config) {
            // Resolving the EventHandlingComponent triggers its decoration - including dead-lettering,
            // which is what populates the DeadLetterProcessorRegistry
            config.getOptionalComponent(EventHandlingComponent.class, name);
            return config.getComponent(DeadLetterProcessorRegistry.class)
                         .get(name)
                         .map(dlp -> new InstantiatedComponentDefinition<>(
                                 new Component.Identifier<>(DLP_TYPE_REF, name),
                                 dlp
                         ));
        }

        @Override
        public void registerShutdownHandlers(LifecycleRegistry registry) {
            // unused
        }

        @Override
        public void describeTo(ComponentDescriptor descriptor) {
            descriptor.describeProperty("type", DLP_TYPE_REF.getType());
            descriptor.describeProperty(
                    "description",
                    "Discovers SequencedDeadLetterProcessor instances from DLQ-decorated EventHandlingComponents"
            );
        }
    }
}

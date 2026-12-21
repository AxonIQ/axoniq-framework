/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.configuration;

import io.axoniq.framework.kafka.codec.DefaultKafkaEventCodec;
import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.codec.LegacyKafkaEventCodec;
import io.axoniq.framework.kafka.common.KafkaClientFactory;
import io.axoniq.framework.kafka.common.TopicSubscription;
import io.axoniq.framework.kafka.publishing.ExposingEventHandlingComponent;
import io.axoniq.framework.kafka.publishing.KafkaEventSink;
import io.axoniq.framework.kafka.publishing.KafkaEventSinkConfiguration;
import io.axoniq.framework.kafka.publishing.TopicResolver;
import io.axoniq.framework.kafka.streaming.KafkaStreamableEventSource;
import io.axoniq.framework.kafka.streaming.KafkaStreamableEventSourceConfiguration;
import io.axoniq.framework.kafka.subscribing.KafkaSourceStatus;
import io.axoniq.framework.kafka.subscribing.KafkaSubscribableEventSource;
import io.axoniq.framework.kafka.subscribing.KafkaSubscribableEventSourceConfiguration;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.AxonThreadFactory;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.annotation.RegistrationScope;
import org.axonframework.common.configuration.ApplicationConfigurer;
import org.axonframework.common.configuration.ComponentDefinition;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.common.configuration.ConfigurationEnhancer;
import org.axonframework.common.configuration.LifecycleRegistry;
import org.axonframework.common.configuration.Module;
import org.axonframework.common.lifecycle.Phase;
import org.axonframework.eventsourcing.eventstore.TagResolver;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.SubscribableEventSource;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorModule;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventstreaming.StreamableEventSource;
import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.axonframework.common.BuilderUtils.assertThat;

/**
 * Configures the connection between an application and Kafka: the sinks that publish events to topics, and the
 * sources that event processors read topics from.
 * <p>
 * Every sink and source is a named component, and names are unique across all sinks and sources. A sink is registered
 * as an {@link EventSink} under its name, and handlers inject it with {@code @InjectComponent(name = "<name>")} (see
 * {@link org.axonframework.messaging.core.annotation.InjectComponent}), with plain configuration and in Spring alike,
 * to append to it through a {@link io.axoniq.framework.kafka.publishing.KafkaEventAppender}. The application's own,
 * unnamed {@link EventSink} is not affected. Processors select a source by name. Nothing is published to Kafka unless a
 * sink is configured and either a handler publishes events to it, or events are exposed through it with
 * {@link #exposeEvents(String, String, Class[]) exposeEvents}.
 * <pre>{@code
 * KafkaConnector.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"))
 *               .sink("outbound", TopicResolver.fixed("parcels"),
 *                     (config, sink) -> sink.withConfirmationMode(ConfirmationMode.TRANSACTIONAL)
 *                                           .withTransactionalIdPrefix("parcel-service-1-"))
 *               .streamableSource("parcelStream", TopicSubscription.topics("parcels"))
 *               .subscribableSource("parcelGroup", TopicSubscription.topics("parcels"), "billing",
 *                                   (config, source) -> source.withConsumerCount(4))
 *               .registerWith(MessagingConfigurer.create())
 *               .eventProcessing(ep -> ep.pooledStreaming(ps -> ps.processor(
 *             EventProcessorModule.pooledStreaming("tracking")
 *                                 .eventHandlingComponents(c -> c.autodetected("parcels",
 *                                                                               cfg -> new ParcelProjection()))
 *                                 .customized((cfg, c) -> c.eventSource(
 *                                         cfg.getComponent(StreamableEventSource.class, "parcelStream")))
 *     )));
 * }</pre>
 * Beside the named sinks and sources, the connector registers a {@link KafkaConnectorStatus}, reporting the status of
 * the subscribable sources of all connectors.
 * <p>
 * Each connector creates its own Kafka clients and codec, so that an application can define several connectors, for
 * example one per Kafka cluster. A connector {@link #create(Map) created with client settings} creates its clients
 * from those settings, and one {@link #create(KafkaClientFactory) created with a client factory} with that factory;
 * one {@link #usingRegisteredClientFactory() created without either} uses the {@link KafkaClientFactory} component
 * the application registers. Sinks and sources encode and decode records with
 * the codec {@link #codec(Function) given to the connector}, otherwise with the {@link KafkaEventCodec} component the
 * application registers, and otherwise with the {@link DefaultKafkaEventCodec}, converting payloads with the
 * application's {@link EventConverter} and writing tags with its {@link TagResolver}, when it has one, wrapped in a
 * {@link LegacyKafkaEventCodec} when the {@link #enableLegacyFormat() legacy format} is enabled.
 * Sources are registered as a {@link StreamableEventSource} or {@link SubscribableEventSource}, so that the decorators
 * of those types apply to them. With the {@code axoniq-message-transformation} module, that includes the application's
 * event transformations, which then apply to the events read from Kafka just as they do to those read from the event
 * store.
 * <p>
 * Names are unique across the sinks and sources of all connectors: a name that is taken fails with an
 * {@link AxonConfigurationException}. Register each connector with {@link #registerWith(ApplicationConfigurer)}: a
 * component registry keeps one {@link ConfigurationEnhancer} per class, so registering several connectors through
 * {@link ComponentRegistry#registerEnhancer(ConfigurationEnhancer)} keeps only the last one. Each sink and source
 * creates its clients through {@link KafkaClientFactory#forComponent(String)}, with its name, so that their client
 * identifiers differ.
 * <p>
 * Sinks close their producers in the {@link Phase#OUTBOUND_EVENT_CONNECTORS} phase. Subscribable sources start and
 * stop consuming in the {@link Phase#INBOUND_EVENT_CONNECTORS} phase. Streamable sources close their clients in the
 * {@link Phase#EXTERNAL_CONNECTIONS} phase. Shutting down never builds a sink or source that was not used.
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
@RegistrationScope(scope = RegistrationScope.Scope.CURRENT)
public final class KafkaConnector implements ConfigurationEnhancer {

    private final @Nullable KafkaClientFactory clientFactory;
    private @Nullable Function<Configuration, KafkaEventCodec<?>> codec;
    private boolean legacyFormat;
    private final Map<String, SinkDefinition> sinks = new LinkedHashMap<>();
    private final List<StreamableSourceDefinition> streamableSources = new ArrayList<>();
    private final List<SubscribableSourceDefinition> subscribableSources = new ArrayList<>();
    private final List<ExposureDefinition> exposures = new ArrayList<>();

    private record ExposureDefinition(String processorName,
                                      String sinkName,
                                      Function<Configuration, Set<QualifiedName>> eventNames,
                                      BiFunction<Configuration, PooledStreamingEventProcessorConfiguration,
                                              PooledStreamingEventProcessorConfiguration> customization) {

    }

    private record SinkDefinition(
            String name,
            Function<Configuration, TopicResolver> topicResolver,
            BiFunction<Configuration, KafkaEventSinkConfiguration, KafkaEventSinkConfiguration> customization
    ) {

        /**
         * Registers the sink as an {@link EventSink}, so that the framework's event sink decorators, such as tracing,
         * apply. The given {@code adjustment} applies after the customization.
         */
        private void register(ComponentRegistry registry,
                              Clients clients,
                              ShutdownModule shutdown,
                              UnaryOperator<KafkaEventSinkConfiguration> adjustment) {
            Created<KafkaEventSink> created = new Created<>();
            registry.registerComponent(
                    ComponentDefinition.ofTypeAndName(EventSink.class, name)
                                       .withBuilder(config -> created.remember(new KafkaEventSink(
                                               clients.forComponent(config, name),
                                               adjustment.apply(customization.apply(
                                                       config,
                                                       KafkaEventSinkConfiguration.create(clients.codec(config),
                                                                                          topicResolver.apply(config))
                                               ))
                                       )))
            );
            shutdown.onShutdown(Phase.OUTBOUND_EVENT_CONNECTORS, created, KafkaEventSink::shutdown);
        }
    }

    private record StreamableSourceDefinition(
            String name,
            TopicSubscription subscription,
            BiFunction<Configuration, KafkaStreamableEventSourceConfiguration, KafkaStreamableEventSourceConfiguration> customization
    ) {

        /**
         * Registers the source as a {@link StreamableEventSource}, so that event source decorators, such as the one
         * applying configured event transformations, apply.
         */
        private void register(ComponentRegistry registry, Clients clients, ShutdownModule shutdown) {
            Created<KafkaStreamableEventSource> created = new Created<>();
            registry.registerComponent(
                    ComponentDefinition.ofTypeAndName(StreamableEventSource.class, name)
                                       .withBuilder(config -> {
                                           KafkaStreamableEventSourceConfiguration defaults =
                                                   KafkaStreamableEventSourceConfiguration
                                                           .create(clients.codec(config), subscription)
                                                           .withThreadFactory(new AxonThreadFactory(
                                                                   "KafkaStreamableEventSource-" + name
                                                           ));
                                           return created.remember(new KafkaStreamableEventSource(
                                                   clients.forComponent(config, name),
                                                   customization.apply(config, defaults)
                                           ));
                                       })
            );
            shutdown.onShutdown(Phase.EXTERNAL_CONNECTIONS, created, KafkaStreamableEventSource::shutdown);
        }
    }

    private record SubscribableSourceDefinition(
            String name,
            TopicSubscription subscription,
            String groupId,
            BiFunction<Configuration, KafkaSubscribableEventSourceConfiguration,
                    KafkaSubscribableEventSourceConfiguration> customization
    ) {

        /**
         * Registers the source as a {@link SubscribableEventSource}, so that event source decorators, such as the one
         * applying configured event transformations, apply, returning a supplier of its status, which reports the
         * Kafka source itself.
         */
        private Supplier<KafkaSourceStatus> register(ComponentRegistry registry,
                                                     Clients clients,
                                                     ShutdownModule shutdown) {
            Created<KafkaSubscribableEventSource> created = new Created<>();
            registry.registerComponent(
                    ComponentDefinition.ofTypeAndName(SubscribableEventSource.class, name)
                                       .withBuilder(config -> created.remember(new KafkaSubscribableEventSource(
                                               clients.forComponent(config, name),
                                               customization.apply(config,
                                                                   KafkaSubscribableEventSourceConfiguration
                                                                           .create(clients.codec(config),
                                                                                   subscription,
                                                                                   groupId)),
                                               config.getComponent(UnitOfWorkFactory.class)
                                       )))
                                       // starting builds the source, so that it consumes even when nothing
                                       // resolved it before
                                       .onStart(Phase.INBOUND_EVENT_CONNECTORS,
                                                source -> KafkaSubscribableEventSource.class.cast(source).start())
            );
            shutdown.onShutdown(Phase.INBOUND_EVENT_CONNECTORS, created, KafkaSubscribableEventSource::shutdown);
            return () -> {
                KafkaSubscribableEventSource kafkaSource = created.component;
                return kafkaSource == null ? KafkaSourceStatus.Stopped.INSTANCE : kafkaSource.status();
            };
        }
    }

    /**
     * Creates the Kafka clients and codec of a connector's sinks and sources: from the connector's own client factory
     * and codec, when it has them, and otherwise from the application's components.
     */
    private record Clients(@Nullable KafkaClientFactory clientFactory,
                           @Nullable Function<Configuration, KafkaEventCodec<?>> codec,
                           boolean legacyFormat) {

        private KafkaClientFactory forComponent(Configuration config, String componentName) {
            KafkaClientFactory factory = clientFactory != null
                    ? clientFactory
                    : config.getComponent(KafkaClientFactory.class);
            return factory.forComponent(componentName);
        }

        private KafkaEventCodec<?> codec(Configuration config) {
            if (codec != null) {
                return codec.apply(config);
            }
            return config.getOptionalComponent(KafkaEventCodec.class)
                         .orElseGet(() -> defaultCodec(config, legacyFormat));
        }

        private static KafkaEventCodec<?> defaultCodec(Configuration config, boolean legacy) {
            EventConverter converter = config.getComponent(EventConverter.class);
            DefaultKafkaEventCodec codec = new DefaultKafkaEventCodec(converter);
            DefaultKafkaEventCodec tagging =
                    config.getOptionalComponent(TagResolver.class).map(codec::withTagResolver).orElse(codec);
            return legacy ? new LegacyKafkaEventCodec(tagging, converter) : tagging;
        }
    }

    /**
     * The Kafka component a registered component's builder created, for the shutdown handlers and status that need
     * the Kafka component itself, without building it. Empty until the component is built.
     */
    private static final class Created<K> {

        private volatile @Nullable K component;

        private K remember(K created) {
            component = created;
            return created;
        }
    }

    /**
     * Registers the shutdown handlers of the sinks and sources, which only shut down the ones that were built.
     * <p>
     * The lifecycle handlers of a {@link ComponentDefinition} resolve their component before they run, which would
     * build a sink or source, and with it its Kafka clients, that was never used, merely to shut it down. A
     * {@link Module} gets the {@link LifecycleRegistry} itself, so its handlers resolve nothing. It registers no
     * components.
     */
    private static final class ShutdownModule implements Module {

        private final String name;
        private final List<Consumer<LifecycleRegistry>> registrations = new ArrayList<>();

        private ShutdownModule(String name) {
            this.name = name;
        }

        /**
         * Applies the given {@code action} to the component in {@code created} in the given shutdown {@code phase},
         * if the component was built by then.
         */
        private <K> void onShutdown(int phase, Created<K> created, Function<K, CompletableFuture<?>> action) {
            registrations.add(lifecycleRegistry -> lifecycleRegistry.onShutdown(phase, (Configuration config) -> {
                K component = created.component;
                return component == null ? FutureUtils.emptyCompletedFuture() : action.apply(component);
            }));
        }

        @Override
        public String name() {
            return name;
        }

        @Override
        public Configuration build(Configuration parent, LifecycleRegistry lifecycleRegistry) {
            registrations.forEach(registration -> registration.accept(lifecycleRegistry));
            return parent;
        }
    }

    private KafkaConnector(@Nullable KafkaClientFactory clientFactory) {
        this.clientFactory = clientFactory;
    }

    /**
     * Creates a connector whose Kafka clients share the given {@code clientConfiguration}, such as the bootstrap
     * servers and security settings. The connector creates its clients from this configuration only, also when the
     * application registers a {@link KafkaClientFactory} component.
     *
     * @param clientConfiguration the client configuration shared by all Kafka clients of this connector, using the
     *                            property names of the {@code kafka-clients} library
     * @return a connector without sinks and sources
     * @throws AxonConfigurationException if the {@code clientConfiguration} sets {@code transactional.id} or
     *                                    {@code group.instance.id}
     */
    public static KafkaConnector create(Map<String, Object> clientConfiguration) {
        return new KafkaConnector(KafkaClientFactory.create(
                Objects.requireNonNull(clientConfiguration, "The clientConfiguration must not be null.")
        ));
    }

    /**
     * Creates a connector whose Kafka clients the given {@code clientFactory} creates, also when the application
     * registers a {@link KafkaClientFactory} component.
     *
     * @param clientFactory the factory of all Kafka clients of this connector
     * @return a connector without sinks and sources
     */
    public static KafkaConnector create(KafkaClientFactory clientFactory) {
        return new KafkaConnector(Objects.requireNonNull(clientFactory, "The clientFactory must not be null."));
    }

    /**
     * Creates a connector that uses the {@link KafkaClientFactory} component the application registers itself.
     *
     * @return a connector without sinks and sources
     */
    public static KafkaConnector usingRegisteredClientFactory() {
        return new KafkaConnector(null);
    }

    /**
     * Makes the default codec read and write the record headers of Axon Framework 4's Kafka extension as well, for
     * topics shared with applications that still run on Axon Framework 4. See {@link LegacyKafkaEventCodec}.
     *
     * @return this connector, for chaining
     */
    public KafkaConnector enableLegacyFormat() {
        this.legacyFormat = true;
        return this;
    }

    /**
     * Makes the sinks and sources of this connector encode and decode records with the codec the given
     * {@code codecBuilder} builds, instead of the application's {@link KafkaEventCodec} component or the default
     * codec. The builder runs for each sink and source, when it is created. The
     * {@link #enableLegacyFormat() legacy format} setting does not apply to this codec.
     *
     * @param codecBuilder builds the codec, given the application's configuration
     * @return this connector, for chaining
     */
    public KafkaConnector codec(Function<Configuration, KafkaEventCodec<?>> codecBuilder) {
        this.codec = Objects.requireNonNull(codecBuilder, "The codecBuilder must not be null.");
        return this;
    }

    /**
     * Configures a sink with the given {@code name}, publishing to the topics the given {@code topicResolver}
     * resolves, with default settings otherwise.
     *
     * @param name          the name of the sink component
     * @param topicResolver the resolver of the topic to publish each event to
     * @return this connector, for chaining
     * @throws AxonConfigurationException if a sink or source with the given {@code name} is already configured
     */
    public KafkaConnector sink(String name, TopicResolver topicResolver) {
        return sink(name, topicResolver, (config, sink) -> sink);
    }

    /**
     * Configures a sink with the given {@code name}, publishing to the topics the given {@code topicResolver}
     * resolves, with settings adjusted by the given {@code customization}.
     *
     * @param name          the name of the sink component
     * @param topicResolver the resolver of the topic to publish each event to
     * @param customization adjusts the sink's settings, given the application's configuration
     * @return this connector, for chaining
     * @throws AxonConfigurationException if a sink or source with the given {@code name} is already configured
     */
    public KafkaConnector sink(
            String name,
            TopicResolver topicResolver,
            BiFunction<Configuration, KafkaEventSinkConfiguration, KafkaEventSinkConfiguration> customization
    ) {
        Objects.requireNonNull(topicResolver, "The topicResolver must not be null.");
        return sink(name, config -> topicResolver, customization);
    }

    /**
     * Configures a sink with the given {@code name}, publishing to the topics that the resolver built by the given
     * {@code topicResolverBuilder} resolves, with settings adjusted by the given {@code customization}. The builder
     * runs once, when the sink is created, so that a resolver can come from the application's configuration, such as
     * a component or a bean, without creating it any earlier.
     *
     * @param name                 the name of the sink component
     * @param topicResolverBuilder builds the resolver of the topic to publish each event to, given the application's
     *                             configuration
     * @param customization        adjusts the sink's settings, given the application's configuration
     * @return this connector, for chaining
     * @throws AxonConfigurationException if a sink or source with the given {@code name} is already configured
     */
    public KafkaConnector sink(
            String name,
            Function<Configuration, TopicResolver> topicResolverBuilder,
            BiFunction<Configuration, KafkaEventSinkConfiguration, KafkaEventSinkConfiguration> customization
    ) {
        requireUnique(name);
        sinks.put(name, new SinkDefinition(
                name,
                Objects.requireNonNull(topicResolverBuilder, "The topicResolverBuilder must not be null."),
                Objects.requireNonNull(customization, "The customization must not be null.")
        ));
        return this;
    }

    /**
     * Configures a source with the given {@code name} for pooled streaming event processors, reading the topics of
     * the given {@code subscription}, with default settings otherwise.
     *
     * @param name         the name of the source component
     * @param subscription the topics to read
     * @return this connector, for chaining
     * @throws AxonConfigurationException if a sink or source with the given {@code name} is already configured
     */
    public KafkaConnector streamableSource(String name, TopicSubscription subscription) {
        return streamableSource(name, subscription, (config, source) -> source);
    }

    /**
     * Configures a source with the given {@code name} for pooled streaming event processors, reading the topics of
     * the given {@code subscription}, with settings adjusted by the given {@code customization}.
     *
     * @param name          the name of the source component
     * @param subscription  the topics to read
     * @param customization adjusts the source's settings, given the application's configuration
     * @return this connector, for chaining
     * @throws AxonConfigurationException if a sink or source with the given {@code name} is already configured
     */
    public KafkaConnector streamableSource(
            String name,
            TopicSubscription subscription,
            BiFunction<Configuration, KafkaStreamableEventSourceConfiguration, KafkaStreamableEventSourceConfiguration> customization
    ) {
        requireUnique(name);
        streamableSources.add(new StreamableSourceDefinition(
                name,
                Objects.requireNonNull(subscription, "The subscription must not be null."),
                Objects.requireNonNull(customization, "The customization must not be null.")
        ));
        return this;
    }

    /**
     * Configures a source with the given {@code name} for a subscribing event processor, consuming the topics of the
     * given {@code subscription} in the consumer group with the given {@code groupId}, with default settings
     * otherwise.
     *
     * @param name         the name of the source component
     * @param subscription the topics to consume
     * @param groupId      the consumer group to join
     * @return this connector, for chaining
     * @throws AxonConfigurationException if a sink or source with the given {@code name} is already configured
     */
    public KafkaConnector subscribableSource(String name, TopicSubscription subscription, String groupId) {
        return subscribableSource(name, subscription, groupId, (config, source) -> source);
    }

    /**
     * Configures a source with the given {@code name} for a subscribing event processor, consuming the topics of the
     * given {@code subscription} in the consumer group with the given {@code groupId}, with settings adjusted by the
     * given {@code customization}.
     *
     * @param name          the name of the source component
     * @param subscription  the topics to consume
     * @param groupId       the consumer group to join
     * @param customization adjusts the source's settings, given the application's configuration
     * @return this connector, for chaining
     * @throws AxonConfigurationException if a sink or source with the given {@code name} is already configured
     */
    public KafkaConnector subscribableSource(
            String name,
            TopicSubscription subscription,
            String groupId,
            BiFunction<Configuration, KafkaSubscribableEventSourceConfiguration,
                    KafkaSubscribableEventSourceConfiguration> customization
    ) {
        requireUnique(name);
        subscribableSources.add(new SubscribableSourceDefinition(
                name,
                Objects.requireNonNull(subscription, "The subscription must not be null."),
                Objects.requireNonNull(groupId, "The groupId must not be null."),
                Objects.requireNonNull(customization, "The customization must not be null.")
        ));
        return this;
    }

    /**
     * Exposes the events with the given payload {@code eventTypes} on Kafka, as they are, through the sink named
     * {@code sinkName}, by a pooled streaming event processor with the given {@code processorName} that starts at the
     * end of the event store. The names of the events are resolved with the application's
     * {@link MessageTypeResolver}, so that the
     * {@link org.axonframework.messaging.eventhandling.annotation.Event @Event} annotation is honored. See
     * {@link #exposeEvents(String, String, Collection, BiFunction)} for the processor, and to adjust its
     * configuration, for example to expose the events stored before as well.
     *
     * @param processorName the name of the processor that exposes the events
     * @param sinkName      the name of the sink to expose events through, configured with {@link #sink}
     * @param eventTypes    the payload types of the events to expose
     * @return this connector, for chaining
     * @throws AxonConfigurationException if no event types are given
     */
    public KafkaConnector exposeEvents(String processorName, String sinkName, Class<?>... eventTypes) {
        return exposeEvents(processorName,
                            sinkName,
                            List.of(Objects.requireNonNull(eventTypes, "The eventTypes must not be null.")),
                            (config, processor) -> processor);
    }

    /**
     * Exposes the events with the given payload {@code eventTypes} on Kafka, as they are, through the sink named
     * {@code sinkName}, by configuring a pooled streaming event processor with the given {@code processorName} that
     * reads the application's event store. The names of the events are resolved with the application's
     * {@link MessageTypeResolver}, so that the
     * {@link org.axonframework.messaging.eventhandling.annotation.Event @Event} annotation is honored. A
     * {@code sinkName} without a configured sink fails with an {@link AxonConfigurationException} when the
     * configuration is built.
     * <p>
     * The processor does not support resets: resetting it would expose every event again.
     * <p>
     * The given {@code customization} receives a configuration whose initial token is the end of the event store when
     * the processor first starts: events stored before then are not exposed. To expose them as well, set the
     * initial token to the start:
     * <pre>{@code
     * connector.exposeEvents("parcel-exposure", "outbound", List.of(ParcelDispatched.class),
     *                        (config, processor) -> processor.initialToken(source -> source.firstToken(null)));
     * }</pre>
     * {@link #exposeEvents(String, String, Class[])} keeps the defaults.
     * <p>
     * Exposed events are keyed by the identifier of the aggregate they belong to, when the event store provides one,
     * so that the events of an aggregate land in the same partition. Other exposed events, and the events that
     * handlers publish to the same sink, are keyed by the sink's {@link
     * io.axoniq.framework.kafka.publishing.RecordKeyResolver}.
     * <p>
     * The processor is registered by the connector itself, so the processor settings of Spring Boot's
     * {@code axon.eventhandling.processors} properties do not apply to it; adjust it with the {@code customization}
     * instead.
     *
     * @param processorName the name of the processor that exposes the events
     * @param sinkName      the name of the sink to expose events through, configured with {@link #sink}
     * @param eventTypes    the payload types of the events to expose
     * @param customization adjusts the processor's configuration, such as its initial token or segment count
     * @return this connector, for chaining
     * @throws AxonConfigurationException if no event types are given
     */
    public KafkaConnector exposeEvents(
            String processorName,
            String sinkName,
            Collection<Class<?>> eventTypes,
            BiFunction<Configuration, PooledStreamingEventProcessorConfiguration,
                    PooledStreamingEventProcessorConfiguration> customization
    ) {
        assertThat(Objects.requireNonNull(eventTypes, "The eventTypes must not be null."),
                   types -> !types.isEmpty(),
                   "At least one event type is required.");
        List<Class<?>> types = List.copyOf(eventTypes);
        return expose(processorName, sinkName, customization, config -> {
            MessageTypeResolver resolver = config.getComponent(MessageTypeResolver.class);
            return types.stream()
                        .map(type -> resolver.resolveOrThrow(type).qualifiedName())
                        .collect(Collectors.toSet());
        });
    }

    /**
     * Exposes the events with the given {@code eventNames} on Kafka, as they are, through the sink with the given
     * {@code sinkName}, by a pooled streaming event processor with the given {@code processorName} that starts at the
     * end of the event store. Use this variant for events that have no payload class in the application; see
     * {@link #exposeEvents(String, String, Collection, BiFunction)} for the processor, and
     * {@link #exposeEvents(String, String, Set, BiFunction)} to adjust its configuration.
     *
     * @param processorName the name of the processor that exposes the events
     * @param sinkName      the name of the sink to expose events through, configured with {@link #sink}
     * @param eventNames    the names of the events to expose
     * @return this connector, for chaining
     * @throws AxonConfigurationException if no event names are given
     */
    public KafkaConnector exposeEvents(String processorName, String sinkName, Set<QualifiedName> eventNames) {
        return exposeEvents(processorName, sinkName, eventNames, (config, processor) -> processor);
    }

    /**
     * Exposes the events with the given {@code eventNames} on Kafka, as they are, through the sink with the given
     * {@code sinkName}, by a pooled streaming event processor with the given {@code processorName}, whose
     * configuration the given {@code customization} adjusts. Use this variant for events that have no payload class
     * in the application; see {@link #exposeEvents(String, String, Collection, BiFunction)} for the processor and the
     * {@code customization}.
     *
     * @param processorName the name of the processor that exposes the events
     * @param sinkName      the name of the sink to expose events through, configured with {@link #sink}
     * @param eventNames    the names of the events to expose
     * @param customization adjusts the processor's configuration, such as its initial token or segment count
     * @return this connector, for chaining
     * @throws AxonConfigurationException if no event names are given
     */
    public KafkaConnector exposeEvents(
            String processorName,
            String sinkName,
            Set<QualifiedName> eventNames,
            BiFunction<Configuration, PooledStreamingEventProcessorConfiguration,
                    PooledStreamingEventProcessorConfiguration> customization
    ) {
        assertThat(Objects.requireNonNull(eventNames, "The eventNames must not be null."),
                   names -> !names.isEmpty(),
                   "At least one event name is required.");
        Set<QualifiedName> names = Set.copyOf(eventNames);
        return expose(processorName, sinkName, customization, config -> names);
    }

    private KafkaConnector expose(String processorName,
                                  String sinkName,
                                  BiFunction<Configuration, PooledStreamingEventProcessorConfiguration,
                                          PooledStreamingEventProcessorConfiguration> customization,
                                  Function<Configuration, Set<QualifiedName>> eventNames) {
        exposures.add(new ExposureDefinition(
                Objects.requireNonNull(processorName, "The processorName must not be null."),
                Objects.requireNonNull(sinkName, "The sinkName must not be null."),
                eventNames,
                Objects.requireNonNull(customization, "The customization must not be null.")
        ));
        return this;
    }

    private void requireUnique(String name) {
        Objects.requireNonNull(name, "The name must not be null.");
        if (names().contains(name)) {
            throw nameTaken(name);
        }
    }

    private List<String> names() {
        List<String> names = new ArrayList<>(sinks.keySet());
        streamableSources.forEach(source -> names.add(source.name()));
        subscribableSources.forEach(source -> names.add(source.name()));
        return names;
    }

    private static AxonConfigurationException nameTaken(String name) {
        return new AxonConfigurationException("A Kafka sink or source named [" + name + "] is already configured.");
    }

    /**
     * Registers the sinks and sources of this connector with the given {@code configurer}, as
     * {@link #enhance(ComponentRegistry)} does. Use this method rather than registering the connector as a
     * {@link ConfigurationEnhancer}, so that each connector of an application is registered.
     *
     * @param configurer the configurer of the application
     * @param <C>        the type of configurer
     * @return the given {@code configurer}, for chaining
     * @throws AxonConfigurationException if a sink or source of another connector has the name of one of this
     *                                    connector's sinks and sources
     */
    public <C extends ApplicationConfigurer> C registerWith(C configurer) {
        Objects.requireNonNull(configurer, "The configurer must not be null.")
               .componentRegistry(this::enhance);
        return configurer;
    }

    /**
     * {@inheritDoc}
     *
     * @throws AxonConfigurationException if a sink or source of another connector has the name of one of this
     *                                    connector's sinks and sources
     */
    @Override
    public void enhance(ComponentRegistry registry) {
        List<String> names = names();
        for (String name : names) {
            if (registry.hasComponent(EventSink.class, name)
                    || registry.hasComponent(StreamableEventSource.class, name)
                    || registry.hasComponent(SubscribableEventSource.class, name)) {
                throw nameTaken(name);
            }
        }
        Clients clients = new Clients(clientFactory, codec, legacyFormat);
        Set<String> exposingSinks = exposures.stream().map(ExposureDefinition::sinkName).collect(Collectors.toSet());
        ShutdownModule shutdown = new ShutdownModule("KafkaConnector" + names);
        sinks.values().forEach(definition -> definition.register(
                registry,
                clients,
                shutdown,
                exposingSinks.contains(definition.name()) ? KafkaConnector::keyingByAggregate : UnaryOperator.identity()
        ));
        streamableSources.forEach(definition -> definition.register(registry, clients, shutdown));
        Map<String, Supplier<KafkaSourceStatus>> statuses = new LinkedHashMap<>();
        subscribableSources.forEach(definition -> statuses.put(definition.name(),
                                                               definition.register(registry, clients, shutdown)));
        if (!names.isEmpty()) {
            registry.registerModule(shutdown);
        }
        // Every connector adds the status of its own subscribable sources to the one status component.
        registry.registerIfNotPresent(KafkaConnectorStatus.class, config -> new KafkaConnectorStatus(Map.of()));
        if (!statuses.isEmpty()) {
            registry.registerDecorator(KafkaConnectorStatus.class, 0,
                                       (config, name, status) -> status.including(statuses));
        }
        exposures.forEach(exposure -> registerExposure(registry, exposure));
    }

    /**
     * Keys the events that an exposure processor publishes through the sink by the identifier of the aggregate they
     * belong to, and other events with the sink's own record key resolver.
     */
    private static KafkaEventSinkConfiguration keyingByAggregate(KafkaEventSinkConfiguration configuration) {
        return configuration.withRecordKeyResolver(
                ExposingEventHandlingComponent.keyingByAggregate(configuration.recordKeyResolver())
        );
    }

    private void registerExposure(ComponentRegistry registry, ExposureDefinition exposure) {
        if (!sinks.containsKey(exposure.sinkName())) {
            throw new AxonConfigurationException("Events are exposed through Kafka sink [" + exposure.sinkName()
                                                         + "], but no sink with that name is configured.");
        }
        registry.registerModule(
                EventProcessorModule.pooledStreaming(exposure.processorName())
                                    .eventHandlingComponents(components -> components.declarative(
                                            exposure.processorName(),
                                            config -> new ExposingEventHandlingComponent(
                                                    exposure.processorName(),
                                                    config.getComponent(EventSink.class, exposure.sinkName()),
                                                    exposure.eventNames().apply(config)
                                            )
                                    ))
                                    // Never republish history by accident: start at the end of the event store.
                                    .customized((config, processor) -> exposure.customization().apply(
                                            config,
                                            processor.initialToken(source -> source.latestToken(null))
                                    ))
                                    .build()
        );
    }
}

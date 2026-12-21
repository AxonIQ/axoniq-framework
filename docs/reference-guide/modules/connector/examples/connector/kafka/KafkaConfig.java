/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package connector.kafka;

import connector.kafka.ParcelEvents.ParcelDispatched;
import io.axoniq.framework.kafka.codec.CloudEventKafkaEventCodec;
import io.axoniq.framework.kafka.codec.KafkaEventCodec;
import io.axoniq.framework.kafka.common.TopicSubscription;
import io.axoniq.framework.kafka.configuration.KafkaConnector;
import io.axoniq.framework.kafka.configuration.KafkaConnectorStatus;
import io.axoniq.framework.kafka.publishing.ConfirmationMode;
import io.axoniq.framework.kafka.publishing.RecordKeyResolver;
import io.axoniq.framework.kafka.publishing.TopicResolver;
import io.axoniq.framework.kafka.subscribing.FailedRecordPolicy;
import io.axoniq.framework.kafka.subscribing.KafkaSourceStatus;
import org.apache.kafka.clients.CommonClientConfigs;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.configuration.EventSourcingConfigurer;
import org.axonframework.messaging.core.SubscribableEventSource;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorModule;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventstreaming.StreamableEventSource;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * The Configuration API samples of the Kafka connector pages.
 */
public class KafkaConfig {

    public AxonConfiguration configure() {
        // tag::connector[]
        KafkaConnector kafka =
                KafkaConnector.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"))
                              .sink("outbound", TopicResolver.fixed("parcels"), // <1>
                                    (config, sink) -> sink
                                            .withRecordKeyResolver(RecordKeyResolver.fromMetadata("parcelId"))
                                            .withConfirmationMode(ConfirmationMode.TRANSACTIONAL)
                                            .withTransactionalIdPrefix("shipping-1-"))
                              .streamableSource("parcel-stream", TopicSubscription.topics("parcels")) // <2>
                              .subscribableSource("parcel-group", TopicSubscription.topics("parcels"), "billing", // <3>
                                                  (config, source) -> source
                                                          .withConsumerCount(4)
                                                          .withFailedRecordPolicy(
                                                                  FailedRecordPolicy.SKIP
                                                          ));
        // end::connector[]

        // tag::processors[]
        EventSourcingConfigurer configurer = kafka.registerWith(EventSourcingConfigurer.create());
        configurer.messaging(messaging -> messaging.eventProcessing(processing -> processing
                          .pooledStreaming(pooled -> pooled.processor( // <1>
                                  EventProcessorModule.pooledStreaming("parcel-projection")
                                                      .eventHandlingComponents(components -> components.autodetected(
                                                              "parcel-projection", config -> new ParcelProjection()))
                                                      .customized((config, processor) -> processor
                                                              .eventSource(config.getComponent(
                                                                      StreamableEventSource.class, "parcel-stream"))
                                                              .initialSegmentCount(4))
                          ))
                          .subscribing(subscribing -> subscribing.processor( // <2>
                                  EventProcessorModule.subscribing("billing")
                                                      .eventHandlingComponents(components -> components.autodetected(
                                                              "billing", config -> new ParcelProjection()))
                                                      .customized((config, processor) -> processor
                                                              .eventSource(config.getComponent(
                                                                      SubscribableEventSource.class, "parcel-group")))
                          ))
                          .pooledStreaming(pooled -> pooled.processor( // <3>
                                  EventProcessorModule.pooledStreaming("parcel-publisher")
                                                      .eventHandlingComponents(components -> components.autodetected(
                                                              "parcel-publisher",
                                                              config -> new ParcelPublisher()))
                                                      .notCustomized()
                          ))
                  ));
        // end::processors[]
        return configurer.build();
    }

    public KafkaConnector exposeEvents() {
        // tag::expose[]
        return KafkaConnector.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"))
                             .sink("outbound", TopicResolver.fixed("parcels"))
                             .exposeEvents("parcel-exposure", "outbound", ParcelDispatched.class);
        // end::expose[]
    }

    public KafkaConnector exposeFromBeginning(KafkaConnector connector) {
        // tag::expose-from-beginning[]
        return connector.exposeEvents("parcel-exposure", "outbound", List.of(ParcelDispatched.class),
                                      (config, processor) -> processor.initialToken(
                                              source -> source.firstToken(null)
                                      ));
        // end::expose-from-beginning[]
    }

    public MessagingConfigurer lifecycleTimeout() {
        // tag::lifecycle-timeout[]
        return MessagingConfigurer.create()
                                  .lifecycleRegistry(lifecycle -> lifecycle.registerLifecyclePhaseTimeout(
                                          30, TimeUnit.SECONDS
                                  ));
        // end::lifecycle-timeout[]
    }

    public void status(Configuration configuration) {
        // tag::status[]
        KafkaConnectorStatus status = configuration.getComponent(KafkaConnectorStatus.class);
        if (status.source("parcel-group").orElseThrow() instanceof KafkaSourceStatus.Failed failed) {
            // alert, using failed.cause()
        }
        // end::status[]
    }

    public KafkaConnector recordKeys() {
        // tag::record-key[]
        return KafkaConnector.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"))
                             .sink("outbound", TopicResolver.fixed("parcels"),
                                   (config, sink) -> sink.withRecordKeyResolver(
                                           (event, context) -> event.payload() instanceof ParcelDispatched parcel
                                                   ? parcel.parcelId()
                                                   : null
                                   ));
        // end::record-key[]
    }

    public KafkaConnector batches() {
        // tag::batch[]
        return KafkaConnector.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"))
                             .subscribableSource("parcel-group", TopicSubscription.topics("parcels"), "billing",
                                                 (config, source) -> source.withMaxBatchSize(100));
        // end::batch[]
    }

    public AxonConfiguration severalConnectors() {
        // tag::several-connectors[]
        EventSourcingConfigurer configurer = EventSourcingConfigurer.create();
        KafkaConnector.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "shipping-kafka:9092"))
                      .sink("outbound", TopicResolver.fixed("parcels"))
                      .registerWith(configurer);
        KafkaConnector.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "billing-kafka:9092"))
                      .subscribableSource("invoice-group", TopicSubscription.topics("invoices"), "shipping")
                      .registerWith(configurer);
        // end::several-connectors[]
        return configurer.build();
    }

    public KafkaConnector legacyFormat() {
        // tag::legacy[]
        return KafkaConnector.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"))
                             .enableLegacyFormat()
                             .streamableSource("parcel-stream", TopicSubscription.topics("parcels"));
        // end::legacy[]
    }

    public KafkaConnector cloudEvents() {
        // tag::cloudevents[]
        return KafkaConnector.create(Map.of(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092"))
                             .codec(config -> new CloudEventKafkaEventCodec(config.getComponent(EventConverter.class),
                                                                            URI.create("/shipping")))
                             .streamableSource("parcel-stream", TopicSubscription.topics("parcels"));
        // end::cloudevents[]
    }

    public void codecComponent(EventSourcingConfigurer configurer) {
        // tag::codec-component[]
        configurer.componentRegistry(registry -> registry.registerComponent(
                KafkaEventCodec.class,
                config -> new CloudEventKafkaEventCodec(config.getComponent(EventConverter.class),
                                                       URI.create("/shipping"))
        ));
        // end::codec-component[]
    }
}

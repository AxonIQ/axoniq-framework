/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.workflow.configuration.AbstractEventSourcedEntityRepositoryTestBase.TestContext;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.ExecuteStepDefinition;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.retry.RetryPolicy;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.payload.CombineGlobalAndLocalPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.configuration.EventSourcingConfigurer;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Restarts the default {@link WorkflowConfigurer} wiring after another application published start events while it was
 * down, and checks that each workflow they start runs its body and its step once, including the workflow of the event
 * that completes the catch-up.
 *
 * @author Mateusz Nowak
 */
class WorkflowConfigurerStartOnCatchUpTest {

    private static final String MODULE = "start-on-catch-up";

    private final EventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final List<AxonConfiguration> configurations = new ArrayList<>();
    private final AtomicInteger bodyRuns = new AtomicInteger();
    private final AtomicInteger charges = new AtomicInteger();

    @AfterEach
    void tearDown() {
        configurations.forEach(AxonConfiguration::shutdown);
    }

    @Nested
    class StartEventsPublishedWhileTheApplicationWasDown {

        @ParameterizedTest
        @ValueSource(ints = {1, 10})
        void runTheirWorkflowsOnce(int batchSize) {
            // given: the last start event completes the catch-up, alone or with the others in its batch
            runAndStopAfterStoringAToken(batchSize);
            var publisher = publisher();
            publish(publisher, "start");
            publish(publisher, "start");
            publish(publisher, "start");

            // when
            startWorkflowApplication(batchSize);

            // then
            awaitRunsOnce(3);
        }
    }

    private void awaitRunsOnce(int workflows) {
        await().atMost(5, TimeUnit.SECONDS).until(() -> charges.get() >= workflows);
        // A second run of a body starts next to the first one, so give it time to show up.
        await().pollDelay(Duration.ofMillis(500)).until(() -> true);
        assertThat(bodyRuns).as("runs of the workflow body").hasValue(workflows);
        assertThat(charges).as("runs of the charge step").hasValue(workflows);
    }

    private void runAndStopAfterStoringAToken(int batchSize) {
        var application = startWorkflowApplication(batchSize);
        publish(application, "unrelated");
        var head = storageEngine.latestToken().orTimeout(5, TimeUnit.SECONDS).join();
        await().atMost(5, TimeUnit.SECONDS).until(() -> {
            var stored = application.getComponent(UnitOfWorkFactory.class)
                                    .create("read-token")
                                    .executeWithResult(ctx -> tokenStore.fetchToken(MODULE, 0, ctx))
                                    .orTimeout(5, TimeUnit.SECONDS)
                                    .join();
            return stored != null && stored.covers(head);
        });
        application.shutdown();
    }

    private AxonConfiguration startWorkflowApplication(int batchSize) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> ctx -> {
                                               bodyRuns.incrementAndGet();
                                               ctx.awaitExecute(chargeStep());
                                           })
                                           .workflowName(MODULE)
                                           .on(c -> EventConditions.fromQualifiedName(new QualifiedName("start")))
                                           .notCustomized()
                                   )
                                   .processorConfiguration(pc -> pc.initialSegmentCount(1).batchSize(batchSize))
                                   .contextFactory(c -> TestContext::new);
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(EventStorageEngine.class, cfg -> storageEngine)
                .registerComponent(TokenStore.class, cfg -> tokenStore)
                .registerModule(module));
        return started(configurer.build());
    }

    /**
     * Another application on the same event store, without workflows.
     */
    private AxonConfiguration publisher() {
        return started(EventSourcingConfigurer.create()
                                              .registerEventStorageEngine(c -> storageEngine)
                                              .build());
    }

    private AxonConfiguration started(AxonConfiguration configuration) {
        configurations.add(configuration);
        configuration.start();
        return configuration;
    }

    private ExecuteStepDefinition chargeStep() {
        return new ExecuteStepDefinition(
                new PrimitiveMetadata("charge", DefaultEventNameCustomizer.Builder.defaults()),
                Map.of(),
                (processingContext, payload) -> {
                    charges.incrementAndGet();
                    return Map.of("charge", "done");
                },
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, CombineGlobalAndLocalPayloadReducer.INSTANCE),
                new Timing(Duration.ofMinutes(5)),
                RetryPolicy.NONE
        );
    }

    private static void publish(AxonConfiguration configuration, String eventName) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", "order-1"));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
    }
}

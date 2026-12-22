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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;

/**
 * Probe: prints how often each workflow of a backlog runs its body after a restart, per place of its start event in the
 * backlog and per batch size. Prints only, it asserts nothing.
 */
class WorkflowStartedTwiceMatrixProbeTest {

    private static final String MODULE = "start-on-catch-up";

    private final EventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    private final InMemoryTokenStore tokenStore = new InMemoryTokenStore();
    private final List<AxonConfiguration> configurations = new ArrayList<>();
    private final List<String> runs = new CopyOnWriteArrayList<>();
    private final AtomicInteger charges = new AtomicInteger();

    @ParameterizedTest
    @CsvSource({
            "start,1", "start unrelated,1", "start start,1", "start unrelated,10", "start start start,10",
            "start 15*unrelated,10", "live,1"
    })
    void printsTheRunsOfEveryWorkflow(String backlog, int batchSize) {
        var outcomes = new ArrayList<String>();
        for (int round = 0; round < 5; round++) {
            var probe = new WorkflowStartedTwiceMatrixProbeTest();
            outcomes.add(probe.run(backlog, batchSize));
        }
        System.out.println("MATRIX batch=" + batchSize + " backlog=[" + backlog + "] " + outcomes);
    }

    private String run(String backlog, int batchSize) {
        var publisher = publisher();
        storeTokenOfAnEarlierRun(publisher);
        var stored = position();
        var starts = new ArrayList<String>();
        var live = backlog.equals("live");
        if (!live) {
            for (var part : backlog.split(" ")) {
                if (part.equals("start")) {
                    starts.add(publish(publisher, "start") + "@" + position());
                } else {
                    var times = part.contains("*") ? Integer.parseInt(part.split("[*]")[0]) : 1;
                    for (int i = 0; i < times; i++) {
                        publish(publisher, "unrelated");
                    }
                }
            }
        }
        var head = position();
        startWorkflowApplication(batchSize);
        if (live) {
            await().pollDelay(Duration.ofMillis(300)).until(() -> true);
            starts.add(publish(publisher, "start") + "@" + position());
        }
        await().pollDelay(Duration.ofMillis(900)).until(() -> true);
        var result = new StringBuilder("stored=" + stored + " head=" + head);
        starts.forEach(start -> result.append(" start@").append(start.split("@")[1]).append("=")
                                      .append(java.util.Collections.frequency(runs, start.split("@")[0])).append("x"));
        configurations.forEach(configuration -> CompletableFuture.runAsync(configuration::shutdown));
        return result.toString();
    }

    private String position() {
        return String.valueOf(storageEngine.latestToken().orTimeout(5, TimeUnit.SECONDS).join().position().orElse(-1));
    }

    /**
     * Stores the token an earlier run would leave. It does not run one, because the in-memory event store of Axon
     * Framework 5.4.x keeps calling a processor that was shut down.
     */
    private void storeTokenOfAnEarlierRun(AxonConfiguration publisher) {
        publish(publisher, "unrelated");
        var head = storageEngine.latestToken().orTimeout(5, TimeUnit.SECONDS).join();
        publisher.getComponent(UnitOfWorkFactory.class)
                 .create("store-token")
                 .executeWithResult(ctx -> tokenStore.initializeTokenSegments(MODULE, 1, head, ctx))
                 .orTimeout(5, TimeUnit.SECONDS)
                 .join();
    }

    private AxonConfiguration startWorkflowApplication(int batchSize) {
        var module = WorkflowModule.configure(MODULE, TestContext.class)
                                   .definition(d -> d
                                           .declarative(c -> ctx -> {
                                               runs.add(ctx.workflowId());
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

    private static String publish(AxonConfiguration configuration, String eventName) {
        var event = new GenericEventMessage(new MessageType(eventName), Map.of("orderId", "order-1"));
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish-" + eventName)
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(5, TimeUnit.SECONDS)
                     .join();
        return event.identifier();
    }
}

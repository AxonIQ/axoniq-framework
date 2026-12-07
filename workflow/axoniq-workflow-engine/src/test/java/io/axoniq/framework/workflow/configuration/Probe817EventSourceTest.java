/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import io.axoniq.framework.messaging.eventstreaming.MultiStreamableEventSource;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.StorageEngineBackedEventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventstreaming.StreamableEventSource;
import org.awaitility.core.ConditionTimeoutException;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Probes a node that dies after it started a workflow and before it stored the token past the start event, for a
 * workflow processor that reads the event store alone, and for one that reads it together with a second source through
 * a {@link MultiStreamableEventSource}, whose token position is the sum of the positions of its sources. Runs without a
 * workflow index, so it also compiles on the base of PR 817; a subclass adds the index.
 */
class Probe817EventSourceTest extends Probe817Support {

    // The second source of the workflow processor: the events of another context.
    private final EventStore otherContext = new StorageEngineBackedEventStore(new InMemoryEventStorageEngine(),
                                                                              new SimpleEventBus(),
                                                                              event -> Set.of());
    private boolean multiSource;

    String variant() {
        return "no-index";
    }

    @BeforeAll
    static void logClaims() throws ReflectiveOperationException {
        // Prints "Claimed segment ... read from position N": where the tail of a claim started. The logging backend
        // is a runtime dependency of the tests, hence the reflection.
        var logger = org.slf4j.LoggerFactory.getLogger(
                "io.axoniq.framework.workflow.runtime.execution.WorkflowEngineIndexSupport"
        );
        report("B logger backend: " + logger.getClass().getName());
        var level = Class.forName("org.apache.logging.log4j.Level");
        Class.forName("org.apache.logging.log4j.core.config.Configurator")
             .getMethod("setLevel", String.class, level)
             .invoke(null, logger.getName(), level.getField("DEBUG").get(null));
    }

    /**
     * With a multi-source, registers it as the {@link StreamableEventSource} of the application, which the workflow
     * processor then reads and the workflow engine takes the head of the stream from.
     */
    @Override
    void configure(WorkflowConfigurer configurer) {
        if (multiSource) {
            configurer.componentRegistry(cr -> cr.registerComponent(
                    StreamableEventSource.class,
                    cfg -> MultiStreamableEventSource.combining("workflows", cfg.getComponent(EventStore.class))
                                                     .and("otherContext", otherContext)
                                                     .comparingTimestamps()
            ));
        }
    }

    @Test
    void eventStoreAsTheOnlySource() {
        crashAfterAStartThatNoStoredTokenCovers("event store only", 0);
    }

    @Test
    void multiSourceWithoutEventsFromTheOtherSource() {
        multiSource = true;
        crashAfterAStartThatNoStoredTokenCovers("multi-source, 0 events from the other source", 0);
    }

    @Test
    void multiSourceWithEventsFromTheOtherSource() {
        multiSource = true;
        crashAfterAStartThatNoStoredTokenCovers("multi-source, 50 events from the other source", 50);
    }

    private void crashAfterAStartThatNoStoredTokenCovers(String source, int eventsFromTheOtherSource) {
        // given: a node that consumed the events of the other source, started a workflow, and stopped cleanly
        var stopped = start();
        for (int i = 0; i < eventsFromTheOtherSource; i++) {
            publishToTheOtherContext(stopped, "other-" + i);
        }
        var first = startWaitingWorkflow(stopped, "start", "order-1");
        await().pollDelay(Duration.ofSeconds(1)).until(() -> true);
        stopped.shutdown();

        // when: the next node stores a token, starts a second workflow within its checkpoint interval of 10 minutes,
        // and dies before it stores a token past that start
        checkpointInterval = 600_000;
        var crashed = start();
        publish(crashed, "paid", "order-none");
        await().pollDelay(Duration.ofSeconds(2)).until(() -> true);
        var storedBeforeTheStart = storedTokens.get();
        var second = startWaitingWorkflow(crashed, "start", "order-2");
        await().pollDelay(Duration.ofSeconds(1)).until(() -> true);
        var storedSinceTheStart = storedTokens.get() - storedBeforeTheStart;
        frozen.set(true);
        crashed.shutdown();
        frozen.set(false);
        var chargesBeforeTheRestart = charges("order-2");
        checkpointInterval = 0;
        var restarted = start();
        await().pollDelay(Duration.ofSeconds(3)).until(() -> true);

        // then
        var inMemory = inMemory(restarted, MODULE, second);
        var sourcedRunningWorkflows = invocations("loadRunningWorkflows");
        publish(restarted, "paid", "order-2");
        var status = statusAfterPayment(restarted, second);
        var events = storedEvents().stream().filter(event -> event.contains(second)).toList();
        report("B [" + variant() + "] " + source + ": tokens stored between the start of the second workflow and "
                       + "the crash=" + storedSinceTheStart + ", refused at the crash=" + refusedTokens.get());
        report("B [" + variant() + "] " + source + ": second workflow in memory after the restart=" + inMemory
                       + ", claims sourced the running workflows " + sourcedRunningWorkflows + " time(s)"
                       + ", charge of order-2 ran " + chargesBeforeTheRestart + " time(s) before and "
                       + charges("order-2") + " time(s) in total"
                       + ", status after its paid event=" + status
                       + ", first workflow in memory=" + inMemory(restarted, MODULE, first));
        events.forEach(event -> report("B [" + variant() + "] " + source + ":   event " + event));
        assertThat(charges("order-2")).as("charges of order-2").isEqualTo(1);
        assertThat(status).isEqualTo(WorkflowStatus.COMPLETED);
    }

    private WorkflowStatus statusAfterPayment(AxonConfiguration node, String workflowId) {
        try {
            awaitWorkflowStatus(node, workflowId, WorkflowStatus.COMPLETED);
        } catch (ConditionTimeoutException e) {
            // Reported as the status the workflow is left in.
        }
        return durableState(node, workflowId).workflowStatus();
    }

    private void publishToTheOtherContext(AxonConfiguration node, String orderId) {
        var event = new GenericEventMessage(new MessageType("paid"), Map.of("orderId", orderId));
        node.getComponent(UnitOfWorkFactory.class)
            .create("publish-other-context")
            .executeWithResult(ctx -> otherContext.publish(ctx, event))
            .orTimeout(5, TimeUnit.SECONDS)
            .join();
    }
}

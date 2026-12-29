/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import io.axoniq.framework.axonserver.connector.configuration.AxonServerConfigurationEnhancer;
import io.axoniq.framework.workflow.configuration.WorkflowConfigurer;
import io.axoniq.framework.workflow.configuration.WorkflowModule;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.dsl.simple.SimpleWorkflowContext;
import io.axoniq.framework.workflow.dsl.simple.SimpleWorkflowContextFactory;
import io.axoniq.framework.workflow.history.inmemory.InMemoryWorkflowHistoryRepository;
import io.axoniq.framework.workflow.history.inmemory.MutableWorkflowHistoryRepository;
import io.axoniq.framework.workflow.annotation.Workflow;
import io.axoniq.framework.workflow.runtime.api.execution.context.Version;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEventTagResolver;
import io.axoniq.framework.workflow.runtime.execution.payload.CombineGlobalAndLocalPayloadReducer;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.GenericTaggedEventMessage;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.messaging.eventstreaming.Tag;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static io.axoniq.framework.workflow.dsl.api.EventAssociationsUtils.equalsTo;
import static io.axoniq.framework.workflow.runtime.association.Associations.associate;
import static io.axoniq.framework.workflow.runtime.association.PayloadPropertyValueRetriever.payloadProperty;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Replay simulation test.
 *
 * @author Simon Zambrovski
 */
class WorkflowReplayPreparedStateTest {

    private static Map<String, @Nullable Object> payload(String id, String mode) {
        var payload = new LinkedHashMap<String, @Nullable Object>();
        payload.put("id", id);
        payload.put("mode", mode);
        return payload;
    }

    @Test
    void restoresOnlyEarliestStillRunningWorkflow() {
        var prepared = new PreparedState();
        prepared.appendWarmupEvents();
        prepared.appendStartReplayWorkflowEvent("first", "wait");
        prepared.appendWorkflowStarted("first", payload("first", "wait"));
        prepared.appendStepStarted("first", "waitForResume");
        prepared.appendStartReplayWorkflowEvent("second", "complete");
        prepared.appendWorkflowStarted("second", payload("second", "complete"));
        prepared.appendWorkflowCompleted("second");
        prepared.seedProcessorToken(prepared.tokenAt(1));

        var executedWorkflowIds = new CopyOnWriteArrayList<String>();
        try (var app = prepared.startApp(executedWorkflowIds)) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(app.workflowIds()).containsExactly("first");
                assertThat(executedWorkflowIds).containsExactly("first");
            });

            app.publish(new ResumeReplayWorkflowEvent("first"));

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(app.workflowIds()).isEmpty();
                assertThat(executedWorkflowIds).containsExactly("first");
            });
        }
    }

    @Test
    void restoresNextRunningWorkflowAfterEarlierWorkflowAlreadyCompleted() {
        var prepared = new PreparedState();
        prepared.appendWarmupEvents();
        prepared.appendStartReplayWorkflowEvent("first", "complete");
        prepared.appendWorkflowStarted("first", payload("first", "complete"));
        prepared.appendWorkflowCompleted("first");
        prepared.appendStartReplayWorkflowEvent("second", "wait");
        prepared.appendWorkflowStarted("second", payload("second", "wait"));
        prepared.appendStepStarted("second", "waitForResume");
        prepared.seedProcessorToken(prepared.tokenAt(4));

        var executedWorkflowIds = new CopyOnWriteArrayList<String>();
        try (var app = prepared.startApp(executedWorkflowIds)) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(app.workflowIds()).containsExactly("second");
                assertThat(executedWorkflowIds).containsExactly("second");
            });

            app.publish(new ResumeReplayWorkflowEvent("second"));

            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(app.workflowIds()).isEmpty();
                assertThat(executedWorkflowIds).containsExactly("second");
            });
        }
    }

    @Test
    void restoredWaitingWorkflowConsumesReplayBacklogEventDuringCatchUp() {
        var prepared = new PreparedState();
        prepared.appendWarmupEvents();
        prepared.appendStartReplayWorkflowEvent("first", "wait");
        prepared.appendWorkflowStarted("first", payload("first", "wait"));
        prepared.appendStepStarted("first", "waitForResume");
        prepared.appendResumeReplayWorkflowEvent("first");
        prepared.seedProcessorToken(prepared.tokenAt(1));

        var executedWorkflowIds = new CopyOnWriteArrayList<String>();
        try (var app = prepared.startApp(executedWorkflowIds)) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(app.workflowIds()).isEmpty();
                assertThat(executedWorkflowIds).containsExactly("first");
                assertThat(app.history("first"))
                        .hasValueSatisfying(history -> {
                            assertThat(history.state().workflowStatus()).isEqualTo(WorkflowStatus.COMPLETED);
                            assertThat(history.state().payload()).containsEntry("resumed", true);
                        });
            });
        }
    }

    @Test
    void restoredWaitingWorkflowTriggersTimeoutAfterStartup() {
        var prepared = new PreparedState();
        prepared.appendWarmupEvents();
        prepared.appendStartReplayWorkflowEvent("first", "wait-timeout");
        prepared.appendWorkflowStarted("first", payload("first", "wait-timeout"));
        prepared.appendStepStarted("first", "waitForResume", Duration.ofMillis(200));
        prepared.seedProcessorToken(prepared.tokenAt(1));

        var executedWorkflowIds = new CopyOnWriteArrayList<String>();
        try (var app = prepared.startApp(executedWorkflowIds)) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(app.workflowIds()).isEmpty();
                assertThat(executedWorkflowIds).containsExactly("first");
                assertThat(app.history("first"))
                        .hasValueSatisfying(history -> {
                            assertThat(history.state().workflowStatus()).isEqualTo(WorkflowStatus.FAILED);
                            assertThat(history.state().getStep("waitForResume").status()).isEqualTo(
                                    StepStatus.TIMED_OUT
                            );
                        });
            });
        }
    }

    @Test
    void restoredWorkflowStartsWhenOnlyOtherSegmentsReceiveEventsAfterTheStoredToken() {
        // given: "quiet" waits in segment 0, and every event after the stored token belongs to segment 1
        assertThat(new Segment(0, 1).matches("quiet")).isTrue();
        assertThat(new Segment(1, 1).matches("busy")).isTrue();
        var prepared = new PreparedState();
        prepared.appendWarmupEvents();
        prepared.appendStartReplayWorkflowEvent("quiet", "wait");
        prepared.appendWorkflowStarted("quiet", payload("quiet", "wait"));
        prepared.appendStepStarted("quiet", "waitForResume");
        prepared.appendWorkflowStarted("busy", payload("busy", "complete"));
        prepared.appendWorkflowCompleted("busy");
        prepared.seedProcessorToken(prepared.tokenAt(4), 2);

        var executedWorkflowIds = new CopyOnWriteArrayList<String>();
        try (var app = prepared.startApp(executedWorkflowIds)) {
            // when / then: segment 0 handles no event after the stored token, and still starts "quiet"
            await().atMost(Duration.ofSeconds(20)).untilAsserted(
                    () -> assertThat(executedWorkflowIds).containsExactly("quiet")
            );
        }
    }

    @Test
    void newWorkflowStartsWhenOnlyOtherSegmentsReceiveEventsAfterItsStartEvent() {
        // given: the start event of "quiet" lies in the backlog of segment 0, and every later event belongs to
        // segment 1
        assertThat(new Segment(0, 1).matches("quiet")).isTrue();
        assertThat(new Segment(1, 1).matches("busy")).isTrue();
        var prepared = new PreparedState();
        prepared.appendWarmupEvents();
        prepared.appendStartReplayWorkflowEvent("quiet", "complete");
        prepared.appendWorkflowStarted("busy", payload("busy", "complete"));
        prepared.appendWorkflowCompleted("busy");
        prepared.seedProcessorToken(prepared.tokenAt(1), 2);

        var executedWorkflowIds = new CopyOnWriteArrayList<String>();
        try (var app = prepared.startApp(executedWorkflowIds)) {
            // when / then: segment 0 creates "quiet" from its backlog and runs it without a later event
            await().atMost(Duration.ofSeconds(20)).untilAsserted(
                    () -> assertThat(executedWorkflowIds).containsExactly("quiet")
            );
        }
    }

    @Test
    void newWorkflowRunsOnceWhenItsStartEventIsTheLastEventOfTheBacklog() {
        // given
        var prepared = new PreparedState();
        prepared.appendWarmupEvents();
        prepared.appendStartReplayWorkflowEvent("last", "complete");
        prepared.seedProcessorToken(prepared.tokenAt(1));

        var executedWorkflowIds = new CopyOnWriteArrayList<String>();
        try (var app = prepared.startApp(executedWorkflowIds)) {
            // when / then
            await().atMost(Duration.ofSeconds(20)).until(() -> !executedWorkflowIds.isEmpty());
            await().during(Duration.ofSeconds(1)).atMost(Duration.ofSeconds(5)).untilAsserted(
                    () -> assertThat(executedWorkflowIds).containsExactly("last")
            );
        }
    }

    @Test
    void doesNotRestoreAnyWorkflowWhenProcessorTokenIsLatestTrackingToken() {
        var prepared = new PreparedState();
        prepared.appendWarmupEvents();
        prepared.appendStartReplayWorkflowEvent("only", "complete");
        prepared.appendWorkflowStarted("only", payload("only", "complete"));
        prepared.appendWorkflowCompleted("only");
        prepared.seedProcessorToken(prepared.latestToken());

        var executedWorkflowIds = new CopyOnWriteArrayList<String>();
        try (var app = prepared.startApp(executedWorkflowIds)) {
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(app.workflowIds()).isEmpty();
                assertThat(executedWorkflowIds).isEmpty();
            });
        }
    }

    @Test
    void replayToleratesStepEventsOfCompletedWorkflowBehindSafePoint() {
        var prepared = new PreparedState();
        prepared.appendWarmupEvents();
        prepared.appendStartReplayWorkflowEvent("first", "wait");
        prepared.appendWorkflowStarted("first", payload("first", "wait"));   // idx 3: before safe point
        prepared.appendStartReplayWorkflowEvent("second", "wait");           // idx 4: safe point
        prepared.appendWorkflowStarted("second", payload("second", "wait"));
        prepared.appendStepStarted("second", "waitForResume");
        prepared.appendStepStarted("first", "waitForResume");                // idx 7: step event, no definitionId
        prepared.appendWorkflowCompleted("first");
        prepared.seedProcessorToken(prepared.tokenAt(1));// idx 8: first is terminal

        var executedWorkflowIds = new CopyOnWriteArrayList<String>();
        try (var app = prepared.startApp(executedWorkflowIds)) {
            // Getting past token 7 proves the projector tolerated the metadata-less step event.
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
                assertThat(app.workflowIds()).containsExactly("second");
                assertThat(executedWorkflowIds).containsExactly("second");
            });
        }
    }

    private static final class PreparedState {

        private static final String MODULE_NAME = "replay-prepared-state";

        private final EventStorageEngine eventStorageEngine = new InMemoryEventStorageEngine();
        private final JacksonConverter eventConverter = new JacksonConverter();
        private final TokenStore processingTokenStore = new InMemoryTokenStore();
        private final InMemoryWorkflowHistoryRepository historyRepository = new InMemoryWorkflowHistoryRepository();
        private final List<TrackingToken> appendedTokens = new ArrayList<>();

        private static Set<Tag> tagsFor(EventMessage eventMessage) {
            var tags = new LinkedHashSet<>(new WorkflowEventTagResolver().resolve(eventMessage));
            tags.add(Tag.of("type", eventMessage.type().qualifiedName().toString()));
            return Set.copyOf(tags);
        }

        private void appendWarmupEvents() {
            appendTypedPayloadEvent(IgnoredReplayWarmupEvent.class, Map.of("id", "warmup-1"));
            appendTypedPayloadEvent(IgnoredReplayWarmupEvent.class, Map.of("id", "warmup-2"));
        }

        private void appendStartReplayWorkflowEvent(String id, String mode) {
            appendTypedPayloadEvent(StartReplayWorkflowEvent.class, payload(id, mode));
        }

        private void appendResumeReplayWorkflowEvent(String id) {
            appendTypedPayloadEvent(ResumeReplayWorkflowEvent.class, Map.of("id", id));
        }

        private void appendTypedPayloadEvent(Class<?> payloadType, Map<String, @Nullable Object> payload) {
            appendEvent(new GenericEventMessage(new MessageType(payloadType), payload)
                                .withConverter(eventConverter));
        }

        private void appendWorkflowStarted(String workflowId, Map<String, @Nullable Object> payload) {
            appendEvent(new GenericEventMessage(
                    new MessageType("ReplayAwareWorkflowStarted"),
                    payload,
                    MetadataUtils.create(workflowId,
                                         WorkflowStatus.STARTED,
                                         VersionedType.of(new QualifiedName("ReplayAwareWorkflow"),
                                                          Version.DEFAULT_VERSION))
                                 .and(MetadataUtils.METADATA_KEY_MODIFY_PAYLOAD,
                                      CombineGlobalAndLocalPayloadReducer.NAME)
            ).withConverter(eventConverter));
        }

        private void appendWorkflowCompleted(String workflowId) {
            Metadata metadata = MetadataUtils.create(
                    workflowId,
                    WorkflowStatus.COMPLETED,
                    VersionedType.of(new QualifiedName("ReplayAwareWorkflow"), Version.DEFAULT_VERSION)
            );
            EventMessage workflowCompleted = new GenericEventMessage(
                    new MessageType("ReplayAwareWorkflowCompleted"),
                    Map.of(),
                    metadata
            ).withConverter(eventConverter);

            appendEvent(workflowCompleted);
        }

        /**
         * Appends the STARTED event of the workflow's wait for its {@link ResumeReplayWorkflowEvent}, shaped as the
         * engine writes it: marked as a wait, and naming the awaited event and its association, so the engine routes
         * the resume event to the waiting workflow.
         */
        private void appendStepStarted(String workflowId, String stepName) {
            appendStepStarted(workflowId, stepName, Duration.ofSeconds(60));
        }

        /**
         * Appends the STARTED event of a wait with the given timeout. A restored wait keeps the deadline this event
         * stores, so it must match the timeout the workflow waits with.
         */
        private void appendStepStarted(String workflowId, String stepName, Duration timeout) {
            var startTime = Instant.now();
            appendEvent(new GenericEventMessage(
                    new MessageType(stepName + "Started"),
                    Map.of("startTime", startTime,
                           "eventName", new MessageType(ResumeReplayWorkflowEvent.class).qualifiedName().toString(),
                           "associations", Set.of("payload:id=" + workflowId),
                           "timeoutTime", startTime.plus(timeout)),
                    MetadataUtils.markWaitForEventStep(MetadataUtils.create(workflowId, stepName, StepStatus.STARTED))
            ).withConverter(eventConverter));
        }

        private void appendEvent(EventMessage eventMessage) {
            eventStorageEngine.appendEvents(
                                      AppendCondition.none(),
                                      null,
                                      List.of(new GenericTaggedEventMessage<>(eventMessage, tagsFor(eventMessage)))
                              )
                              .join()
                              .commit()
                              .join();
            appendedTokens.add(eventStorageEngine.latestToken().join());
        }

        private void seedProcessorToken(TrackingToken token) {
            seedProcessorToken(token, 1);
        }

        private void seedProcessorToken(TrackingToken token, int segmentCount) {
            var unitOfWorkFactory = new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE);
            var segments = unitOfWorkFactory.create()
                                            .executeWithResult(ctx -> processingTokenStore.fetchSegments(MODULE_NAME,
                                                                                                         ctx))
                                            .orTimeout(5, TimeUnit.SECONDS)
                                            .join();
            unitOfWorkFactory.create()
                             .executeWithResult(ctx -> segments.isEmpty()
                                     ? processingTokenStore.initializeTokenSegments(MODULE_NAME,
                                                                                    segmentCount,
                                                                                    token,
                                                                                    ctx)
                                                           .thenApply(initialized -> (Object) initialized)
                                     : processingTokenStore.storeToken(token, MODULE_NAME, 0, ctx)
                                                           .thenApply(stored -> (Object) stored))
                             .orTimeout(5, TimeUnit.SECONDS)
                             .join();
        }

        private TrackingToken tokenAt(int index) {
            return appendedTokens.get(index);
        }

        private TrackingToken latestToken() {
            return appendedTokens.get(appendedTokens.size() - 1);
        }

        private WorkflowTestApp startApp(List<String> executedWorkflowIds) {
            var configurer = WorkflowConfigurer.create();
            var workflow = new ReplayAwareWorkflow(executedWorkflowIds);

            configurer.componentRegistry(r -> r.disableEnhancer(AxonServerConfigurationEnhancer.class))
                      .componentRegistry(cr -> cr
                              .registerComponent(EventStorageEngine.class, cfg -> eventStorageEngine)
                              .registerComponent(TokenStore.class, cfg -> processingTokenStore)
                              .registerModule(
                                      WorkflowModule.configure(MODULE_NAME, SimpleWorkflowContext.class)
                                                    .definition(d -> d.autodetected(c -> workflow))
                                                    .withHistory(cfg -> historyRepository)
                              ));

            return new WorkflowTestApp(configurer.start());
        }
    }

    private static final class WorkflowTestApp implements AutoCloseable {

        private final AxonConfiguration configuration;
        private final WorkflowEngine workflowEngine;
        private final EventSink eventSink;
        private final MessageTypeResolver messageTypeResolver;
        private final EventConverter eventConverter;

        private WorkflowTestApp(AxonConfiguration configuration) {
            this.configuration = configuration;
            this.workflowEngine = configuration.getComponents(WorkflowEngine.class)
                                               .get("WorkflowEngine[" + PreparedState.MODULE_NAME + "]");
            this.eventSink = configuration.getComponent(EventSink.class);
            this.messageTypeResolver = configuration.getComponent(MessageTypeResolver.class);
            this.eventConverter = configuration.getComponent(EventConverter.class);
        }

        private void publish(Object event) {
            var eventMessage = new GenericEventMessage(messageTypeResolver.resolveOrThrow(event), event)
                    .withConverter(eventConverter);
            eventSink.publish(null, eventMessage);
        }

        private List<String> workflowIds() {
            return workflowEngine.workflowExecutions().stream().map(
                    WorkflowExecution::workflowId
            ).sorted().toList();
        }

        private Optional<io.axoniq.framework.workflow.history.api.WorkflowHistory> history(String workflowId) {
            return configuration.getComponents(MutableWorkflowHistoryRepository.class)
                                .get("MutableWorkflowHistoryRepository[" + PreparedState.MODULE_NAME + "]")
                                .findById(workflowId)
                                .join();
        }

        @Override
        public void close() {
            workflowEngine.shutdown();
            configuration.shutdown();
        }
    }

    public static final class ReplayAwareWorkflow {

        private final List<String> executedWorkflowIds;

        public ReplayAwareWorkflow(List<String> executedWorkflowIds) {
            this.executedWorkflowIds = executedWorkflowIds;
        }

        @Workflow(
                workflowName = "ReplayAwareWorkflow",
                idProperty = "id",
                startOnEventClass = StartReplayWorkflowEvent.class
        )
        public void execute(SimpleWorkflowContext ctx) {
            executedWorkflowIds.add(ctx.workflowId());

            var mode = String.valueOf(ctx.workflowPayload().get("mode"));
            if ("wait".equals(mode) || "wait-timeout".equals(mode)) {
                var timeout = "wait-timeout".equals(mode) ? Duration.ofMillis(200) : Duration.ofSeconds(60);
                try {
                    ctx.awaitEvent(
                            "waitForResume",
                            ResumeReplayWorkflowEvent.class,
                            associate(payloadProperty("id"), equalsTo(ctx.workflowPayload().get("id"))),
                            step -> step.timeout(timeout)
                    );
                } catch (Throwable t) {
                    if ("wait-timeout".equals(mode)) {
                        ctx.fail(t);
                    }
                    throw t;
                }
                ctx.awaitModifyPayload("markResumed", payload -> {
                    Map<String, @Nullable Object> updated = new LinkedHashMap<>(payload);
                    updated.put("resumed", true);
                    return updated;
                });
                return;
            }

            ctx.awaitModifyPayload("completeImmediately", payload -> {
                Map<String, @Nullable Object> updated = new LinkedHashMap<>(payload);
                updated.put("completed", true);
                return updated;
            });
        }
    }

    record IgnoredReplayWarmupEvent(String id) {

    }

    record StartReplayWorkflowEvent(String id, String mode) {

    }

    record ResumeReplayWorkflowEvent(String id) {

    }
}

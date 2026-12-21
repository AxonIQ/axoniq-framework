/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import com.fasterxml.jackson.annotation.JsonAutoDetect;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.axoniq.framework.workflow.dsl.api.StepRetryInfo;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.WorkflowCancelledException;
import io.axoniq.framework.workflow.dsl.api.WorkflowContext;
import io.axoniq.framework.workflow.dsl.api.WorkflowError;
import io.axoniq.framework.workflow.dsl.api.WorkflowFailedException;
import io.axoniq.framework.workflow.dsl.api.WorkflowState;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.dsl.api.WorkflowStep;
import io.axoniq.framework.workflow.runtime.api.execution.context.Version;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowStatusChangeListener;
import io.axoniq.framework.workflow.runtime.execution.payload.PayloadReducerRegistry;
import io.axoniq.framework.workflow.runtime.util.FutureResolver;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import io.axoniq.framework.workflow.runtime.util.ProcessingContextUtils;
import io.axoniq.framework.workflow.runtime.util.WorkflowStateUtils;
import org.axonframework.common.TypeReference;
import org.axonframework.common.annotation.Internal;
import org.axonframework.common.configuration.ComponentNotFoundException;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.eventhandling.annotation.Event;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventstreaming.EventCriteria;
import org.axonframework.messaging.eventstreaming.Tag;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import static io.axoniq.framework.workflow.runtime.util.MetadataUtils.getStepName;
import static java.util.Objects.requireNonNull;

/**
 * Holds the current state of a workflow and modified by the {@link #evolve} method receiving messages.
 * <p>
 * The {@link Event#version() version} is the release that introduced the snapshot format, see
 * {@link #getStateSnapshot()}.
 *
 * @author Simon Zambrovski
 * @since 5.4.0
 */
@Internal
@Event(version = "5.4.2")
@JsonAutoDetect(
        fieldVisibility = JsonAutoDetect.Visibility.NONE,
        getterVisibility = JsonAutoDetect.Visibility.NONE,
        isGetterVisibility = JsonAutoDetect.Visibility.NONE,
        setterVisibility = JsonAutoDetect.Visibility.NONE
)
public class EventSourcedWorkflowState implements WorkflowState {

    /**
     * Type reference for a map of strings to objects used as workflow payload.
     */
    public static final TypeReference<Map<String, @Nullable Object>> PAYLOAD_TYPE = new TypeReference<>() {
    };

    private final static Logger logger = LoggerFactory.getLogger(EventSourcedWorkflowState.class);

    private String workflowId;
    private final WorkflowStateListenerSupport listenerSupport;
    private final Map<String, WorkflowStep> steps = new ConcurrentHashMap<>();
    private final Map<String, String> versions = new ConcurrentHashMap<>();
    private Map<String, @Nullable Object> payload;
    private volatile VersionedType workflowDefinition;
    private WorkflowStatus status = WorkflowStatus.NONE;
    private volatile Throwable terminationCause;


    /**
     * Creates a workflow state without values, for a converter reading the state from a snapshot. The converter sets
     * the values through {@link #setStateSnapshot(StateSnapshot)}.
     */
    private EventSourcedWorkflowState() {
        this.listenerSupport = WorkflowStateListenerSupport.EMPTY;
    }

    /**
     * Creates a new workflow state without reference to a workflow context and with an empty initial payload.
     *
     * @param workflowId         workflow id of the workflow execution
     * @param workflowDefinition workflow definition representing the reference to the definition (name and version)
     */
    @Internal
    public EventSourcedWorkflowState(String workflowId,
                                     VersionedType workflowDefinition) {
        this(workflowId, Map.of(), workflowDefinition);
    }

    /**
     * Creates a new workflow state without reference to a workflow context.
     *
     * @param workflowId         workflow id of the workflow execution
     * @param payload            initial workflow payload
     * @param workflowDefinition workflow definition representing the reference to the definition (name and version)
     */
    @Internal
    public EventSourcedWorkflowState(
            String workflowId,
            Map<String, @Nullable Object> payload,
            VersionedType workflowDefinition
    ) {
        this.workflowId = requireNonNull(workflowId, "Workflow id must be set.");
        this.payload = requireNonNull(payload, "Payload must be set.");
        this.workflowDefinition = requireNonNull(workflowDefinition, "Workflow definition id must be set.");
        this.listenerSupport = WorkflowStateListenerSupport.EMPTY;
    }

    /**
     * Creates a new workflow state seeded with the workflow definition identity.
     *
     * @param workflowId         workflow id
     * @param payload            initial workflow payload
     * @param workflowDefinition current workflow definition reference
     * @param workflowContext    workflow workflowContext to use
     * @param listeners          workflow status change listeners
     */
    EventSourcedWorkflowState(
            String workflowId,
            Map<String, @Nullable Object> payload,
            VersionedType workflowDefinition,
            WorkflowContext workflowContext,
            Map<WorkflowStatus, WorkflowStatusChangeListener> listeners
    ) {
        this.workflowId = requireNonNull(workflowId, "Workflow id must be set.");
        this.payload = requireNonNull(payload, "Payload must be set.");
        this.workflowDefinition = requireNonNull(workflowDefinition, "Workflow definition id must be set.");
        this.listenerSupport = new WorkflowStateListenerSupport(
                requireNonNull(listeners, "Workflow status listeners must be set."),
                requireNonNull(workflowContext, "Workflow workflowContext must be set.")
        );
    }

    EventSourcedWorkflowState(
            WorkflowState state,
            WorkflowContext context,
            Map<WorkflowStatus, WorkflowStatusChangeListener> listeners
    ) {
        this(requireEventSourcedState(state), context, listeners);
    }

    /**
     * Creates a live workflow state from sourced durable state.
     *
     * @param sourcedState sourced durable workflow state
     * @param context      workflow context to use for status change notifications
     * @param listeners    workflow status change listeners
     */
    EventSourcedWorkflowState(
            EventSourcedWorkflowState sourcedState,
            WorkflowContext context,
            Map<WorkflowStatus, WorkflowStatusChangeListener> listeners
    ) {
        this(
                requireNonNull(sourcedState, "Sourced workflow state must not be null").workflowId,
                sourcedState.payload,
                sourcedState.workflowDefinition,
                context,
                listeners
        );
        this.steps.putAll(sourcedState.steps);
        this.versions.putAll(sourcedState.versions);
        this.status = sourcedState.status;
        this.terminationCause = sourcedState.terminationCause;
    }

    /**
     * Returns the event sourced workflow state.
     *
     * @param state workflow state
     * @return event sourced workflow state or throws an exception if the given state is not an event sourced state
     * @throws IllegalArgumentException if the given state is not an event sourced state
     */
    public static EventSourcedWorkflowState requireEventSourcedState(WorkflowState state) {
        if (!(state instanceof EventSourcedWorkflowState sourcedState)) {
            throw new IllegalArgumentException(
                    "Currently only EventSourcedWorkflowState is supported, but you passed an instance of %s.".formatted(
                            state.getClass().getName()));
        }
        return sourcedState;
    }

    /**
     * Returns the plain values of this state, for a converter writing the state as a snapshot.
     *
     * @return the plain values of this state
     */
    @JsonProperty("stateSnapshot")
    public StateSnapshot getStateSnapshot() {
        return new StateSnapshot(
                workflowId,
                payload(),
                workflowDefinition.name(),
                workflowDefinition.version(),
                status,
                WorkflowError.from(terminationCause),
                versionMigrations(),
                steps.values().stream().map(StepSnapshot::of).toList()
        );
    }

    /**
     * Sets the plain values of this state, for a converter reading the state from a snapshot.
     *
     * @param stateSnapshot the plain values of this state
     */
    @JsonProperty("stateSnapshot")
    public void setStateSnapshot(StateSnapshot stateSnapshot) {
        this.workflowId = stateSnapshot.workflowId();
        this.payload = stateSnapshot.payload();
        this.workflowDefinition = VersionedType.of(stateSnapshot.definitionName(), stateSnapshot.definitionVersion());
        this.status = stateSnapshot.status();
        this.terminationCause = stateSnapshot.terminationCause() == null
                ? null
                : stateSnapshot.terminationCause().toThrowable();
        this.versions.putAll(stateSnapshot.versions());
        stateSnapshot.steps().forEach(step -> addStep(step.toStep()));
    }

    /**
     * Criteria selecting all workflow-owned events for a single workflow identifier.
     *
     * @param workflowId workflow identifier
     * @return event criteria for workflow-state reconstruction
     */
    public static EventCriteria criteriaBuilder(String workflowId) {
        return EventCriteria.havingTags(Tag.of(WorkflowEventTags.TAG_WORKFLOW_ID, workflowId));
    }

    @Override
    public String workflowId() {
        return workflowId;
    }

    @Override
    @Nullable
    public WorkflowStep getStep(String stepName) {
        return steps.get(stepName);
    }

    @Override
    public boolean containsStep(String stepName) {
        return steps.containsKey(stepName);
    }

    @Override
    public String versionFor(String changeId) {
        requireNonNull(changeId, "changeId must not be null");
        return versions.getOrDefault(changeId, workflowDefinition.version());
    }

    @Override
    public boolean hasVersionMigrationStep(String changeId) {
        return versions.containsKey(changeId);
    }

    @Override
    public Map<String, String> versionMigrations() {
        return Map.copyOf(versions);
    }

    @Override
    public VersionedType workflowDefinitionId() {
        return workflowDefinition;
    }

    @Override
    public WorkflowStatus workflowStatus() {
        return this.status;
    }

    @Override
    public List<String> workflowStepNames() {
        return steps.values()
                    .stream()
                    .sorted(Comparator.comparing(WorkflowStep::timestamp))
                    .map(WorkflowStep::stepName)
                    .toList();
    }

    public Map<String, @Nullable Object> payload() {
        return Collections.unmodifiableMap(new LinkedHashMap<>(payload));
    }

    /**
     * Applies an event while notifying workflow status listeners.
     *
     * @param eventMessage      event message applied to the workflow state
     * @param processingContext context in which the event is applied
     * @return this evolved workflow state
     */
    public WorkflowState evolve(
            EventMessage eventMessage,
            ProcessingContext processingContext) {
        return evolve(eventMessage, processingContext, true);
    }

    /**
     * Applies an event while optionally notifying workflow status listeners.
     *
     * @param eventMessage          event to apply
     * @param processingContext     context in which the event is applied
     * @param notifyStatusListeners whether a workflow status transition notifies its live listeners
     * @return this evolved workflow state
     */
    WorkflowState evolve(
            EventMessage eventMessage,
            ProcessingContext processingContext,
            boolean notifyStatusListeners) {
        logger.trace("Applying event {}", eventMessage.type());
        if (workflowStatus().isTerminal()) {
            logger.debug("Ignoring event {} for terminal workflow {}", eventMessage.type(), workflowId);
            return this;
        }
        var metadata = eventMessage.metadata();
        // Safety net. The execution decides what evolves this state (SimpleWorkflowExecution#onEvent skips events
        // another instance published through the publish primitive); a step of another workflowId reaching this far
        // is a routing mistake and must not become one of this instance's steps.
        if (MetadataUtils.hasWorkflowId().test(metadata)
                && !workflowId.equals(MetadataUtils.getWorkflowId(metadata))) {
            return this;
        }
        Object eventPayload = eventMessage.payloadAs(Object.class);
        // Safety net. A definition id naming a different workflow (e.g. two WorkflowModules whose workflowIdProviders
        // coincidentally derived the same workflowId for unrelated workflow definitions) must not silently take over
        // this instance's identity; only the version is allowed to move (see applyVersionMigrationStep and the
        // STARTED branch below), never the qualified name this instance was created under.
        MetadataUtils.getWorkflowDefinitionId(metadata).ifPresent(definitionId -> {
            if (definitionId.qualifiedName().equals(workflowDefinition.qualifiedName())) {
                this.workflowDefinition = definitionId;
            } else {
                logger.warn(
                        "Ignoring workflow definition '{}' for workflow '{}': it does not match the "
                                + "already-established definition '{}'. This usually means two WorkflowModules "
                                + "derived the same workflowId for different workflow definitions.",
                        definitionId, workflowId, workflowDefinition
                );
            }
        });
        // Migration events arrive as regular COMPLETED step events that additionally carry the
        // versionChangeId + version metadata keys. They flow through the step-registration switch like
        // any other step and ALSO update the version map as a side-effect.
        if (MetadataUtils.isVersionMigrationStep(metadata)) {
            applyVersionMigrationStep(metadata);
        }
        // Apply step-level state changes — ignore transitions once the step is already terminal
        MetadataUtils.getStepStatus(metadata).ifPresent(stepStatus -> {
            var stepName = getStepName(metadata);
            if (WorkflowStateUtils.isStepTerminal(this, stepName)) {
                logger.debug("Ignoring step status {} for step '{}' — already in terminal state {}",
                             stepStatus, stepName, getStep(stepName).status());
                return;
            }
            switch (stepStatus) {
                case STARTED:
                    addStep(WorkflowStep.started(stepName,
                                                 eventPayload,
                                                 eventMessage.timestamp(),
                                                 processingContext));
                    break;
                case FAILED:
                    Throwable stepCause;
                    try {
                        WorkflowError err = eventMessage.payloadAs(WorkflowError.class);
                        stepCause = err != null ? err.toThrowable() : null;
                    } catch (Exception e) {
                        stepCause = null;
                    }
                    addStep(WorkflowStep.failed(stepName,
                                                stepCause,
                                                eventMessage.timestamp(),
                                                processingContext));
                    break;
                case TIMED_OUT:
                    addStep(WorkflowStep.timedOut(stepName,
                                                  eventPayload,
                                                  eventMessage.timestamp(),
                                                  processingContext));
                    break;
                case COMPLETED:
                    addStep(WorkflowStep.completed(stepName,
                                                   eventPayload,
                                                   eventMessage.timestamp(),
                                                   processingContext));
                    // set payload if desired
                    evolvePayload(eventMessage, processingContext);
                    break;
                case CANCELLED:
                    addStep(WorkflowStep.cancelled(stepName,
                                                   eventMessage.timestamp(),
                                                   processingContext));
                    break;
                case RETRYING:
                    StepRetryInfo retryInfo = eventMessage.payloadAs(StepRetryInfo.class);
                    addStep(WorkflowStep.retrying(stepName,
                                                  retryInfo,
                                                  eventMessage.timestamp(),
                                                  processingContext));
                    break;
                case RETRY_STARTED:
                    addStep(WorkflowStep.retryStarted(stepName,
                                                      eventMessage.payloadAs(StepRetryInfo.class),
                                                      eventMessage.timestamp(),
                                                      processingContext));
                    break;
                default:
                    break;
            }
        });
        // Apply workflow-level state changes — ignore transitions once already terminal
        MetadataUtils.getWorkflowStatus(metadata).
                     ifPresent(status -> {
                         if (workflowStatus().isTerminal()) {
                             logger.debug("Ignoring workflow status {} — already in terminal state {}",
                                          status, workflowStatus());
                             return;
                         }
                         final Throwable terminationCause;
                         if (status == WorkflowStatus.FAILED || status == WorkflowStatus.CANCELLED) {
                             Throwable cause;
                             try {
                                 WorkflowError err = eventMessage.payloadAs(WorkflowError.class);
                                 cause = err != null ? err.toThrowable() : null;
                             } catch (Exception e) {
                                 // payload is not a WorkflowError
                                 cause = null;
                             }
                             terminationCause = cause;
                         } else {
                             terminationCause = null;
                         }
                         if (status == WorkflowStatus.STARTED) {
                             evolvePayload(eventMessage, processingContext);
                             var startedVersion = eventMessage.type().version();
                             if (startedVersion != null
                                     && !startedVersion.isBlank()
                                     && !startedVersion.equals(workflowDefinition.version())) {
                                 synchronized (this) {
                                     this.workflowDefinition = VersionedType.of(
                                             workflowDefinition.qualifiedName(),
                                             startedVersion
                                     );
                                 }
                             }
                         }
                         setStatus(status, terminationCause, notifyStatusListeners, processingContext);
                     });
        logger.trace("Finished applying event {} in thread {}", eventMessage.type(), Thread.currentThread());
        return this;
    }

    /**
     * Migration steps: first writer wins (replay-idempotent); bump workflow version if strictly greater.
     */
    private void applyVersionMigrationStep(Metadata metadata) {
        var changeId = MetadataUtils.getVersionChangeId(metadata).orElse(null);
        var newVersion = MetadataUtils.getVersion(metadata).orElse(null);
        if (changeId == null || newVersion == null) {
            return;
        }
        versions.putIfAbsent(changeId, newVersion);
        synchronized (this) {
            if (Version.of(newVersion).isGreaterThan(Version.of(workflowDefinition.version()))) {
                workflowDefinition = VersionedType.of(workflowDefinition.qualifiedName(), newVersion);
            }
        }
    }

    /**
     * Changes payload using named payload reducer from the metadata.
     *
     * @param eventMessage      event message contaning new payload and metadata.
     * @param processingContext processing context.
     */
    void evolvePayload(EventMessage eventMessage, ProcessingContext processingContext) {
        // set payload if desired
        MetadataUtils.payloadReducer(eventMessage.metadata()).ifPresent(reducerName -> {
            processingContext
                    .component(PayloadReducerRegistry.class)
                    .get(reducerName)
                    .ifPresentOrElse(resultReducer -> {
                        Map<String, @Nullable Object> stepPayload;
                        try {
                            stepPayload = payloadAsMap(eventMessage);
                        } catch (Exception e) {
                            logger.debug(
                                    "Could not convert payload to map for reducer {}. Skipping payload update.",
                                    reducerName,
                                    e);
                            stepPayload = null;
                        }
                        if (stepPayload != null) {
                            var result = resultReducer.apply(this.payload, stepPayload);
                            logger.trace("Evolving payload: ({}, {}) -> {}",
                                         this.payload(),
                                         stepPayload,
                                         result);
                            this.payload = result;
                        }
                    }, () -> logger.warn("Unknown reducer detected {}. Skipping payload update.", reducerName));
        });
    }

    private Map<String, @Nullable Object> payloadAsMap(EventMessage eventMessage) {
        var payload = eventMessage.payloadAs(Object.class);
        if (payload instanceof Map<?, ?> map) {
            var result = new HashMap<String, @Nullable Object>();
            map.forEach((key, value) -> result.put((String) key, value));
            return result;
        }
        return eventMessage.payloadAs(PAYLOAD_TYPE);
    }

    /**
     * Sets state and optional termination cause.
     *
     * @param workflowStatus        workflow status to set
     * @param terminationCause      cause of termination
     * @param notifyStatusListeners whether a workflow status transition notifies its live listeners
     */
    void setStatus(
            WorkflowStatus workflowStatus,
            @Nullable Throwable terminationCause,
            boolean notifyStatusListeners,
            ProcessingContext processingContext
    ) {
        var previousStatus = this.status;
        this.status = workflowStatus;
        this.terminationCause = terminationCause;
        // An older event repeating the current status is no transition, so the listeners heard it already.
        if (notifyStatusListeners && previousStatus != workflowStatus) {
            this.listenerSupport.notify(workflowStatus, processingContext);
        }
    }

    /**
     * Adds a step to the workflow execution.
     *
     * @param workflowStep step to add.
     */
    void addStep(WorkflowStep workflowStep) {
        this.steps.put(workflowStep.stepName(), workflowStep);
    }

    @Override
    public void throwTerminalCause() {
        if (status.isTerminal()) {
            var cause = terminationCause;
            switch (status) {
                case FAILED -> throw cause instanceof WorkflowFailedException wfe
                        ? wfe
                        : new WorkflowFailedException(
                        cause != null ? cause : new RuntimeException("Workflow already failed"));
                case CANCELLED -> throw cause instanceof WorkflowCancelledException wce
                        ? wce
                        : new WorkflowCancelledException(
                        cause != null ? cause.getMessage() : "Workflow already cancelled");
                default -> throw new IllegalStateException("Workflow is in terminal state: " + status);
            }
        }
    }


    @Override
    public void describeTo(ComponentDescriptor descriptor) {
        descriptor.describeProperty("status", status);
        if (terminationCause != null) {
            descriptor.describeProperty("terminationCause", terminationCause.getMessage());
        }
        descriptor.describeProperty("steps", List.copyOf(steps.keySet()));
        descriptor.describeProperty("payload", payload);
        descriptor.describeProperty("versions", Map.copyOf(versions));
        descriptor.describeProperty("workflowId", workflowId);
        descriptor.describeProperty("workflowDefinitionId", workflowDefinition);
    }

    public String toString() {
        return "WorkflowState{" +
                "workflowId='" + workflowId + '\'' +
                ", workflowDefinitionId=" + workflowDefinition +
                ", status=" + status +
                ", steps=" + steps +
                ", payload=" + payload +
                '}';
    }

    /**
     * The plain values of an {@link EventSourcedWorkflowState}, which a converter can write and read.
     *
     * @param workflowId        the identifier of the workflow execution
     * @param payload           the workflow payload
     * @param definitionName    the name of the workflow definition
     * @param definitionVersion the version of the workflow definition
     * @param status            the status of the workflow
     * @param terminationCause  the cause the workflow terminated with, if any
     * @param versions          the version per version change identifier
     * @param steps             the plain values of the workflow steps
     */
    public record StateSnapshot(
            String workflowId,
            Map<String, @Nullable Object> payload,
            String definitionName,
            String definitionVersion,
            WorkflowStatus status,
            @Nullable WorkflowError terminationCause,
            Map<String, String> versions,
            List<StepSnapshot> steps
    ) {

    }

    /**
     * The plain values of a {@link WorkflowStep}, which a converter can write and read.
     * <p>
     * A step result is kept in the form it has: {@code rawResult} for the bytes of a sourced event payload,
     * {@code retryInfo} for a retried step, and {@code result} for any other value.
     *
     * @param stepName  the name of the step
     * @param status    the status of the step
     * @param result    the result of the step, if it is neither bytes nor a {@link StepRetryInfo}
     * @param rawResult the result of the step, if it is bytes
     * @param retryInfo the result of the step, if it is a {@link StepRetryInfo}
     * @param error     the error of the step, if any
     * @param timestamp the time the step reached its status, in ISO-8601 form so that no converter needs a time module
     */
    public record StepSnapshot(
            String stepName,
            StepStatus status,
            @Nullable Object result,
            byte @Nullable [] rawResult,
            @Nullable StepRetryInfo retryInfo,
            @Nullable WorkflowError error,
            String timestamp
    ) {

        private static StepSnapshot of(WorkflowStep step) {
            return new StepSnapshot(
                    step.stepName(),
                    step.status(),
                    step.result() instanceof byte[] || step.result() instanceof StepRetryInfo ? null : step.result(),
                    step.result() instanceof byte[] rawResult ? rawResult : null,
                    step.result() instanceof StepRetryInfo retryInfo ? retryInfo : null,
                    WorkflowError.from(step.error()),
                    step.timestamp().toString()
            );
        }

        private WorkflowStep toStep() {
            return new WorkflowStep(
                    stepName,
                    status,
                    rawResult != null ? rawResult : retryInfo != null ? retryInfo : result,
                    error == null ? null : error.toThrowable(),
                    Instant.parse(timestamp),
                    Context.empty()
            );
        }
    }

    /**
     * Offload the safe usage of listeners from the state implementation and makes it safe to operate with.
     *
     * @param listeners       map of status listeners or null.
     * @param workflowContext workflow context or null.
     */
    record WorkflowStateListenerSupport(
            @Nullable Map<WorkflowStatus, WorkflowStatusChangeListener> listeners,
            @Nullable WorkflowContext workflowContext
    ) {

        /**
         * Empty state listener support, skipping any notification.
         */
        static final WorkflowStateListenerSupport EMPTY = new WorkflowStateListenerSupport(null, null);

        /**
         * Notifies listeners of a given status change.
         *
         * @param status status to notify about.
         */
        public void notify(WorkflowStatus status, ProcessingContext processingContext) {
            // only notify if we have a workflow context, this allows the usage without the context
            if (this.workflowContext != null && this.listeners != null) {
                var listener = this.listeners.get(status);
                if (listener != null) {
                    UnitOfWorkFactory unitOfWorkFactory = null;
                    try {
                        unitOfWorkFactory = processingContext.component(UnitOfWorkFactory.class);
                    } catch (ComponentNotFoundException e) {
                        // Contexts created outside a workflow configuration have no factory.
                    }
                    if (unitOfWorkFactory == null) {
                        listener.onWorkflowStatus(status, workflowContext, processingContext);
                        return;
                    }
                    // The given context belongs to the event processor batch, which its own thread commits on its
                    // own. Give the listener a unit of work of its own, so its writes join a transaction that is open.
                    var context = this.workflowContext;
                    FutureResolver.resolve(processingContext, ProcessingContextUtils.executeWithResult(
                            null, unitOfWorkFactory, Runnable::run, processingContext,
                            listenerContext -> {
                                listener.onWorkflowStatus(status, context, listenerContext);
                                return CompletableFuture.completedFuture(null);
                            }
                    ));
                }
            }
        }
    }
}

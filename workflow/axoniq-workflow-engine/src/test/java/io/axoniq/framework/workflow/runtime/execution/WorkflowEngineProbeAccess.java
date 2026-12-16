package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;

import java.time.Duration;

/**
 * Review probe helper for PR 799: reaches package-private parts of the engine.
 */
public final class WorkflowEngineProbeAccess {

    private WorkflowEngineProbeAccess() {
    }

    public static void restoreTimeout(WorkflowEngine engine, Duration timeout) {
        engine.restoreTimeout = timeout;
    }

    public static void release(WorkflowEngine engine, Segment segment) {
        engine.releaseWorkflowsFor(segment).join();
    }
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution.CheckpointWorkStateListener;
import org.junit.jupiter.api.*;

import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests which reports of a workflow's executions the {@link UnsafeCheckpointWorkIndex} keeps.
 *
 * @author Stefan Dragisic
 */
class UnsafeCheckpointWorkIndexTest {

    private final UnsafeCheckpointWorkIndex index = new UnsafeCheckpointWorkIndex();

    @Nested
    class Register {

        @Test
        void indexesTheReportsOfTheRegisteredExecution() {
            // given
            var listener = register("workflow-id");

            // when
            listener.onMarkedUnsafe();

            // then
            assertThat(index.unsafeWorkflowIds()).containsExactly("workflow-id");

            // when
            listener.onMarkedSafe();

            // then
            assertThat(index.unsafeWorkflowIds()).isEmpty();
        }

        @Test
        void ignoresTheReportsOfAReplacedExecution() {
            // given
            var replaced = register("workflow-id");
            var current = register("workflow-id");
            current.onMarkedUnsafe();

            // when
            replaced.onMarkedSafe();

            // then
            assertThat(index.unsafeWorkflowIds()).containsExactly("workflow-id");
        }
    }

    @Nested
    class Unregister {

        @Test
        void marksTheWorkflowSafeAndIgnoresLaterReportsOfItsExecution() {
            // given
            var listener = register("workflow-id");
            listener.onMarkedUnsafe();

            // when
            index.unregister("workflow-id");
            listener.onMarkedUnsafe();

            // then
            assertThat(index.unsafeWorkflowIds()).isEmpty();
        }
    }

    private CheckpointWorkStateListener register(String workflowId) {
        var registered = new AtomicReference<CheckpointWorkStateListener>();
        index.register(workflowId, registered::set);
        return registered.get();
    }
}

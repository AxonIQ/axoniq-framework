/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.core.sequencing.SequencingPolicy;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;

import java.util.Optional;

/**
 * Sequences events so that the streaming processor delivers each one to the segment owning the affected workflow
 * instance, implementing the {@link SequencingPolicy} the workflow event handling components run with.
 * <p>
 * Placement follows {@link WorkflowSegmentOwnership}, the ownership rule the {@link WorkflowEngine} decides on as well,
 * so sequencing and handling never disagree about which segment an instance belongs to. Events that do not map to a
 * single instance are sequenced by {@link SequencingPolicy#BROADCAST} and thus delivered to every segment; each segment
 * then acts only on the instances it owns.
 *
 * @author Stefan Dragisic
 * @since 5.4.0
 */
@Internal final class WorkflowEngineSequencingPolicy implements SequencingPolicy<EventMessage> {

    /**
     * Determines the identifier by which the given event must be sequenced so that the streaming processor delivers it
     * to the segment owning the affected workflow instance. There are three routing cases:
     * <ul>
     *   <li>Events published by a workflow through the publish primitive ({@code stepPrimitive=PUBLISH}) carry
     *   {@code workflowId} metadata, but are business events for every other instance: they may start or wake
     *   instances resident in any segment, and the publisher itself must observe them to complete its step. They are
     *   always sequenced by {@link SequencingPolicy#BROADCAST}, decided before any other rule so every segment
     *   receives them and the publisher observes its own event.</li>
     *   <li>Every other engine-emitted event (carrying {@code workflowId} metadata) is sequenced by that id, the key
     *   {@link WorkflowSegmentOwnership} decides ownership on.</li>
     *   <li>All other events may start new instances or wake waiting instances resident in any segment. A segment
     *   learns of a wait only when it handles the event that opens it, which can be after this event is sequenced, so
     *   the only correct routing is delivery to all segments: they are sequenced by {@link SequencingPolicy#BROADCAST}.
     *   Each segment then starts only the new instances it owns (through the ownership guard) and evaluates the wait
     *   conditions of the instances it owns.</li>
     * </ul>
     *
     * @param eventMessage      the event to sequence
     * @param processingContext the processing context of the event
     * @return the workflow-aware sequence identifier, or {@link SequencingPolicy#BROADCAST} when the event does not map
     * to a single workflow instance
     */
    @Override
    public Optional<Object> sequenceIdentifierFor(EventMessage eventMessage,
                                                  ProcessingContext processingContext) {
        var metadata = eventMessage.metadata();
        if (MetadataUtils.isPublishStep(metadata)) {
            // A published event carries the publisher's workflowId, but it is a business event for every other
            // instance: decide this first, before the owner-only routing below can claim it.
            return Optional.of(SequencingPolicy.BROADCAST);
        }
        if (MetadataUtils.hasWorkflowId().test(metadata)) {
            return Optional.of(MetadataUtils.getWorkflowId(metadata));
        }
        return Optional.of(SequencingPolicy.BROADCAST);
    }
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.index.inmemory.InMemoryWorkflowIndex;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WorkflowStarted;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.StorageEngineBackedEventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.ApplicationContext;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.junit.jupiter.api.*;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests that a claim through the {@link WorkflowEngineIndexSupport} applies the lifecycle events after the claimed
 * token to the rows of the segment.
 *
 * @author Mateusz Nowak
 */
class WorkflowEngineIndexSupportClaimTest {

    private static final String MODULE = "orders";

    private final InMemoryEventStorageEngine storageEngine = new InMemoryEventStorageEngine();
    private final EventStore eventStore = new StorageEngineBackedEventStore(storageEngine,
                                                                            new SimpleEventBus(),
                                                                            new WorkflowEventTagResolver());
    private final UnitOfWorkFactory unitOfWorkFactory =
            new SimpleUnitOfWorkFactory(new EventStoreApplicationContext(eventStore));
    private final InMemoryWorkflowIndex index = new InMemoryWorkflowIndex();
    private final WorkflowEngineIndexSupport testSubject =
            new WorkflowEngineIndexSupport(index, MODULE, unitOfWorkFactory, workflowId -> true);

    @Test
    void appliesTheLifecycleEventsAfterTheClaimedTokenToTheRows() {
        // given: rows at the token hold order-1 and order-2; after the token order-2 ended and order-3 started
        publish(lifecycle("order-1", WorkflowStatus.STARTED), lifecycle("order-2", WorkflowStatus.STARTED));
        long positionOfTheRows = storageEngine.latestToken()
                                              .orTimeout(5, TimeUnit.SECONDS)
                                              .join()
                                              .position()
                                              .orElseThrow();
        publish(lifecycle("order-2", WorkflowStatus.COMPLETED), lifecycle("order-3", WorkflowStatus.STARTED));
        index.initialize(MODULE, Set.of(), List.of()).orTimeout(5, TimeUnit.SECONDS).join();
        index.store(MODULE,
                    new WorkflowIndexChanges(List.of(new WorkflowStarted("order-1"), new WorkflowStarted("order-2"))),
                    null)
             .orTimeout(5, TimeUnit.SECONDS)
             .join();

        // when
        var claimed = unitOfWorkFactory.create()
                                       .executeWithResult(context -> testSubject.claim(
                                               Segment.ROOT_SEGMENT,
                                               new GlobalSequenceTrackingToken(positionOfTheRows),
                                               context
                                       ))
                                       .orTimeout(5, TimeUnit.SECONDS)
                                       .join();

        // then: the claim used the rows, and the events after the token ended order-2 and started order-3
        assertThat(claimed).hasValueSatisfying(rows -> assertThat(rows.runningWorkflowIds())
                .containsExactlyInAnyOrder("order-1", "order-3"));
    }

    @Test
    void forgetsTheChangesThisNodeNotedBeforeItLostTheSegment() {
        // given: this node noted the start of order-1, but lost the segment before it stored that change
        index.initialize(MODULE, Set.of(), List.of()).orTimeout(5, TimeUnit.SECONDS).join();
        testSubject.record(Segment.ROOT_SEGMENT,
                           new GlobalSequenceTrackingToken(1),
                           lifecycle("order-1", WorkflowStatus.STARTED));
        // and: the node that took the segment over stored the end of order-1, so the rows hold no order-1
        publish(lifecycle("order-1", WorkflowStatus.STARTED), lifecycle("order-1", WorkflowStatus.COMPLETED));
        long positionOfTheRows = storageEngine.latestToken()
                                              .orTimeout(5, TimeUnit.SECONDS)
                                              .join()
                                              .position()
                                              .orElseThrow();

        // when: this node claims the segment again and stores its next token
        var claimedFrom = new GlobalSequenceTrackingToken(positionOfTheRows + 1);
        unitOfWorkFactory.create()
                         .executeWithResult(context -> testSubject.claim(Segment.ROOT_SEGMENT, claimedFrom, context))
                         .orTimeout(5, TimeUnit.SECONDS)
                         .join();
        unitOfWorkFactory.create()
                         .executeWithResult(context -> testSubject.store(Segment.ROOT_SEGMENT, claimedFrom, context))
                         .orTimeout(5, TimeUnit.SECONDS)
                         .join();

        // then: the start noted before the segment was lost does not bring the row of the ended workflow back
        var rows = index.load(MODULE, Segment.ROOT_SEGMENT, null).orTimeout(5, TimeUnit.SECONDS).join();
        assertThat(rows).hasValueSatisfying(stored -> assertThat(stored.runningWorkflowIds()).isEmpty());
    }

    private void publish(EventMessage... events) {
        unitOfWorkFactory.create()
                         .executeWithResult(context -> eventStore.publish(context, List.of(events)))
                         .orTimeout(5, TimeUnit.SECONDS)
                         .join();
    }

    private static EventMessage lifecycle(String workflowId, WorkflowStatus status) {
        return new GenericEventMessage(new MessageType(new QualifiedName("WorkflowEvent")),
                                       Map.of(),
                                       MetadataUtils.create(workflowId, status));
    }

    private record EventStoreApplicationContext(EventStore eventStore) implements ApplicationContext {

        @Override
        public <C> C component(Class<C> type, String name) {
            if (type.isInstance(eventStore)) {
                //noinspection unchecked
                return (C) eventStore;
            }
            throw new IllegalArgumentException("No component of type " + type);
        }
    }
}

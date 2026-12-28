/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.messaging.eventstreaming.MultiSourceTrackingToken;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WakesAtSet;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WorkflowEnded;
import io.axoniq.framework.workflow.runtime.execution.WorkflowIndexChange.WorkflowStarted;
import io.axoniq.framework.workflow.runtime.util.MetadataUtils;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.test.appender.ListAppender;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.StorageEngineBackedEventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.ApplicationContext;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GapAwareTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.MergedTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.ReplayToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/**
 * Tests the {@link WorkflowEngineIndexSupport}.
 *
 * @author Mateusz Nowak
 * @author Stefan Dragisic
 */
class WorkflowEngineIndexSupportTest {

    private static final String MODULE = "orders";

    /**
     * Tests that a claim applies the lifecycle events after the claimed token to the rows of the segment, and how it
     * reports a failed initialization of the module.
     */
    @Nested
    class Claim {

        private final InMemoryEventStorageEngine storageEngine = new InMemoryEventStorageEngine();
        private final EventStore eventStore = new StorageEngineBackedEventStore(storageEngine,
                                                                                new SimpleEventBus(),
                                                                                new WorkflowEventTagResolver());
        private final UnitOfWorkFactory unitOfWorkFactory =
                new SimpleUnitOfWorkFactory(new EventStoreApplicationContext(eventStore));
        private final WorkflowIndex index = inMemoryIndex();
        private final EventSourcedWorkflowIndex eventSourced = new EventSourcedWorkflowIndex(mock(WorkflowStore.class));
        private final WorkflowEngineIndexSupport testSubject =
                new WorkflowEngineIndexSupport(index, eventSourced, MODULE, unitOfWorkFactory, workflowId -> true);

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
                        List.of(new WorkflowStarted("order-1"), new WorkflowStarted("order-2")),
                        null)
                 .orTimeout(5, TimeUnit.SECONDS)
                 .join();

            // when
            var claimed = unitOfWorkFactory.create()
                                           .executeWithResult(context -> testSubject.claimStoredRows(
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
                             .executeWithResult(context -> testSubject.claimStoredRows(
                                     Segment.ROOT_SEGMENT, claimedFrom, context
                             ))
                             .orTimeout(5, TimeUnit.SECONDS)
                             .join();
            unitOfWorkFactory.create()
                             .executeWithResult(context -> testSubject.store(
                                     Segment.ROOT_SEGMENT, claimedFrom, context
                             ))
                             .orTimeout(5, TimeUnit.SECONDS)
                             .join();

            // then: the start noted before the segment was lost does not bring the row of the ended workflow back
            var rows = index.load(MODULE, Segment.ROOT_SEGMENT, null).orTimeout(5, TimeUnit.SECONDS).join();
            assertThat(rows).hasValueSatisfying(stored -> assertThat(stored.runningWorkflowIds()).isEmpty());
        }

        @Test
        void sourcesInsteadOfReadingTheTailWhenClaimedWithAMultiSourceToken() {
            // given: initialized rows and an event appended after the workflow source's token while another source
            // is ahead
            publish(lifecycle("order-1", WorkflowStatus.STARTED));
            long positionOfTheRows = storageEngine.latestToken()
                                                  .orTimeout(5, TimeUnit.SECONDS)
                                                  .join()
                                                  .position()
                                                  .orElseThrow();
            publish(lifecycle("order-2", WorkflowStatus.STARTED));
            index.initialize(MODULE, Set.of(), List.of()).orTimeout(5, TimeUnit.SECONDS).join();
            index.store(MODULE, List.of(new WorkflowStarted("order-1")), null)
                 .orTimeout(5, TimeUnit.SECONDS)
                 .join();
            var multiSource = new MultiSourceTrackingToken(Map.of(
                    "workflows", new GlobalSequenceTrackingToken(positionOfTheRows),
                    "other", new GlobalSequenceTrackingToken(50)
            ));

            // when / then: unwrapped and wrapped multi-source tokens cannot give an event-store position, so claim
            // sources
            assertThat(claimWith(multiSource)).isEmpty();
            assertThat(claimWith(new MergedTrackingToken(multiSource, multiSource))).isEmpty();
            assertThat(claimWith(ReplayToken.createReplayToken(multiSource, multiSource))).isEmpty();
            assertThat(claimWith(ReplayToken.createReplayToken(
                    new GlobalSequenceTrackingToken(positionOfTheRows)
            ))).isEmpty();
        }

        @Test
        void readsTheTailForGapAwareAndReplayingGlobalSequenceTokens() {
            // given: rows hold order-1, and order-2 started at position 1 after a gap
            publish(lifecycle("order-1", WorkflowStatus.STARTED), lifecycle("order-2", WorkflowStatus.STARTED));
            index.initialize(MODULE, Set.of(), List.of()).orTimeout(5, TimeUnit.SECONDS).join();
            index.store(MODULE, List.of(new WorkflowStarted("order-1")), null)
                 .orTimeout(5, TimeUnit.SECONDS)
                 .join();
            var gapAware = new GapAwareTrackingToken(10, new TreeSet<>(Set.of(1L)));
            var replaying = ReplayToken.createReplayToken(new GlobalSequenceTrackingToken(10),
                                                          new GlobalSequenceTrackingToken(1));

            // when / then: both tokens carry a real event-store index and read the tail from the rows
            assertThat(claimWith(gapAware)).hasValueSatisfying(
                    rows -> assertThat(rows.runningWorkflowIds()).containsExactlyInAnyOrder("order-1", "order-2")
            );
            assertThat(claimWith(replaying)).hasValueSatisfying(
                    rows -> assertThat(rows.runningWorkflowIds()).containsExactlyInAnyOrder("order-1", "order-2")
            );
        }

        @Nested
        class FailedInitialization {

            @Test
            void logsNoWarningWhenAnotherClaimInitializedTheModuleAtTheSameTime() {
                // given: the claim of another node initializes the module while this claim initializes it too
                var support = new WorkflowEngineIndexSupport(new FailingInitialization(index, true),
                                                             eventSourced,
                                                             MODULE,
                                                             unitOfWorkFactory,
                                                             workflowId -> true);
                claimUninitialized(support);

                // when
                var warnings = warningsWhile(() -> support.sourced(Segment.ROOT_SEGMENT, Set.of("order-1"), List.of())
                                                          .orTimeout(5, TimeUnit.SECONDS)
                                                          .join());

                // then: the module is initialized, so the failure is no reason for a warning
                assertThat(index.load(MODULE, Segment.ROOT_SEGMENT, null).orTimeout(5, TimeUnit.SECONDS).join())
                        .hasValueSatisfying(rows -> assertThat(rows.runningWorkflowIds()).containsExactly("order-1"));
                assertThat(warnings).isEmpty();
            }

            @Test
            void logsAWarningWhenTheModuleStaysUninitialized() {
                // given
                var support = new WorkflowEngineIndexSupport(new FailingInitialization(index, false),
                                                             eventSourced,
                                                             MODULE,
                                                             unitOfWorkFactory,
                                                             workflowId -> true);
                claimUninitialized(support);

                // when
                var warnings = warningsWhile(() -> support.sourced(Segment.ROOT_SEGMENT, Set.of("order-1"), List.of())
                                                          .orTimeout(5, TimeUnit.SECONDS)
                                                          .join());

                // then
                assertThat(index.load(MODULE, Segment.ROOT_SEGMENT, null).orTimeout(5, TimeUnit.SECONDS).join())
                        .isEmpty();
                assertThat(warnings).hasSize(1);
            }

            private void claimUninitialized(WorkflowEngineIndexSupport support) {
                var claimed = unitOfWorkFactory.create()
                                               .executeWithResult(context -> support.claimStoredRows(
                                                       Segment.ROOT_SEGMENT, null, context
                                               ))
                                               .orTimeout(5, TimeUnit.SECONDS)
                                               .join();
                assertThat(claimed).isEmpty();
            }

            private List<LogEvent> warningsWhile(Runnable action) {
                var logger = (Logger) LogManager.getLogger(WorkflowEngineIndexSupport.class);
                var appender = new ListAppender("WorkflowEngineIndexSupportTest");
                appender.start();
                logger.addAppender(appender);
                try {
                    action.run();
                    return appender.getEvents()
                                   .stream()
                                   .filter(event -> event.getLevel().isMoreSpecificThan(Level.WARN))
                                   .toList();
                } finally {
                    logger.removeAppender(appender);
                    appender.stop();
                }
            }
        }

        private Optional<WorkflowEngineIndexSupport.ClaimedRows> claimWith(TrackingToken token) {
            return unitOfWorkFactory.create()
                                    .executeWithResult(context -> testSubject.claimStoredRows(
                                            Segment.ROOT_SEGMENT, token, context
                                    ))
                                    .orTimeout(5, TimeUnit.SECONDS)
                                    .join();
        }

        private void publish(EventMessage... events) {
            unitOfWorkFactory.create()
                             .executeWithResult(context -> eventStore.publish(context, List.of(events)))
                             .orTimeout(5, TimeUnit.SECONDS)
                             .join();
        }
    }

    /**
     * Tests that a wake time is never stored for a workflow whose end is stored already. The JPA and JDBC indexes add a
     * missing row for a wake time, so such a wake time brings the row back.
     */
    @Nested
    class WakeTime {

        private final UnitOfWorkFactory unitOfWorkFactory =
                new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE);
        private final RecordingWorkflowIndex index = new RecordingWorkflowIndex();
        // This node still holds a copy of every workflow, which may hibernate.
        private final EventSourcedWorkflowIndex eventSourced = new EventSourcedWorkflowIndex(mock(WorkflowStore.class));
        private final WorkflowEngineIndexSupport testSubject =
                new WorkflowEngineIndexSupport(index, eventSourced, MODULE, unitOfWorkFactory, workflowId -> true);

        @Test
        void storesNoWakeTimeAfterTheEndOfTheWorkflow() {
            // given: another node ended the workflow, and this segment stored that end
            record("order-1", WorkflowStatus.STARTED, new GlobalSequenceTrackingToken(1));
            store(new GlobalSequenceTrackingToken(1));
            record("order-1", WorkflowStatus.FAILED, new GlobalSequenceTrackingToken(2));
            store(new GlobalSequenceTrackingToken(2));

            // when: the copy this node still holds hibernates
            testSubject.wakesAt(Segment.ROOT_SEGMENT, "order-1", Instant.parse("2026-12-03T14:15:35Z"));
            store(new GlobalSequenceTrackingToken(3));

            // then
            assertThat(index.stored).contains(new WorkflowEnded("order-1"));
            assertThat(index.stored).noneMatch(change -> change instanceof WakesAtSet set
                    && set.workflowId().equals("order-1"));
        }

        @Test
        void storesNoWakeTimeWithTheEndOfTheWorkflowInOneBatch() {
            // given
            record("order-1", WorkflowStatus.STARTED, new GlobalSequenceTrackingToken(1));
            store(new GlobalSequenceTrackingToken(1));
            record("order-1", WorkflowStatus.FAILED, new GlobalSequenceTrackingToken(2));

            // when
            testSubject.wakesAt(Segment.ROOT_SEGMENT, "order-1", Instant.parse("2026-12-03T14:15:35Z"));
            store(new GlobalSequenceTrackingToken(2));

            // then
            assertThat(index.stored).noneMatch(change -> change instanceof WakesAtSet set
                    && set.workflowId().equals("order-1"));
        }

        @Test
        void storesTheWakeTimeOfAWorkflowWhoseRowASourcedClaimReplaced() {
            // given: a sourced claim replaces the row of a running workflow by an end and a start
            testSubject.sourced(Segment.ROOT_SEGMENT, Set.of("order-1"), List.of())
                       .orTimeout(5, TimeUnit.SECONDS)
                       .join();

            // when
            testSubject.wakesAt(Segment.ROOT_SEGMENT, "order-1", Instant.parse("2026-12-03T14:15:35Z"));
            store(new GlobalSequenceTrackingToken(1));

            // then
            assertThat(index.stored).contains(new WakesAtSet("order-1", Instant.parse("2026-12-03T14:15:35Z")));
        }

        private void record(String workflowId, WorkflowStatus status, TrackingToken token) {
            testSubject.record(Segment.ROOT_SEGMENT, token, lifecycle(workflowId, status));
        }

        private void store(TrackingToken token) {
            unitOfWorkFactory.create()
                             .executeWithResult(context -> testSubject.store(Segment.ROOT_SEGMENT, token, context))
                             .orTimeout(5, TimeUnit.SECONDS)
                             .join();
        }
    }

    /**
     * Creates an {@code InMemoryWorkflowIndex} by name. The in-memory index depends on this package, so a reference to
     * its type here would make a package cycle.
     */
    private static WorkflowIndex inMemoryIndex() {
        try {
            return (WorkflowIndex) Class.forName("io.axoniq.framework.workflow.index.inmemory.InMemoryWorkflowIndex")
                                        .getDeclaredConstructor()
                                        .newInstance();
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Could not create the in-memory workflow index", e);
        }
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

    /**
     * An index whose initialization fails, as on a duplicate key. When {@code initializedElsewhere}, the delegate is
     * initialized first, as by the claim of another node.
     */
    private record FailingInitialization(WorkflowIndex delegate, boolean initializedElsewhere)
            implements WorkflowIndex {

        @Override
        public CompletableFuture<Optional<WorkflowIndexRows>> load(String module,
                                                                   Segment segment,
                                                                   @Nullable ProcessingContext context) {
            return delegate.load(module, segment, context);
        }

        @Override
        public CompletableFuture<Void> store(String module,
                                             List<WorkflowIndexChange> changes,
                                             @Nullable ProcessingContext context) {
            return delegate.store(module, changes, context);
        }

        @Override
        public CompletableFuture<Void> initialize(String module,
                                                  Set<String> runningWorkflowIds,
                                                  Collection<WaitAssociation> waits) {
            var initialized = initializedElsewhere
                    ? delegate.initialize(module, runningWorkflowIds, waits)
                    : CompletableFuture.<Void>completedFuture(null);
            return initialized.thenCompose(ignored -> CompletableFuture.failedFuture(
                    new IllegalStateException("Duplicate key for module " + module)
            ));
        }

        @Override
        public CompletableFuture<Void> start() {
            return delegate.start();
        }
    }

    /**
     * An index that records every stored change, in order.
     */
    private static final class RecordingWorkflowIndex implements WorkflowIndex {

        private final List<WorkflowIndexChange> stored = new CopyOnWriteArrayList<>();

        @Override
        public CompletableFuture<Void> store(String module,
                                             List<WorkflowIndexChange> changes,
                                             @Nullable ProcessingContext context) {
            stored.addAll(changes);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletableFuture<Optional<WorkflowIndexRows>> load(String module,
                                                                   Segment segment,
                                                                   @Nullable ProcessingContext context) {
            throw new UnsupportedOperationException("not used when storing");
        }

        @Override
        public CompletableFuture<Void> initialize(String module,
                                                  Set<String> runningWorkflowIds,
                                                  Collection<WaitAssociation> waits) {
            throw new UnsupportedOperationException("not used when storing");
        }

        @Override
        public CompletableFuture<Void> start() {
            throw new UnsupportedOperationException("not used when storing");
        }
    }
}

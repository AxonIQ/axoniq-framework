/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.eventhandling.deadletter;

import io.axoniq.framework.messaging.deadletter.DeadLetter;
import io.axoniq.framework.messaging.deadletter.Decisions;
import io.axoniq.framework.messaging.deadletter.EnqueuePolicy;
import io.axoniq.framework.messaging.deadletter.GenericDeadLetter;
import io.axoniq.framework.messaging.deadletter.InMemorySequencedDeadLetterQueue;
import io.axoniq.framework.messaging.deadletter.SequencedDeadLetterQueue;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.Message;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventHandlingComponent;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventTestUtils;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.ReplayToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.replay.GenericResetContext;
import org.axonframework.messaging.eventhandling.replay.ReplayStatusChanged;
import org.axonframework.messaging.eventhandling.replay.ResetContext;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

/**
 * Test class validating the {@link DeadLetteringEventHandlingComponent}.
 *
 * @author Mateusz Nowak
 * @since 5.0.0
 */
class DeadLetteringEventHandlingComponentTest {

    private static final String TEST_SEQUENCE_ID = "test-sequence-id";

    private SequencedDeadLetterQueue<EventMessage> queue;
    private StubEventHandlingComponent delegate;
    private EnqueuePolicy<EventMessage> enqueuePolicy;
    private UnitOfWorkFactory unitOfWorkFactory;

    private DeadLetteringEventHandlingComponent testSubject;

    @BeforeEach
    void setUp() {
        GenericDeadLetter.clock = Clock.systemDefaultZone();
        queue = InMemorySequencedDeadLetterQueue.<EventMessage>builder().build();
        delegate = new StubEventHandlingComponent(TEST_SEQUENCE_ID);
        enqueuePolicy = (letter, cause) -> Decisions.enqueue(cause);
        unitOfWorkFactory = new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE);

        testSubject = new DeadLetteringEventHandlingComponent(delegate, queue, enqueuePolicy, unitOfWorkFactory, true);
    }

    @Nested
    class WhenHandlingEvents {

        @Test
        void delegatesToWrappedComponentForNormalProcessing() {
            // given
            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            ProcessingContext context = new StubProcessingContext();

            // when
            MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

            // then
            assertSuccessfulStream(result);
            assertThat(delegate.wasHandled()).isTrue();
            assertThat(delegate.handledEvent()).isEqualTo(testEvent);
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isFalse();
        }

        @Test
        void enqueuesFollowUpWhenSequenceAlreadyInQueue() {
            // given
            GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

            EventMessage firstEvent = EventTestUtils.asEventMessage("first-payload");
            DeadLetter<EventMessage> firstLetter = new GenericDeadLetter<>(TEST_SEQUENCE_ID, firstEvent);
            queue.enqueue(TEST_SEQUENCE_ID, firstLetter, null).join();

            EventMessage secondEvent = EventTestUtils.asEventMessage("second-payload");
            ProcessingContext context = new StubProcessingContext();

            // when
            MessageStream.Empty<Message> result = testSubject.handle(secondEvent, context);

            // then - delegate should NOT be called because sequence is already dead-lettered
            assertSuccessfulStream(result);
            assertThat(delegate.wasHandled()).isFalse();
            assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isEqualTo(2);
        }

        @Test
        void enqueuesWhenDelegateThrowsAndPolicyDecidesToEnqueue() {
            // given
            GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

            RuntimeException testException = new RuntimeException("test failure");
            delegate.failingWith(testException);

            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            ProcessingContext context = new StubProcessingContext();

            // when
            MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

            // then
            assertSuccessfulStream(result);
            assertThat(delegate.wasHandled()).isTrue();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isTrue();
            assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isEqualTo(1);
        }

        @Test
        void enqueuesWhenPolicyDecidesToIgnore() {
            // given - Ignore means "use default behavior" which is to enqueue
            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, queue, (letter, cause) -> Decisions.ignore(), unitOfWorkFactory, true
            );

            RuntimeException testException = new RuntimeException("test failure");
            delegate.failingWith(testException);

            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            ProcessingContext context = new StubProcessingContext();

            // when
            MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

            // then
            assertSuccessfulStream(result);
            assertThat(delegate.wasHandled()).isTrue();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isTrue();
        }

        @Test
        void doesNotEnqueueWhenPolicyDecidesToDoNotEnqueue() {
            // given
            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, queue, (letter, cause) -> Decisions.doNotEnqueue(), unitOfWorkFactory, true
            );

            RuntimeException testException = new RuntimeException("test failure");
            delegate.failingWith(testException);

            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            ProcessingContext context = new StubProcessingContext();

            // when
            MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

            // then
            assertSuccessfulStream(result);
            assertThat(delegate.wasHandled()).isTrue();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isFalse();
        }

        @Test
        @SuppressWarnings("unchecked")
        void propagatesErrorWhenEnqueueFails() {
            // given
            RuntimeException enqueueException = new RuntimeException("queue failure");
            SequencedDeadLetterQueue<EventMessage> failingQueue = mock(SequencedDeadLetterQueue.class);
            when(failingQueue.enqueueIfPresent(any(),
                                               any(),
                                               any())).thenReturn(CompletableFuture.completedFuture(false));
            when(failingQueue.enqueue(any(),
                                      any(),
                                      any())).thenReturn(CompletableFuture.failedFuture(enqueueException));

            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, failingQueue, enqueuePolicy, unitOfWorkFactory, true
            );

            RuntimeException handlerException = new RuntimeException("handler failure");
            delegate.failingWith(handlerException);

            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            ProcessingContext context = new StubProcessingContext();

            // when
            MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

            // then - the enqueue failure should propagate
            assertFailedStreamWithError(result, RuntimeException.class, "queue failure");
        }

        @Test
        @SuppressWarnings("unchecked")
        void propagatesErrorWhenEnqueueIfPresentFails() {
            // given
            RuntimeException enqueueException = new RuntimeException("queue failure");
            SequencedDeadLetterQueue<EventMessage> failingQueue = mock(SequencedDeadLetterQueue.class);
            when(failingQueue.enqueueIfPresent(any(),
                                               any(),
                                               any())).thenReturn(CompletableFuture.failedFuture(enqueueException));

            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, failingQueue, enqueuePolicy, unitOfWorkFactory, true
            );

            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            ProcessingContext context = new StubProcessingContext();

            // when
            MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

            // then - the enqueueIfPresent failure should propagate
            assertFailedStreamWithError(result, RuntimeException.class, "queue failure");
        }
    }

    @Nested
    class WhenBatchIsRolledBack {

        private final RuntimeException handlerFailure = new RuntimeException("handler failure");
        private final RuntimeException transactionFailure = new RuntimeException("transaction failure");
        private final EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");

        @BeforeEach
        void setUp() {
            queue = spy(queue);
            delegate = spy(delegate);
            testSubject =
                    new DeadLetteringEventHandlingComponent(delegate, queue, enqueuePolicy, unitOfWorkFactory, true);
        }

        @Test
        void deadLettersEventThatFailedAgainWithoutInvokingTheDelegate() {
            // given
            delegate.failingWith(handlerFailure);
            doReturn(CompletableFuture.failedFuture(transactionFailure))
                    .doReturn(CompletableFuture.failedFuture(transactionFailure))
                    .doCallRealMethod()
                    .when(queue).enqueue(any(), any(), any());
            assertThat(handleInBatch(testEvent)).hasMessageContaining("transaction failure");
            assertThat(handleInBatch(testEvent)).hasMessageContaining("transaction failure");

            // when
            Throwable result = handleInBatch(testEvent);

            // then
            assertThat(result).isNull();
            verify(delegate, times(2)).handle(eq(testEvent), any());
            assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isEqualTo(1);
            DeadLetter<? extends EventMessage> letter =
                    queue.deadLetterSequence(TEST_SEQUENCE_ID, null).join().iterator().next();
            assertThat(letter.cause()).hasValueSatisfying(
                    cause -> assertThat(cause.message()).isEqualTo("handler failure")
            );
        }

        @Test
        void doesNotDeadLetterEventThatSucceedsOnTheNextAttempt() {
            // given
            delegate.failingWith(handlerFailure);
            doReturn(CompletableFuture.failedFuture(transactionFailure)).when(queue).enqueue(any(), any(), any());
            assertThat(handleInBatch(testEvent)).isNotNull();
            delegate.failingWith(null);

            // when
            Throwable result = handleInBatch(testEvent);

            // then
            assertThat(result).isNull();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isFalse();
        }

        @Test
        void deadLettersEventThatBrokeTheTransactionWithoutFailing() {
            // given
            doReturn(CompletableFuture.failedFuture(transactionFailure)).when(queue).validateTransaction(any());
            assertThat(handleInBatchThatFailsToCommit(testEvent)).isNotNull();
            verify(queue, never()).validateTransaction(any());
            doReturn(CompletableFuture.failedFuture(transactionFailure))
                    .doCallRealMethod()
                    .when(queue).enqueue(any(), any(), any());
            assertThat(handleInBatch(testEvent)).isNotNull();

            // when
            Throwable result = handleInBatch(testEvent);

            // then
            assertThat(result).isNull();
            verify(delegate, times(2)).handle(eq(testEvent), any());
            assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isEqualTo(1);
        }

        @Test
        void doesNotDeadLetterEventThatFailedBecauseOfAnEarlierOne() {
            // given
            EventMessage laterEvent = EventTestUtils.asEventMessage("later-payload");
            doReturn("later-sequence-id").when(delegate).sequenceIdentifierFor(eq(laterEvent), any());
            delegate.failingWith(handlerFailure);
            assertThat(handleInBatchThatFailsToCommit(testEvent, laterEvent)).isNotNull();
            queue.clear(null).join();
            assertThat(handleInBatchThatFailsToCommit(testEvent, laterEvent)).isNotNull();
            queue.clear(null).join();
            delegate.failingWith(null);

            // when
            Throwable result = handleInBatch(testEvent, laterEvent);

            // then
            assertThat(result).isNull();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isTrue();
            assertThat(queue.contains("later-sequence-id", null).join()).isFalse();
        }

        @Test
        void invokesTheDelegateAgainWhenTheEventCannotBeDeadLettered() {
            // given
            delegate.failingWith(handlerFailure);
            doReturn(CompletableFuture.failedFuture(transactionFailure)).when(queue).enqueue(any(), any(), any());
            for (int attempt = 0; attempt < 3; attempt++) {
                assertThat(handleInBatch(testEvent)).isNotNull();
            }
            verify(delegate, times(2)).handle(eq(testEvent), any());
            delegate.failingWith(null);

            // when
            Throwable result = handleInBatch(testEvent);

            // then
            assertThat(result).isNull();
            verify(delegate, times(3)).handle(eq(testEvent), any());
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isFalse();
        }

        @Test
        void invokesTheDelegateAgainAfterReset() {
            // given
            delegate.failingWith(handlerFailure);
            doReturn(CompletableFuture.failedFuture(transactionFailure)).when(queue).enqueue(any(), any(), any());
            assertThat(handleInBatch(testEvent)).isNotNull();
            assertThat(handleInBatch(testEvent)).isNotNull();
            assertSuccessfulStream(testSubject.handle(new GenericResetContext(
                    new MessageType("reset"), null
            ), new StubProcessingContext()));
            delegate.failingWith(null);

            // when
            Throwable result = handleInBatch(testEvent);

            // then
            assertThat(result).isNull();
            verify(delegate, times(3)).handle(eq(testEvent), any());
        }

        @Test
        void remembersTheEventWhenAnotherBatchIsCommitted() {
            // given
            EventMessage otherEvent = EventTestUtils.asEventMessage("other-payload");
            doReturn("other-sequence-id").when(delegate).sequenceIdentifierFor(eq(otherEvent), any());
            delegate.failingWith(handlerFailure);
            doReturn(CompletableFuture.failedFuture(transactionFailure))
                    .doReturn(CompletableFuture.failedFuture(transactionFailure))
                    .doCallRealMethod()
                    .when(queue).enqueue(any(), any(), any());
            assertThat(handleInBatch(testEvent)).isNotNull();
            assertThat(handleInBatch(testEvent)).isNotNull();
            delegate.failingWith(null);
            assertThat(handleInBatch(otherEvent)).isNull();

            // when
            Throwable result = handleInBatch(testEvent);

            // then
            assertThat(result).isNull();
            verify(delegate, times(2)).handle(eq(testEvent), any());
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isTrue();
        }

        @Test
        void forgetsTheEventAfterTheRetention() {
            // given
            Instant start = Instant.now();
            GenericDeadLetter.clock = Clock.fixed(start, ZoneId.systemDefault());
            EventMessage otherEvent = EventTestUtils.asEventMessage("other-payload");
            delegate.failingWith(handlerFailure);
            doReturn(CompletableFuture.failedFuture(transactionFailure)).when(queue).enqueue(any(), any(), any());
            assertThat(handleInBatch(testEvent)).isNotNull();
            assertThat(handleInBatch(testEvent)).isNotNull();
            GenericDeadLetter.clock = Clock.fixed(start.plus(RolledBackEvents.RETENTION).plusSeconds(1),
                                                  ZoneId.systemDefault());
            assertThat(handleInBatch(otherEvent)).isNotNull();

            // when
            Throwable result = handleInBatch(testEvent);

            // then
            assertThat(result).isNotNull();
            verify(delegate, times(3)).handle(eq(testEvent), any());
        }

        private @Nullable Throwable handleInBatch(EventMessage... events) {
            return handleInBatch(false, events);
        }

        private @Nullable Throwable handleInBatchThatFailsToCommit(EventMessage... events) {
            return handleInBatch(true, events);
        }

        private @Nullable Throwable handleInBatch(boolean failToCommit, EventMessage... events) {
            CompletableFuture<Message> batch = unitOfWorkFactory.create().executeWithResult(context -> {
                if (failToCommit) {
                    context.runOnCommit(c -> {
                        throw transactionFailure;
                    });
                }
                MessageStream<Message> result = MessageStream.empty().cast();
                for (EventMessage event : events) {
                    result = result.concatWith(testSubject.handle(event, context).cast());
                }
                return result.ignoreEntries()
                             .<Message>cast()
                             .asCompletableFuture()
                             .thenApply(ignored -> null);
            });
            return batch.handle((ignored, error) -> error).join();
        }
    }

    @Nested
    class WhenHandlingReplayedEvents {

        private static final long TOKEN_AT_RESET = 100;

        @Test
        void deliversReplayedEventPrecedingTheHeadLetter() {
            // given
            EventMessage blockedEvent = EventTestUtils.asEventMessage("blocked");
            enqueueLetter(blockedEvent, new GlobalSequenceTrackingToken(5));
            EventMessage replayedEvent = EventTestUtils.asEventMessage("replayed");

            // when
            MessageStream.Empty<Message> result = testSubject.handle(replayedEvent, replayContext(3));

            // then
            assertSuccessfulStream(result);
            assertThat(delegate.handledEvent()).isEqualTo(replayedEvent);
            assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isEqualTo(1);
        }

        @Test
        void dropsReplayedEventAlreadyPresentInTheSequence() {
            // given
            EventMessage blockedEvent = EventTestUtils.asEventMessage("blocked");
            enqueueLetter(blockedEvent, new GlobalSequenceTrackingToken(5));

            // when
            MessageStream.Empty<Message> result = testSubject.handle(blockedEvent, replayContext(5));

            // then
            assertSuccessfulStream(result);
            assertThat(delegate.wasHandled()).isFalse();
            assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isEqualTo(1);
        }

        @Test
        void enqueuesReplayedEventFollowingTheHeadLetterInPositionOrder() {
            // given
            EventMessage head = EventTestUtils.asEventMessage("head");
            EventMessage tail = EventTestUtils.asEventMessage("tail");
            enqueueLetter(head, new GlobalSequenceTrackingToken(5));
            enqueueLetter(tail, new GlobalSequenceTrackingToken(9));
            EventMessage middle = EventTestUtils.asEventMessage("middle");

            // when
            MessageStream.Empty<Message> result = testSubject.handle(middle, replayContext(7));

            // then
            assertSuccessfulStream(result);
            assertThat(delegate.wasHandled()).isFalse();
            assertThat(payloadsInSequence()).containsExactly("head", "middle", "tail");
        }

        @Test
        void enqueuesFailingDeliveredReplayedEventBeforeTheHeadLetter() {
            // given
            enqueueLetter(EventTestUtils.asEventMessage("head"), new GlobalSequenceTrackingToken(5));
            enqueueLetter(EventTestUtils.asEventMessage("tail"), new GlobalSequenceTrackingToken(9));
            delegate.failingWith(new RuntimeException("Order not found"));
            EventMessage replayedEvent = EventTestUtils.asEventMessage("replayed");

            // when
            MessageStream.Empty<Message> result = testSubject.handle(replayedEvent, replayContext(3));

            // then
            assertSuccessfulStream(result);
            assertThat(payloadsInSequence()).containsExactly("replayed", "head", "tail");
        }

        @Test
        void handlesReplayedEventNormallyWhenSequenceHasNoDeadLetters() {
            // given
            EventMessage replayedEvent = EventTestUtils.asEventMessage("replayed");

            // when
            MessageStream.Empty<Message> result = testSubject.handle(replayedEvent, replayContext(3));

            // then
            assertSuccessfulStream(result);
            assertThat(delegate.handledEvent()).isEqualTo(replayedEvent);
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isFalse();
        }

        @Test
        void enqueuesFailingReplayedEventAtTheTailWhenSequenceHasNoDeadLetters() {
            // given
            delegate.failingWith(new RuntimeException("failure"));

            // when
            testSubject.handle(EventTestUtils.asEventMessage("replayed"), replayContext(3));

            // then
            assertThat(payloadsInSequence()).containsExactly("replayed");
        }

        @Test
        void enqueuesNonReplayedEventAtTheTailRegardlessOfPosition() {
            // given
            enqueueLetter(EventTestUtils.asEventMessage("head"), new GlobalSequenceTrackingToken(5));
            ProcessingContext liveContext = new StubProcessingContext().withResource(
                    TrackingToken.RESOURCE_KEY, new GlobalSequenceTrackingToken(TOKEN_AT_RESET + 1)
            );

            // when
            testSubject.handle(EventTestUtils.asEventMessage("live"), liveContext);

            // then
            assertThat(delegate.wasHandled()).isFalse();
            assertThat(payloadsInSequence()).containsExactly("head", "live");
        }

        private ProcessingContext replayContext(long position) {
            TrackingToken replayToken = ((ReplayToken) ReplayToken.createReplayToken(new GlobalSequenceTrackingToken(
                    TOKEN_AT_RESET)))
                    .advancedTo(new GlobalSequenceTrackingToken(position));
            return new StubProcessingContext().withResource(TrackingToken.RESOURCE_KEY, replayToken);
        }

        private void enqueueLetter(EventMessage event, TrackingToken token) {
            queue.enqueue(
                    TEST_SEQUENCE_ID,
                    new GenericDeadLetter<>(TEST_SEQUENCE_ID, event, (Throwable) null,
                                            Context.with(TrackingToken.RESOURCE_KEY, token)),
                    null
            ).join();
        }

        private List<Object> payloadsInSequence() {
            List<Object> payloads = new ArrayList<>();
            queue.deadLetterSequence(TEST_SEQUENCE_ID, null).join()
                 .forEach(letter -> payloads.add(letter.message().payload()));
            return payloads;
        }
    }

    @Nested
    class WhenResetting {

        @Test
        void clearsQueueWhenAllowResetIsTrue() {
            // given
            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, queue, enqueuePolicy, unitOfWorkFactory, true
            );

            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isTrue();

            ResetContext resetContext = new GenericResetContext(new MessageType(String.class), "reset-payload");
            ProcessingContext context = new StubProcessingContext();

            // when
            MessageStream.Empty<Message> result = testSubject.handle(resetContext, context);

            // then
            assertSuccessfulStream(result);
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isFalse();
            assertThat(queue.size(null).join()).isEqualTo(0L);
        }

        @Test
        void doesNotClearQueueWhenAllowResetIsFalse() {
            // given
            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, queue, enqueuePolicy, unitOfWorkFactory, false
            );

            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isTrue();

            ResetContext resetContext = new GenericResetContext(new MessageType(String.class), "reset-payload");
            ProcessingContext context = new StubProcessingContext();

            // when
            MessageStream.Empty<Message> result = testSubject.handle(resetContext, context);

            // then - queue should NOT be cleared
            assertSuccessfulStream(result);
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isTrue();
            assertThat(queue.size(null).join()).isEqualTo(1L);
        }
    }

    @Nested
    class WhenProcessingDeadLetters {

        @Test
        void processWithContextPassesContextToQueue() {
            // given
            queue = spy(InMemorySequencedDeadLetterQueue.<EventMessage>builder().build());
            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, queue, enqueuePolicy, unitOfWorkFactory, true
            );
            ProcessingContext context = new StubProcessingContext();

            // when
            boolean result = testSubject.process(letter -> true, context).join();

            // then
            assertThat(result).isFalse();
            verify(queue).process(any(), any(), same(context));
        }

        @Test
        void processAnyWithContextPassesContextToQueue() {
            // given
            queue = spy(InMemorySequencedDeadLetterQueue.<EventMessage>builder().build());
            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, queue, enqueuePolicy, unitOfWorkFactory, true
            );
            ProcessingContext context = new StubProcessingContext();

            // when
            boolean result = testSubject.processAny(context).join();

            // then
            assertThat(result).isFalse();
            verify(queue).process(any(), any(), same(context));
        }

        @Test
        void processAnyWithContextMakesContextResourcesAvailableToTheHandler() {
            // given
            Context.ResourceKey<String> retryResource = Context.ResourceKey.withLabel("retry-resource");
            AtomicReference<String> receivedResource = new AtomicReference<>();
            delegate = new StubEventHandlingComponent(TEST_SEQUENCE_ID) {
                @Override
                public MessageStream.@NonNull Empty<Message> handle(@NonNull EventMessage event,
                                                                    @NonNull ProcessingContext context) {
                    receivedResource.set(context.getResource(retryResource));
                    return super.handle(event, context);
                }
            };
            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, queue, enqueuePolicy, unitOfWorkFactory, true
            );
            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();
            ProcessingContext context = new StubProcessingContext().withResource(retryResource, "retry-value");

            // when
            boolean result = testSubject.processAny(context).join();

            // then
            assertThat(result).isTrue();
            assertThat(receivedResource).hasValue("retry-value");
        }

        @Test
        void processAnyReturnsFalseWhenQueueIsEmpty() {
            // when
            boolean result = testSubject.processAny().join();

            // then
            assertThat(result).isFalse();
        }

        @Test
        void processAnyReturnsTrueAndEvictsSuccessfulLetter() {
            // given
            GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isTrue();

            // when
            boolean result = testSubject.processAny().join();

            // then
            assertThat(result).isTrue();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isFalse();
            assertThat(delegate.wasHandled()).isTrue();
        }

        @Test
        void processWithFilterProcessesMatchingSequenceOnly() {
            // given
            GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

            String otherSequenceId = "other-sequence-id";
            EventMessage testEvent1 = EventTestUtils.asEventMessage("payload-1");
            EventMessage testEvent2 = EventTestUtils.asEventMessage("payload-2");

            // Create delegate that returns different sequence IDs based on event
            delegate = new StubEventHandlingComponent(TEST_SEQUENCE_ID) {
                @NonNull
                @Override
                public Object sequenceIdentifierFor(@NonNull EventMessage event, @NonNull ProcessingContext context) {
                    if (event.payload().toString().contains("payload-1")) {
                        return TEST_SEQUENCE_ID;
                    }
                    return otherSequenceId;
                }
            };
            testSubject = new DeadLetteringEventHandlingComponent(
                    delegate, queue, enqueuePolicy, unitOfWorkFactory, true
            );

            queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent1), null).join();
            queue.enqueue(otherSequenceId, new GenericDeadLetter<>(otherSequenceId, testEvent2), null).join();

            // when - process only letters matching TEST_SEQUENCE_ID
            boolean result = testSubject.process(
                    letter -> letter.message().payload().toString().contains("payload-1")
            ).join();

            // then
            assertThat(result).isTrue();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isFalse();
            assertThat(queue.contains(otherSequenceId, null).join()).isTrue(); // other sequence not processed
        }

        @Test
        void processRequeuesLetterWhenHandlingFails() {
            // given
            GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

            EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
            queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();

            // Configure delegate to fail
            RuntimeException testException = new RuntimeException("processing failed");
            delegate.failingWith(testException);

            // when
            boolean result = testSubject.processAny().join();

            // then - letter should be requeued (still in queue)
            assertThat(result).isFalse();
            assertThat(queue.contains(TEST_SEQUENCE_ID, null).join()).isTrue();
            assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isEqualTo(1);
        }
    }

    @Nested
    class WhenUsingDifferentEnqueuePolicies {

        @Nested
        class DuringEventHandling {

            @Test
            void enqueuePolicyWithoutCausePreservesOriginalCause() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                // Decisions.enqueue() without cause means "use the original error from the dead letter"
                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, (letter, cause) -> Decisions.enqueue(), unitOfWorkFactory, true
                );

                RuntimeException testException = new RuntimeException("original failure");
                delegate.failingWith(testException);

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

                // then - the original error is preserved since no cause was provided by the policy
                assertSuccessfulStream(result);
                DeadLetter<? extends EventMessage> deadLetter = getFirstDeadLetter(TEST_SEQUENCE_ID);
                assertThat(deadLetter.message().payload()).isEqualTo("test-payload");
                assertThat(deadLetter.cause()).hasValueSatisfying(
                        cause -> assertThat(cause.message()).contains("original failure")
                );
            }

            @Test
            void enqueuePolicyWithCauseEnqueuesLetterWithCause() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, (letter, cause) -> Decisions.enqueue(cause), unitOfWorkFactory, true
                );

                RuntimeException testException = new RuntimeException("specific failure reason");
                delegate.failingWith(testException);

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

                // then
                assertSuccessfulStream(result);
                DeadLetter<? extends EventMessage> deadLetter = getFirstDeadLetter(TEST_SEQUENCE_ID);
                assertThat(deadLetter.message().payload()).isEqualTo("test-payload");
                assertThat(deadLetter.cause()).hasValueSatisfying(
                        cause -> assertThat(cause.message()).contains("specific failure reason")
                );
            }

            @Test
            void enqueuePolicyWithCustomDiagnosticsEnqueuesWithDiagnostics() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue,
                        (letter, cause) -> Decisions.enqueue(
                                cause,
                                l -> l.diagnostics().and("custom-key", "custom-value")
                        ),
                        unitOfWorkFactory, true
                );

                RuntimeException testException = new RuntimeException("test failure");
                delegate.failingWith(testException);

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

                // then
                assertSuccessfulStream(result);
                DeadLetter<? extends EventMessage> deadLetter = getFirstDeadLetter(TEST_SEQUENCE_ID);
                assertThat(deadLetter.message().payload()).isEqualTo("test-payload");
                assertThat(deadLetter.diagnostics().get("custom-key")).isEqualTo("custom-value");
            }

            @Test
            void evictDecisionDoesNotEnqueue() {
                // given
                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, (letter, cause) -> Decisions.evict(), unitOfWorkFactory, true
                );

                RuntimeException testException = new RuntimeException("test failure");
                delegate.failingWith(testException);

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

                // then
                assertSuccessfulStream(result);
                assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isZero();
            }

            @Test
            void policyBasedOnExceptionTypeEnqueuesOnlyForSpecificExceptions() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                EnqueuePolicy<EventMessage> exceptionTypePolicy = (letter, cause) -> {
                    if (cause instanceof IllegalArgumentException) {
                        return Decisions.enqueue(cause);
                    }
                    return Decisions.doNotEnqueue();
                };

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, exceptionTypePolicy, unitOfWorkFactory, true
                );

                IllegalArgumentException expectedEnqueue = new IllegalArgumentException("should enqueue");
                delegate.failingWith(expectedEnqueue);

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

                // then
                assertSuccessfulStream(result);
                DeadLetter<? extends EventMessage> deadLetter = getFirstDeadLetter(TEST_SEQUENCE_ID);
                assertThat(deadLetter.message().payload()).isEqualTo("test-payload");
                assertThat(deadLetter.cause()).hasValueSatisfying(
                        cause -> assertThat(cause.type()).contains("IllegalArgumentException")
                );
            }

            @Test
            void policyBasedOnExceptionTypeDoesNotEnqueueForOtherExceptions() {
                // given
                EnqueuePolicy<EventMessage> exceptionTypePolicy = (letter, cause) -> {
                    if (cause instanceof IllegalArgumentException) {
                        return Decisions.enqueue(cause);
                    }
                    return Decisions.doNotEnqueue();
                };

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, exceptionTypePolicy, unitOfWorkFactory, true
                );

                RuntimeException notExpectedEnqueue = new RuntimeException("should not enqueue");
                delegate.failingWith(notExpectedEnqueue);

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

                // then
                assertSuccessfulStream(result);
                assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isZero();
            }

            @Test
            void policyCanInspectDeadLetterMessageAndEnqueue() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                EnqueuePolicy<EventMessage> messageInspectingPolicy = (letter, cause) -> {
                    Object payload = letter.message().payload();
                    if (payload != null && payload.toString().contains("important")) {
                        return Decisions.enqueue(cause);
                    }
                    return Decisions.doNotEnqueue();
                };

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, messageInspectingPolicy, unitOfWorkFactory, true
                );

                RuntimeException testException = new RuntimeException("test failure");
                delegate.failingWith(testException);

                EventMessage importantEvent = EventTestUtils.asEventMessage("important-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(importantEvent, context);

                // then
                assertSuccessfulStream(result);
                DeadLetter<? extends EventMessage> deadLetter = getFirstDeadLetter(TEST_SEQUENCE_ID);
                assertThat(deadLetter.message().payload()).isEqualTo("important-payload");
            }

            @Test
            void policyCanInspectDeadLetterMessageAndRejectNonImportant() {
                // given
                EnqueuePolicy<EventMessage> messageInspectingPolicy = (letter, cause) -> {
                    Object payload = letter.message().payload();
                    if (payload != null && payload.toString().contains("important")) {
                        return Decisions.enqueue(cause);
                    }
                    return Decisions.doNotEnqueue();
                };

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, messageInspectingPolicy, unitOfWorkFactory, true
                );

                RuntimeException testException = new RuntimeException("test failure");
                delegate.failingWith(testException);

                EventMessage regularEvent = EventTestUtils.asEventMessage("regular-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(regularEvent, context);

                // then
                assertSuccessfulStream(result);
                assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isZero();
            }
        }

        @Nested
        class DuringDeadLetterProcessing {

            @Test
            void processEvictsLetterWhenPolicyReturnsDoNotEnqueueOnFailure() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                EnqueuePolicy<EventMessage> evictOnFailurePolicy = (letter, cause) -> Decisions.doNotEnqueue();

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, evictOnFailurePolicy, unitOfWorkFactory, true
                );

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();

                RuntimeException testException = new RuntimeException("processing failed");
                delegate.failingWith(testException);

                // when
                boolean result = testSubject.processAny().join();

                // then - letter should be evicted despite failure
                assertThat(result).isTrue();
                assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isZero();
            }

            @Test
            void processEvictsLetterWhenPolicyReturnsEvictOnFailure() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                EnqueuePolicy<EventMessage> evictPolicy = (letter, cause) -> Decisions.evict();

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, evictPolicy, unitOfWorkFactory, true
                );

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();

                RuntimeException testException = new RuntimeException("processing failed");
                delegate.failingWith(testException);

                // when
                boolean result = testSubject.processAny().join();

                // then - letter should be evicted despite failure
                assertThat(result).isTrue();
                assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isZero();
            }

            @Test
            void processRequeuesLetterWhenPolicyReturnsRequeueAndPreservesCause() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                EnqueuePolicy<EventMessage> requeuePolicy = (letter, cause) -> Decisions.requeue(cause);

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, requeuePolicy, unitOfWorkFactory, true
                );

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();

                RuntimeException testException = new RuntimeException("processing failed");
                delegate.failingWith(testException);

                // when
                boolean result = testSubject.processAny().join();

                // then - letter should remain in queue with updated cause
                assertThat(result).isFalse();
                DeadLetter<? extends EventMessage> deadLetter = getFirstDeadLetter(TEST_SEQUENCE_ID);
                assertThat(deadLetter.message().payload()).isEqualTo("test-payload");
                assertThat(deadLetter.cause()).hasValueSatisfying(
                        cause -> assertThat(cause.message()).contains("processing failed")
                );
            }

            @Test
            void successfulProcessingEvictsLetterRegardlessOfPolicy() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                EnqueuePolicy<EventMessage> alwaysRequeuePolicy = (letter, cause) -> Decisions.requeue(cause);

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, alwaysRequeuePolicy, unitOfWorkFactory, true
                );

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();

                // when - delegate does not fail, so processing succeeds
                boolean result = testSubject.processAny().join();

                // then - letter should be evicted on success
                assertThat(result).isTrue();
                assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isZero();
            }
        }

        @Nested
        class WithRetryLimitPolicy {

            @Test
            void policyEvictsAfterMaxRetries() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                int maxRetries = 3;
                AtomicInteger retryCount = new AtomicInteger(0);

                EnqueuePolicy<EventMessage> retryLimitPolicy = (letter, cause) -> {
                    int currentRetry = retryCount.incrementAndGet();
                    if (currentRetry >= maxRetries) {
                        return Decisions.evict();
                    }
                    return Decisions.requeue(cause);
                };

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, retryLimitPolicy, unitOfWorkFactory, true
                );

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();

                RuntimeException testException = new RuntimeException("processing failed");
                delegate.failingWith(testException);

                // when - process three times
                boolean result1 = testSubject.processAny().join();
                boolean result2 = testSubject.processAny().join();
                boolean result3 = testSubject.processAny().join();

                // then - first two should requeue (return false), third should evict (return true)
                assertThat(result1).isFalse();
                assertThat(result2).isFalse();
                assertThat(result3).isTrue();
                assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isZero();
            }

            @Test
            void policyRequeuesBeforeMaxRetriesAndLetterRemainsInQueue() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                int maxRetries = 5;
                AtomicInteger retryCount = new AtomicInteger(0);

                EnqueuePolicy<EventMessage> retryLimitPolicy = (letter, cause) -> {
                    int currentRetry = retryCount.incrementAndGet();
                    if (currentRetry >= maxRetries) {
                        return Decisions.evict();
                    }
                    return Decisions.requeue(cause);
                };

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, retryLimitPolicy, unitOfWorkFactory, true
                );

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                queue.enqueue(TEST_SEQUENCE_ID, new GenericDeadLetter<>(TEST_SEQUENCE_ID, testEvent), null).join();

                RuntimeException testException = new RuntimeException("processing failed");
                delegate.failingWith(testException);

                // when - process only twice (before max retries)
                boolean result1 = testSubject.processAny().join();
                boolean result2 = testSubject.processAny().join();

                // then - both should requeue, letter still in queue with same payload
                assertThat(result1).isFalse();
                assertThat(result2).isFalse();
                assertThat(retryCount.get()).isEqualTo(2);
                DeadLetter<? extends EventMessage> deadLetter = getFirstDeadLetter(TEST_SEQUENCE_ID);
                assertThat(deadLetter.message().payload()).isEqualTo("test-payload");
            }
        }

        @Nested
        class WithConditionalPolicies {

            @Test
            void policyBasedOnCauseMessageEnqueuesWithCause() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                EnqueuePolicy<EventMessage> causeMessagePolicy = (letter, cause) -> {
                    if (cause.getMessage() != null && cause.getMessage().contains("transient")) {
                        return Decisions.enqueue(cause);
                    }
                    return Decisions.doNotEnqueue();
                };

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, causeMessagePolicy, unitOfWorkFactory, true
                );

                RuntimeException transientException = new RuntimeException("transient error");
                delegate.failingWith(transientException);

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

                // then
                assertSuccessfulStream(result);
                DeadLetter<? extends EventMessage> deadLetter = getFirstDeadLetter(TEST_SEQUENCE_ID);
                assertThat(deadLetter.message().payload()).isEqualTo("test-payload");
                assertThat(deadLetter.cause()).hasValueSatisfying(
                        cause -> assertThat(cause.message()).contains("transient error")
                );
            }

            @Test
            void policyBasedOnCauseMessageDoesNotEnqueue() {
                // given
                EnqueuePolicy<EventMessage> causeMessagePolicy = (letter, cause) -> {
                    if (cause.getMessage() != null && cause.getMessage().contains("transient")) {
                        return Decisions.enqueue(cause);
                    }
                    return Decisions.doNotEnqueue();
                };

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, causeMessagePolicy, unitOfWorkFactory, true
                );

                RuntimeException permanentException = new RuntimeException("permanent error");
                delegate.failingWith(permanentException);

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

                // then
                assertSuccessfulStream(result);
                assertThat(queue.sequenceSize(TEST_SEQUENCE_ID, null).join()).isZero();
            }

            @Test
            void policyWithNullCauseHandlesGracefullyAndEnqueuesWithCause() {
                // given
                GenericDeadLetter.clock = Clock.fixed(Instant.now(), ZoneId.systemDefault());

                EnqueuePolicy<EventMessage> nullSafePolicy = (letter, cause) -> {
                    if (cause == null) {
                        return Decisions.doNotEnqueue();
                    }
                    return Decisions.enqueue(cause);
                };

                testSubject = new DeadLetteringEventHandlingComponent(
                        delegate, queue, nullSafePolicy, unitOfWorkFactory, true
                );

                RuntimeException testException = new RuntimeException("test failure");
                delegate.failingWith(testException);

                EventMessage testEvent = EventTestUtils.asEventMessage("test-payload");
                ProcessingContext context = new StubProcessingContext();

                // when
                MessageStream.Empty<Message> result = testSubject.handle(testEvent, context);

                // then
                assertSuccessfulStream(result);
                DeadLetter<? extends EventMessage> deadLetter = getFirstDeadLetter(TEST_SEQUENCE_ID);
                assertThat(deadLetter.message().payload()).isEqualTo("test-payload");
                assertThat(deadLetter.cause()).hasValueSatisfying(
                        cause -> assertThat(cause.message()).contains("test failure")
                );
            }
        }

        private DeadLetter<? extends EventMessage> getFirstDeadLetter(String sequenceId) {
            Iterable<DeadLetter<? extends EventMessage>> sequence = queue.deadLetterSequence(sequenceId, null).join();
            return sequence.iterator().next();
        }
    }

    private static void assertSuccessfulStream(MessageStream.Empty<Message> result) {
        assertThat(result.hasNextAvailable()).isFalse();
        assertThat(result.error()).isEmpty();
    }

    private static void assertFailedStreamWithError(MessageStream.Empty<Message> result,
                                                    Class<? extends Throwable> expectedType,
                                                    String expectedMessage) {
        assertThat(result.hasNextAvailable()).isFalse();
        assertThat(result.error()).isPresent();
        Throwable error = result.error().get();
        assertThat(error).isInstanceOf(expectedType);
        assertThat(error.getMessage()).contains(expectedMessage);
    }

    private static class StubEventHandlingComponent implements EventHandlingComponent {

        private final String sequenceId;
        private final AtomicReference<EventMessage> handledEvent = new AtomicReference<>();
        private RuntimeException failWith;

        StubEventHandlingComponent(String sequenceId) {
            this.sequenceId = sequenceId;
        }

        void failingWith(RuntimeException exception) {
            this.failWith = exception;
        }

        boolean wasHandled() {
            return handledEvent.get() != null;
        }

        EventMessage handledEvent() {
            return handledEvent.get();
        }

        @Override
        public MessageStream.@NonNull Empty<Message> handle(@NonNull EventMessage event,
                                                            @NonNull ProcessingContext context) {
            handledEvent.set(event);
            if (failWith != null) {
                return MessageStream.failed(failWith).ignoreEntries();
            }
            return MessageStream.empty();
        }

        @NonNull
        @Override
        public Object sequenceIdentifierFor(@NonNull EventMessage event, @NonNull ProcessingContext context) {
            return sequenceId;
        }

        @Override
        public MessageStream.@NonNull Empty<Message> handle(@NonNull ResetContext resetContext,
                                                            @NonNull ProcessingContext context) {
            return MessageStream.empty();
        }

        @Override
        public MessageStream.@NonNull Empty<Message> handle(@NonNull ReplayStatusChanged statusChange,
                                                            @NonNull ProcessingContext context) {
            return MessageStream.empty();
        }

        @NonNull
        @Override
        public Set<QualifiedName> supportedEvents() {
            return Collections.emptySet();
        }

        @Override
        public void describeTo(@NonNull ComponentDescriptor descriptor) {
            // not needed
        }
    }
}

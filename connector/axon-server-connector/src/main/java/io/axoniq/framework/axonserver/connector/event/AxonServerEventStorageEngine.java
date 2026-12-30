/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.axonserver.connector.event;

import io.axoniq.axonserver.connector.AxonServerConnection;
import io.axoniq.axonserver.connector.ResultStream;
import io.axoniq.axonserver.connector.event.DcbEventChannel;
import io.axoniq.axonserver.grpc.event.dcb.AppendEventsResponse;
import io.axoniq.axonserver.grpc.event.dcb.SourceEventsRequest;
import io.axoniq.axonserver.grpc.event.dcb.SourceEventsResponse;
import io.axoniq.axonserver.grpc.event.dcb.SourceWithSnapshotRequest;
import io.axoniq.axonserver.grpc.event.dcb.SourceWithSnapshotResponse;
import io.axoniq.axonserver.grpc.event.dcb.StreamEventsRequest;
import io.axoniq.axonserver.grpc.event.dcb.StreamEventsResponse;
import io.axoniq.framework.axonserver.connector.snapshot.AxonServerSnapshotLookup;
import io.axoniq.framework.axonserver.connector.snapshot.AxonServerSnapshotStore;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.axonframework.common.ExceptionUtils;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.conversion.Converter;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.AppendEventsTransactionRejectedException;
import org.axonframework.eventsourcing.eventstore.ConsistencyMarker;
import org.axonframework.eventsourcing.eventstore.EmptyAppendTransaction;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStoreException;
import org.axonframework.eventsourcing.eventstore.EventTypeResolver;
import org.axonframework.eventsourcing.eventstore.GlobalIndexConsistencyMarker;
import org.axonframework.eventsourcing.eventstore.Position;
import org.axonframework.eventsourcing.eventstore.SnapshotEventMessage;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.SourcingStrategy;
import org.axonframework.eventsourcing.eventstore.TaggedEventMessage;
import org.axonframework.eventsourcing.snapshot.api.Snapshot;
import org.axonframework.eventsourcing.snapshot.api.SnapshotMatch;
import org.axonframework.eventsourcing.snapshot.api.SnapshotQuery;
import org.axonframework.eventsourcing.snapshot.store.SnapshotStore;
import org.axonframework.messaging.core.DelayedMessageStream;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.Metadata;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.axonframework.messaging.eventhandling.processing.streaming.token.GlobalSequenceTrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventstreaming.StreamingCondition;
import org.axonframework.messaging.eventstreaming.Tag;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandles;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * An {@link EventStorageEngine} and {@link SnapshotStore} implementation using Axon Server through the
 * {@code axonserver-connector-java} project.
 * <p>
 * As it's both an {@code EventStorageEngine} and {@code SnapshotStore},
 * {@link #source(SourcingCondition, ProcessingContext)} operations will be optimized to carry the snapshot when present
 * as the first entry of the resulting {@link MessageStream}.
 *
 * @author Steven van Beelen
 * @since 5.0.0
 */
public class AxonServerEventStorageEngine implements EventStorageEngine, SnapshotStore {

    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

    /*
     * Axon Server versions before this capability existed had a bug where the single-round-trip snapshotted-source
     * RPC silently skipped the event at the snapshot's position (see
     * https://github.com/AxonIQ/axoniq-framework/issues/675). The fix and this capability were introduced together,
     * so a node advertising it is guaranteed to have the corrected behavior.
     */
    private static final String SNAPSHOT_AWARE_SOURCING_CAPABILITY =
            AxonServerSnapshotStore.SNAPSHOT_AWARE_SOURCING_CAPABILITY;

    private final AxonServerConnection connection;
    private final TaggedEventConverter converter;
    private final AxonServerSnapshotStore snapshotStore;

    /**
     * Constructs an {@code AxonServerEventStorageEngine} with the given {@code connection} and {@code converter}, using
     * {@link EventTypeResolver#DEFAULT} to resolve {@link org.axonframework.messaging.core.MessageType MessageTypes}
     * when reading events back from Axon Server.
     *
     * @param connection the context-specific backing connection to Axon Server
     * @param converter  the converter to use to serialize {@link EventMessage#payload() payloads} and complex
     *                   {@link Metadata} values into bytes
     */
    public AxonServerEventStorageEngine(AxonServerConnection connection,
                                        EventConverter converter) {
        this(connection, converter, EventTypeResolver.DEFAULT);
    }

    /**
     * Constructs an {@code AxonServerEventStorageEngine} with the given {@code connection}, {@code converter}, and
     * {@code eventTypeResolver}.
     *
     * @param connection        the context-specific backing connection to Axon Server
     * @param converter         the converter to use to serialize {@link EventMessage#payload() payloads} and complex
     *                          {@link Metadata} values into bytes
     * @param eventTypeResolver the resolver used to construct a
     *                          {@link org.axonframework.messaging.core.MessageType MessageType} from the event name and
     *                          version stored in Axon Server, handling missing or empty versions for legacy events
     */
    public AxonServerEventStorageEngine(AxonServerConnection connection,
                                        EventConverter converter,
                                        EventTypeResolver eventTypeResolver) {
        this.connection = Objects.requireNonNull(connection, "The Axon Server connection cannot be null.");
        Objects.requireNonNull(converter, "The EventConverter cannot be null.");
        this.converter = new TaggedEventConverter(converter, eventTypeResolver);
        this.snapshotStore = new AxonServerSnapshotStore(connection, converter);
    }

    @Override
    public CompletableFuture<AppendTransaction<?>> appendEvents(AppendCondition condition,
                                                                @Nullable ProcessingContext context,
                                                                List<TaggedEventMessage<?>> events) {
        if (events.isEmpty()) {
            return CompletableFuture.completedFuture(EmptyAppendTransaction.INSTANCE);
        }

        DcbEventChannel.AppendEventsTransaction appendTransaction =
                eventChannel().startTransaction(ConditionConverter.convertAppendCondition(condition));
        events.stream()
              .map(converter::convertTaggedEventMessage)
              .forEach(taggedEvent -> {
                  if (logger.isDebugEnabled()) {
                      logger.debug("Appended event [{}] with timestamp [{}].",
                                   taggedEvent.getEvent().getIdentifier(),
                                   taggedEvent.getEvent().getTimestamp());
                  }
                  appendTransaction.append(taggedEvent);
              });

        return CompletableFuture.completedFuture(new AxonServerAppendTransaction(appendTransaction, condition));
    }

    @Override
    public MessageStream<EventMessage> source(SourcingCondition condition, @Nullable ProcessingContext context) {
        if (logger.isDebugEnabled()) {
            logger.debug("Start sourcing events with condition [{}].", condition);
        }

        if (condition.strategy() instanceof SourcingStrategy.Snapshot snapshotStrategy) {
            return snapshotStrategy.maximumPosition() == null
                    ? sourceWithSnapshot(condition, snapshotStrategy, context)
                    : sourceWithBoundedSnapshot(condition, snapshotStrategy, context);
        }

        return sourceEvents(condition);
    }

    private MessageStream<EventMessage> sourceWithSnapshot(SourcingCondition condition,
                                                           SourcingStrategy.Snapshot snapshotStrategy,
                                                           @Nullable ProcessingContext context) {
        if (!connection.supports(SNAPSHOT_AWARE_SOURCING_CAPABILITY)) {
            return sourceWithBoundedSnapshot(condition, snapshotStrategy, context);
        }

        AxonServerSnapshotLookup lookup = snapshotStore.lookupFor(
                snapshotStrategy.queries(), snapshotStrategy.aggregateBasedQuery(), snapshotStrategy.identifier()
        );
        SourceWithSnapshotRequest sourcingRequest = ConditionConverter.convertSourcingWithSnapshotCondition(
                condition, lookup.requestQueries(), lookup.legacyQuery()
        );
        ResultStream<SourceWithSnapshotResponse> sourcingStream = eventChannel().sourceWithSnapshot(sourcingRequest);
        return DelayedMessageStream.create(
                awaitSnapshottedSourceOrFallBack(sourcingStream, lookup, condition, snapshotStrategy, context)
        );
    }

    /**
     * Awaits the first signal (an item, an error, or completion) from the given {@code sourcingStream}, before deciding
     * what to hand back to the caller, as a safety net for the rare case where the connected node advertised {@link
     * #SNAPSHOT_AWARE_SOURCING_CAPABILITY} yet still answers the underlying RPC with {@code UNIMPLEMENTED} - for
     * example because it lost that capability on a mid-call reconnect to a different, less capable node.
     * <p>
     * The {@code UNIMPLEMENTED} failure, if it occurs, only arrives asynchronously as an error on the stream rather
     * than at the point of calling {@link DcbEventChannel#sourceWithSnapshot(SourceWithSnapshotRequest)}. When that
     * happens, the given {@code sourcingStream} is closed and this method falls back to
     * {@link #sourceWithBoundedSnapshot}. The snapshot itself is still fetched, through the separate {@link #load}
     * RPC, and prepended to the events sourced after it. Only when that separate load also fails, or finds nothing, does sourcing fall back further to
     * full reconstruction from {@link Position#START}.
     *
     * @param sourcingStream   the {@code ResultStream} to await the first signal of
     * @param lookup           the {@code AxonServerSnapshotLookup} the stream was requested with
     * @param condition        the {@code SourcingCondition} to fall back to plain sourcing with, if needed
     * @param snapshotStrategy the {@code Snapshot} strategy to fall back to loading separately with, if needed
     * @param context          the {@code ProcessingContext} to fall back to loading separately with, if needed
     * @return a {@code CompletableFuture} resolving to the {@code MessageStream} to use for this sourcing operation
     */
    private CompletableFuture<MessageStream<EventMessage>> awaitSnapshottedSourceOrFallBack(
            ResultStream<SourceWithSnapshotResponse> sourcingStream,
            AxonServerSnapshotLookup lookup,
            SourcingCondition condition,
            SourcingStrategy.Snapshot snapshotStrategy,
            @Nullable ProcessingContext context
    ) {
        CompletableFuture<MessageStream<EventMessage>> result = new CompletableFuture<>();
        // Guards against the onAvailable callback and the inline check below racing and both acting on the outcome.
        AtomicBoolean decided = new AtomicBoolean();
        Runnable sourceWithOrWithoutSnapshotDecider = () -> {
            if (decided.get()) {
                return;
            }
            Optional<Throwable> error = sourcingStream.getError();
            boolean unimplemented = error.isPresent() && isUnimplemented(error.get());
            boolean readyToDecide = error.isPresent() || sourcingStream.peek() != null || sourcingStream.isClosed();
            if (!readyToDecide || !decided.compareAndSet(false, true)) {
                return;
            }
            if (unimplemented) {
                logger.warn("Axon Server reported capability [{}] but rejected the sourcing-with-snapshot RPC as "
                                    + "UNIMPLEMENTED. Falling back to loading the snapshot separately for this call.",
                            SNAPSHOT_AWARE_SOURCING_CAPABILITY);
                sourcingStream.close();
                result.complete(sourceWithBoundedSnapshot(condition, snapshotStrategy, context));
            } else {
                result.complete(new SnapshottedSourcingEventMessageStream(sourcingStream, converter, lookup));
            }
        };
        sourcingStream.onAvailable(sourceWithOrWithoutSnapshotDecider);
        sourceWithOrWithoutSnapshotDecider.run();
        return result;
    }

    private static boolean isUnimplemented(Throwable error) {
        Throwable unwrapped = FutureUtils.unwrap(error);
        return unwrapped instanceof StatusRuntimeException sre
                && sre.getStatus().getCode() == Status.Code.UNIMPLEMENTED;
    }

    private MessageStream<EventMessage> sourceWithBoundedSnapshot(SourcingCondition condition,
                                                                  SourcingStrategy.Snapshot snapshotStrategy,
                                                                  @Nullable ProcessingContext context) {
        Position maximumPosition = snapshotStrategy.maximumPosition();
        return DelayedMessageStream.create(
                load(snapshotStrategy.queries(),
                     snapshotStrategy.aggregateBasedQuery(),
                     snapshotStrategy.identifier(),
                     context)
                        .thenApply(match -> buildBoundedSnapshotStream(match, condition, maximumPosition))
                        .exceptionally(e -> {
                            logger.warn("Snapshot loading failed, falling back to full reconstruction for [{}] "
                                                + "with identifier [{}].",
                                        snapshotStrategy.queries(), snapshotStrategy.identifier(), e);
                            return sourceEvents(SourcingCondition.conditionFor(Position.START, condition.criteria()));
                        })
        );
    }

    private MessageStream<EventMessage> buildBoundedSnapshotStream(@Nullable SnapshotMatch match,
                                                                   SourcingCondition condition,
                                                                   @Nullable Position maximumPosition) {
        if (match == null || isAfter(match.snapshot().position(), maximumPosition)) {
            return sourceEvents(SourcingCondition.conditionFor(Position.START, condition.criteria()));
        }
        return MessageStream.<EventMessage>just(new SnapshotEventMessage(match.qualifiedName(), match.snapshot()))
                            .concatWith(sourceEvents(
                                    SourcingCondition.conditionFor(match.snapshot().position(), condition.criteria())
                            ));
    }

    private MessageStream<EventMessage> sourceEvents(SourcingCondition condition) {
        SourceEventsRequest sourcingRequest = ConditionConverter.convertSourcingCondition(condition);
        ResultStream<SourceEventsResponse> sourcingStream = eventChannel().source(sourcingRequest);
        return new SourcingEventMessageStream(sourcingStream, converter);
    }

    private static boolean isAfter(Position position, @Nullable Position maximumPosition) {
        return maximumPosition != null && !position.min(maximumPosition).equals(position);
    }

    @Override
    public MessageStream<EventMessage> stream(StreamingCondition condition) {
        if (logger.isDebugEnabled()) {
            logger.debug("Start streaming events with condition [{}].", condition);
        }

        StreamEventsRequest streamingRequest = ConditionConverter.convertStreamingCondition(condition);
        ResultStream<StreamEventsResponse> stream = eventChannel().stream(streamingRequest);
        return new StreamingEventMessageStream(stream, converter);
    }

    @Override
    public CompletableFuture<TrackingToken> firstToken() {
        if (logger.isDebugEnabled()) {
            logger.debug("Operation firstToken() is invoked.");
        }

        return eventChannel().tail()
                             .thenApply(response -> new GlobalSequenceTrackingToken(response.getSequence()));
    }

    @Override
    public CompletableFuture<TrackingToken> latestToken() {
        if (logger.isDebugEnabled()) {
            logger.debug("Operation latestToken() is invoked.");
        }

        return eventChannel().head()
                             .thenApply(response -> new GlobalSequenceTrackingToken(response.getSequence()));
    }

    @Override
    public CompletableFuture<TrackingToken> tokenAt(Instant at) {
        if (logger.isDebugEnabled()) {
            logger.debug("Operation tokenAt() is invoked with Instant [{}].", at);
        }

        return eventChannel().getSequenceAt(at)
                             .thenApply(response -> new GlobalSequenceTrackingToken(response.getSequence()));
    }

    private DcbEventChannel eventChannel() {
        return connection.dcbEventChannel();
    }

    @Override
    public Converter converter() {
        return snapshotStore.converter();
    }

    @Override
    public CompletableFuture<Void> store(QualifiedName qualifiedName, Object identifier, Snapshot snapshot,
                                         @Nullable ProcessingContext context) {
        return snapshotStore.store(qualifiedName, identifier, snapshot, context);
    }

    @Override
    public CompletableFuture<@Nullable SnapshotMatch> load(List<SnapshotQuery> queries, Object identifier,
                                                           @Nullable ProcessingContext context) {
        return snapshotStore.load(queries, identifier, context);
    }

    @Override
    public CompletableFuture<@Nullable SnapshotMatch> load(List<SnapshotQuery> queries,
                                                           @Nullable SnapshotQuery aggregateBasedQuery,
                                                           Object identifier,
                                                           @Nullable ProcessingContext context) {
        return snapshotStore.load(queries, aggregateBasedQuery, identifier, context);
    }

    /*
     * Temporary: Axon Framework keeps this single-name load as a deprecated abstract method until Axoniq Framework
     * has migrated. It deliberately carries no @Override, so Axon Framework can remove the method first without
     * breaking this class; remove it afterwards.
     */
    @Deprecated(since = "5.5.0", forRemoval = true)
    @SuppressWarnings("removal")
    public CompletableFuture<@Nullable Snapshot> load(QualifiedName qualifiedName, Object identifier,
                                                      @Nullable ProcessingContext context) {
        return snapshotStore.load(qualifiedName, identifier, context);
    }

    @Override
    public void describeTo(ComponentDescriptor descriptor) {
        descriptor.describeProperty("connection", connection);
        descriptor.describeProperty("converter", converter);
        descriptor.describeProperty("snapshotStore", snapshotStore);
    }

    private record AxonServerAppendTransaction(
            DcbEventChannel.AppendEventsTransaction appendTransaction,
            AppendCondition condition
    ) implements AppendTransaction<AppendEventsResponse> {

        /**
         * The gRPC status Axon Server closes the append call with when the {@link AppendCondition} of this transaction
         * was not met. It is the same status a cancelled or broken call produces, so it narrows the set of candidate
         * failures without identifying a rejection on its own.
         */
        private static final Status.Code CONSISTENCY_CONDITION_NOT_MET_STATUS = Status.Code.CANCELLED;

        /**
         * Marker within the reported failure description that, together with
         * {@link #CONSISTENCY_CONDITION_NOT_MET_STATUS}, identifies an unmet {@link AppendCondition}. It is the name of
         * a server-side class, which is a weak contract: were Axon Server to rename that class, translate the
         * description, or close the call with a different status, a rejection would no longer be recognised and would
         * be reported as undetermined instead. That is the safe direction to be wrong in - the caller is told to
         * establish the outcome rather than being told a decision that was never made - but it makes this check worth
         * replacing as soon as Axon Server reports the outcome in a dedicated field or error code.
         */
        private static final String CONSISTENCY_CONDITION_FAILURE = "ConsistencyConditionException";

        /**
         * Commits this transaction, mapping a failure to the exception describing the outcome it really represents.
         * <p>
         * A failure reporting that the {@link AppendCondition} was not met is a decision by Axon Server not to append,
         * and surfaces as an {@link AppendEventsTransactionRejectedException}. Any other failure leaves the outcome
         * undetermined: the events may or may not have been appended, and it surfaces as an {@link EventStoreException}
         * instead. Both carry the original failure as their cause.
         *
         * @return a {@code CompletableFuture} of the {@link AppendEventsResponse}, failing with an
         * {@link AppendEventsTransactionRejectedException} when Axon Server decided against the append operation, and
         * with an {@link EventStoreException} when the outcome of the append operation is undetermined
         */
        @Override
        public CompletableFuture<AppendEventsResponse> commit() {
            logger.debug("Committing append event transaction...");
            return appendTransaction.commit()
                                    .exceptionallyCompose(failure -> mapCommitFailure(failure, condition));
        }

        private static CompletableFuture<AppendEventsResponse> mapCommitFailure(Throwable failure,
                                                                                AppendCondition condition) {
            if (isConsistencyConditionFailure(failure)) {
                Set<Tag> tags = condition.criteria()
                                         .flatten()
                                         .stream()
                                         .flatMap(criterion -> criterion.tags().stream())
                                         .collect(Collectors.toSet());

                AppendEventsTransactionRejectedException rejection =
                        new AppendEventsTransactionRejectedException(failure.getMessage(), tags);
                rejection.initCause(failure);
                return CompletableFuture.failedFuture(rejection);
            }
            return CompletableFuture.failedFuture(new EventStoreException(
                    "Failed committing events to Axon Server with exception [" + failure.getClass() + "].", failure
            ));
        }

        /**
         * Tells whether the given {@code failure} reports that the {@link AppendCondition} was not met.
         * <p>
         * Requires both signals Axon Server gives for that outcome: the status the append call was closed with, and the
         * marker in the reported description. Demanding the status as well as the marker keeps a failure that merely
         * carries an earlier rejection somewhere in its cause chain (a transport failure closing a call that had
         * already been refused) from reading as a rejection of this append, because
         * {@link Status#fromThrowable(Throwable)} resolves the status of the outermost failure in the chain, which is
         * the one that actually terminated the call.
         *
         * @param failure the failure the append commit completed with
         * @return {@code true} when {@code failure} reports an unmet {@code AppendCondition}, {@code false} otherwise
         */
        private static boolean isConsistencyConditionFailure(Throwable failure) {
            return Status.fromThrowable(failure).getCode()
                    == CONSISTENCY_CONDITION_NOT_MET_STATUS
                    && ExceptionUtils.findException(
                                             failure,
                                             cause -> cause.getMessage() != null
                                                     && cause.getMessage().contains(CONSISTENCY_CONDITION_FAILURE))
                                     .isPresent();
        }

        @Override
        public CompletableFuture<ConsistencyMarker> afterCommit(AppendEventsResponse appendResponse) {
            long marker = appendResponse.getConsistencyMarker();
            logger.debug("Committing append transaction succeeded with marker [{}].", marker);

            return CompletableFuture.completedFuture(new GlobalIndexConsistencyMarker(marker));
        }

        @Override
        public void rollback() {
            appendTransaction.rollback();
        }
    }
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.snapshots;

import org.axonframework.conversion.GeneralConverter;
import org.axonframework.eventsourcing.eventstore.AppendCondition;
import org.axonframework.eventsourcing.eventstore.ConsistencyMarker;
import org.axonframework.eventsourcing.eventstore.EventStoreTransaction;
import org.axonframework.eventsourcing.eventstore.Position;
import org.axonframework.eventsourcing.eventstore.SnapshotEventMessage;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.SourcingStrategy;
import org.axonframework.eventsourcing.snapshot.api.Snapshot;
import org.axonframework.eventsourcing.snapshot.api.SnapshotQuery;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;

import static java.util.Objects.requireNonNull;

/**
 * The {@link EventStoreTransaction} of a {@link SnapshotTransformingEventStore}, applying its chain to sourcing with
 * the {@link SourcingStrategy.Snapshot snapshot strategy}. Everything else is passed on to the delegate untouched.
 *
 * @author John Hendrikx
 * @since 5.4.3
 */
final class SnapshotTransformingEventStoreTransaction implements EventStoreTransaction {

    private static final Logger logger = LoggerFactory.getLogger(SnapshotTransformingEventStoreTransaction.class);

    private final EventStoreTransaction delegate;
    private final SnapshotTransformerChain chain;
    private final GeneralConverter converter;
    private final ProcessingContext context;

    SnapshotTransformingEventStoreTransaction(EventStoreTransaction delegate,
                                              SnapshotTransformerChain chain,
                                              GeneralConverter converter,
                                              ProcessingContext context) {
        this.delegate = requireNonNull(delegate, "delegate may not be null");
        this.chain = requireNonNull(chain, "chain may not be null");
        this.converter = requireNonNull(converter, "converter may not be null");
        this.context = requireNonNull(context, "context may not be null");
    }

    @Override
    public MessageStream<? extends EventMessage> source(SourcingCondition condition,
                                                        @Nullable Consumer<Position> resumePositionCallback) {
        if (!(condition.strategy() instanceof SourcingStrategy.Snapshot requested)) {
            return delegate.source(condition, resumePositionCallback);
        }

        /*
         * The first query is taken to be the type the entity expects, which is what the snapshotting entity
         * lifecycle handler of Axon Framework requests; nothing else enforces it. The chain adds every identity it can
         * transform into that type, nearest first.
         */

        SnapshotQuery currentQuery = requested.queries().getFirst();
        List<VersionedType> targets = currentQuery.acceptableVersions().stream()
                                                  .map(version -> VersionedType.of(currentQuery.qualifiedName(),
                                                                                   version))
                                                  .toList();
        Set<SnapshotQuery> queries = new LinkedHashSet<>(requested.queries());

        /*
         * A store looks up at most one aggregate-based snapshot. One the request already carries was asked for
         * explicitly, so it is kept; otherwise the first one the chain declares for an acceptable version is used.
         */

        SnapshotQuery aggregateBasedQuery = requested.aggregateBasedQuery();

        for (VersionedType target : targets) {
            SnapshotTransformerChain.WidenedLookup lookup = chain.widen(target);

            queries.addAll(lookup.queries());

            if (aggregateBasedQuery == null) {
                aggregateBasedQuery = lookup.aggregateBasedQuery();
            }
        }

        if (widensNothing(requested, queries, aggregateBasedQuery)) {
            return delegate.source(condition, resumePositionCallback);
        }

        SnapshotTransformer transformer =
                new SnapshotTransformer(currentQuery, targets, identitiesOf(queries), aggregateBasedQuery);
        SourcingStrategy.Snapshot widened = new SourcingStrategy.Snapshot(
                List.copyOf(queries), aggregateBasedQuery, requested.identifier(), requested.maximumPosition()
        );

        return delegate.source(SourcingCondition.conditionFor(widened, condition.criteria()), resumePositionCallback)
                       .mapMessage(transformer::transformIfSnapshot);
    }

    /*
     * Returns whether the chain added nothing to the requested lookup, in which case there is nothing to transform and
     * sourcing proceeds as requested.
     */
    private static boolean widensNothing(SourcingStrategy.Snapshot requested,
                                         Set<SnapshotQuery> queries,
                                         @Nullable SnapshotQuery aggregateBasedQuery) {
        return queries.size() == requested.queries().size()
                && Objects.equals(aggregateBasedQuery, requested.aggregateBasedQuery());
    }

    private static Set<VersionedType> identitiesOf(Set<SnapshotQuery> queries) {
        Set<VersionedType> identities = new LinkedHashSet<>();

        for (SnapshotQuery query : queries) {
            for (String version : query.acceptableVersions()) {
                identities.add(VersionedType.of(query.qualifiedName(), version));
            }
        }

        return identities;
    }

    @Override
    public void appendEvent(EventMessage eventMessage) {
        delegate.appendEvent(eventMessage);
    }

    @Override
    public void onAppend(Consumer<EventMessage> callback) {
        delegate.onAppend(callback);
    }

    @Override
    public void overrideAppendCondition(UnaryOperator<AppendCondition> conditionOverride) {
        delegate.overrideAppendCondition(conditionOverride);
    }

    @Override
    public ConsistencyMarker appendPosition() {
        return delegate.appendPosition();
    }

    /*
     * Transforms a snapshot found for one sourcing request into the type the entity expects. The snapshot is passed on
     * as found when it already is of that type, or when it cannot be transformed; the entity rejects the latter.
     */
    private final class SnapshotTransformer {

        private final SnapshotQuery currentQuery;
        private final List<VersionedType> targets;
        private final Set<VersionedType> identities;
        private final @Nullable SnapshotQuery aggregateBasedQuery;

        private SnapshotTransformer(SnapshotQuery currentQuery,
                                    List<VersionedType> targets,
                                    Set<VersionedType> identities,
                                    @Nullable SnapshotQuery aggregateBasedQuery) {
            this.currentQuery = currentQuery;
            this.targets = targets;
            this.identities = identities;
            this.aggregateBasedQuery = aggregateBasedQuery;
        }

        private EventMessage transformIfSnapshot(EventMessage message) {
            return message instanceof SnapshotEventMessage snapshotMessage ? transform(snapshotMessage) : message;
        }

        private EventMessage transform(SnapshotEventMessage message) {
            VersionedType fromType = message.snapshotType();

            if (isAcceptedByCurrentQuery(fromType)) {
                return message;
            }

            boolean aggregateBased =
                    !identities.contains(VersionedType.of(fromType.qualifiedName(), fromType.version()))
                            && aggregateBasedQuery != null
                            && aggregateBasedQuery.qualifiedName().equals(fromType.qualifiedName())
                            && aggregateBasedQuery.accepts(fromType.version());
            Snapshot snapshot = message.payload();

            try {
                for (VersionedType toType : targets) {
                    Object state =
                            chain.transform(fromType, aggregateBased, snapshot.payload(), toType, converter, context);

                    if (state != null) {
                        return new SnapshotEventMessage(
                                toType.qualifiedName(),
                                new Snapshot(snapshot.position(), toType.version(), state, snapshot.timestamp(),
                                             snapshot.metadata())
                        );
                    }
                }
            }
            catch (RuntimeException e) {
                logger.warn("Snapshot of {} could not be transformed into {}, sourcing in full instead",
                            fromType, currentQuery.qualifiedName(), e);
            }

            /*
             * No transformation produced a snapshot of an expected type, because none leads there, a mapper dropped
             * the snapshot by returning null, or transforming it failed. Passing it on as found makes the entity
             * reject it, and source itself in full instead.
             */

            return message;
        }

        private boolean isAcceptedByCurrentQuery(VersionedType fromType) {
            return fromType.qualifiedName().equals(currentQuery.qualifiedName())
                    && currentQuery.accepts(fromType.version());
        }
    }
}

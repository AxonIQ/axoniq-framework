/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.multitenancy.util;

import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.conversion.Converter;
import org.axonframework.eventsourcing.snapshot.api.Snapshot;
import org.axonframework.eventsourcing.snapshot.api.SnapshotMatch;
import org.axonframework.eventsourcing.snapshot.api.SnapshotQuery;
import org.axonframework.eventsourcing.snapshot.store.SnapshotStore;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A {@link SnapshotStore} test double that both records how often it was loaded from and stored to, and keeps the
 * stored snapshots in memory. Tests can assert which tenant's store a routing snapshot store delegated to, and that a
 * snapshot stored under one tenant is only loaded back from that same tenant's store.
 */
public class RecordingSnapshotStore implements SnapshotStore {

    private final Map<Object, Snapshot> snapshotsByIdentifier = new ConcurrentHashMap<>();

    private int loadCount;
    private int storeCount;
    private @Nullable SnapshotQuery lastAggregateBasedQuery;

    /**
     * Returns how often a snapshot was read from {@code this} store, so a test can assert which tenant's store served
     * the read.
     *
     * @return how often {@link #load(QualifiedName, Object, ProcessingContext)} was called
     */
    public int loadCount() {
        return loadCount;
    }

    /**
     * Returns the aggregate-based query given to the most recent query load, so a test can assert it reached
     * {@code this} store.
     *
     * @return the aggregate-based query of the most recent query load, or {@code null} if it had none
     */
    public @Nullable SnapshotQuery lastAggregateBasedQuery() {
        return lastAggregateBasedQuery;
    }

    /**
     * Returns how often a snapshot was written to {@code this} store.
     *
     * @return how often {@link #store(QualifiedName, Object, Snapshot, ProcessingContext)} was called
     */
    public int storeCount() {
        return storeCount;
    }

    @Override
    @Nullable
    public Converter converter() {
        return null;
    }

    @Override
    public CompletableFuture<Void> store(QualifiedName qualifiedName, Object identifier, Snapshot snapshot,
                                         @Nullable ProcessingContext context) {
        storeCount++;
        snapshotsByIdentifier.put(identifier, snapshot);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<@Nullable SnapshotMatch> load(List<SnapshotQuery> queries,
                                                           @Nullable SnapshotQuery aggregateBasedQuery,
                                                           Object identifier,
                                                           @Nullable ProcessingContext context) {
        lastAggregateBasedQuery = aggregateBasedQuery;
        return load(queries, identifier, context);
    }

    @Override
    public CompletableFuture<@Nullable Snapshot> load(QualifiedName qualifiedName, Object identifier,
                                                      @Nullable ProcessingContext context) {
        loadCount++;
        return CompletableFuture.completedFuture(snapshotsByIdentifier.get(identifier));
    }

    @Override
    public void describeTo(ComponentDescriptor descriptor) {
        // No-op - not required for testing
    }
}

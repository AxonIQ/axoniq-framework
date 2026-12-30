/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.multitenancy.util;

import org.axonframework.conversion.Converter;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.SnapshotEventMessage;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.SourcingStrategy;
import org.axonframework.eventsourcing.snapshot.api.Snapshot;
import org.axonframework.eventsourcing.snapshot.store.SnapshotStore;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * An {@link EventStorageEngine} test double that resolves snapshots itself, standing in for an engine such as
 * {@code PostgresqlEventStorageEngine}.
 * <p>
 * It is its own {@link SnapshotStore}, backed by a {@link RecordingSnapshotStore}, so a tenant factory returning it as
 * both the engine and the snapshot store leaves it undecorated. When sourced with the
 * {@link SourcingStrategy.Snapshot} strategy it reads the snapshot of the requested identifier and leads its stream
 * with a {@link SnapshotEventMessage}, in a single call.
 * <p>
 * Extends {@link RecordingEventStorageEngine} for the recording it shares with it, so
 * {@link #sourcedWithSnapshotStrategy()} tells whether that strategy reached this engine at all, which is what proves
 * it was not consumed above the tenant fan-out.
 */
public class RecordingSnapshotResolvingEventStorageEngine extends RecordingEventStorageEngine implements SnapshotStore {

    private final RecordingSnapshotStore snapshots = new RecordingSnapshotStore();

    /**
     * Returns how often a snapshot was read from {@code this} engine, counting both routes: an explicit load and a
     * snapshot resolved within a sourcing call.
     *
     * @return how often a snapshot was read, whether through {@link #load(QualifiedName, Object, ProcessingContext)} or
     * within a snapshot sourcing
     */
    public int loadCount() {
        return snapshots.loadCount();
    }

    /**
     * Returns how often a snapshot was written to {@code this} engine.
     *
     * @return how often {@link #store(QualifiedName, Object, Snapshot, ProcessingContext)} was called
     */
    public int storeCount() {
        return snapshots.storeCount();
    }

    @Override
    public MessageStream<EventMessage> source(SourcingCondition condition, @Nullable ProcessingContext context) {
        MessageStream<EventMessage> sourced = super.source(condition, context);
        if (condition.strategy() instanceof SourcingStrategy.Snapshot snapshotStrategy) {
            Snapshot snapshot = snapshots.load(snapshotStrategy.qualifiedName(),
                                              snapshotStrategy.identifier(),
                                              context)
                                        .orTimeout(5, TimeUnit.SECONDS)
                                        .join();
            if (snapshot != null) {
                return MessageStream.<EventMessage>just(
                        new SnapshotEventMessage(snapshotStrategy.qualifiedName(), snapshot)
                ).concatWith(sourced);
            }
        }
        return sourced;
    }

    @Override
    @Nullable
    public Converter converter() {
        return snapshots.converter();
    }

    @Override
    public CompletableFuture<Void> store(QualifiedName qualifiedName, Object identifier, Snapshot snapshot,
                                         @Nullable ProcessingContext context) {
        return snapshots.store(qualifiedName, identifier, snapshot, context);
    }

    @Override
    public CompletableFuture<@Nullable Snapshot> load(QualifiedName qualifiedName, Object identifier,
                                                      @Nullable ProcessingContext context) {
        return snapshots.load(qualifiedName, identifier, context);
    }
}

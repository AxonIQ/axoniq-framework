/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.eventhandling.deadletter;

import io.axoniq.framework.messaging.deadletter.GenericDeadLetter;
import org.axonframework.messaging.core.Context;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.jspecify.annotations.Nullable;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Remembers the events of batches that were rolled back, with the errors that must dead-letter them once they are
 * delivered again.
 * <p>
 * A failing event handler can break the transaction it shares with the
 * {@link io.axoniq.framework.messaging.deadletter.SequencedDeadLetterQueue}, in which case storing the dead letter is
 * rolled back too. The error is then the only thing left to dead-letter the event with, in the transaction of a later
 * attempt.
 * <p>
 * An event is only marked for dead-lettering when it fails after it was part of a batch that was rolled back. The first
 * failure may be caused by the transaction, for example, because the connection was lost, instead of by the event.
 * Within one batch, only the first failure marks an event. Later events of that batch may fail because of the first.
 * <p>
 * This state is kept in memory. When another node claims the segment, that node makes the same attempts once more.
 * Events that are not delivered to this node again are forgotten after {@link #RETENTION}.
 *
 * @author Stefan Mirkovic
 * @since 5.5.0
 */
class RolledBackEvents {

    /**
     * How long an event is remembered after its batch was rolled back. Well over the longest time an event processor
     * waits before it retries a batch.
     */
    static final Duration RETENTION = Duration.ofHours(1);

    private final Context.ResourceKey<Batch> batchKey = Context.ResourceKey.withLabel("deadLetterBatch");
    private final Map<Key, RolledBack> rolledBackEvents = new ConcurrentHashMap<>();

    /**
     * Registers that the given {@code event} is handled in the given {@code context}, so that it is remembered when
     * that {@code context} fails.
     *
     * @param event   the event that is handled
     * @param context the context the event is handled in
     * @return the outcome of the last attempt to handle the given {@code event}, or an empty {@code Optional} when it
     * was not part of a batch that was rolled back
     */
    Optional<Attempt> register(EventMessage event, ProcessingContext context) {
        Key key = keyOf(event, context);
        Attempt lastAttempt = lastAttempt(key);
        batchOf(context).attempts().put(key, lastAttempt == null ? Attempt.UNMARKED : lastAttempt);
        return Optional.ofNullable(lastAttempt);
    }

    /**
     * Registers that handling the given {@code event} failed with the given {@code error}. Marks the {@code event} for
     * dead-lettering when it was part of a batch that was rolled back.
     *
     * @param event   the event that failed
     * @param error   the error handling the event failed with
     * @param context the context the event was handled in
     */
    void failed(EventMessage event, Throwable error, ProcessingContext context) {
        Key key = keyOf(event, context);
        Batch batch = batchOf(context);
        boolean firstFailure = batch.failed().compareAndSet(false, true);
        if (firstFailure && lastAttempt(key) != null) {
            batch.attempts().put(key, new Attempt(error));
        }
    }

    /**
     * Removes the mark of the given {@code event}, so that a next attempt invokes the event handler again.
     *
     * @param event   the event that could not be dead-lettered
     * @param context the context the event was handled in
     */
    void unmark(EventMessage event, ProcessingContext context) {
        batchOf(context).attempts().put(keyOf(event, context), Attempt.UNMARKED);
    }

    /**
     * Forgets all events, for example, because the event processor is reset.
     */
    void clear() {
        rolledBackEvents.clear();
    }

    private @Nullable Attempt lastAttempt(Key key) {
        RolledBack rolledBack = rolledBackEvents.get(key);
        return rolledBack == null ? null : rolledBack.attempt();
    }

    private Batch batchOf(ProcessingContext context) {
        Batch created = new Batch(new ConcurrentHashMap<>(), new AtomicBoolean());
        Batch existing = context.putResourceIfAbsent(batchKey, created);
        if (existing != null) {
            return existing;
        }
        AtomicBoolean committed = new AtomicBoolean();
        context.runOnAfterCommit(c -> {
            committed.set(true);
            created.attempts().keySet().forEach(rolledBackEvents::remove);
        });
        context.onError((c, phase, error) -> {
            if (!committed.get()) {
                remember(created);
            }
        });
        return created;
    }

    private void remember(Batch batch) {
        Instant now = GenericDeadLetter.clock.instant();
        Instant expired = now.minus(RETENTION);
        rolledBackEvents.values().removeIf(rolledBack -> rolledBack.at().isBefore(expired));
        batch.attempts().forEach((key, attempt) -> rolledBackEvents.put(key, new RolledBack(attempt, now)));
    }

    private static Key keyOf(EventMessage event, ProcessingContext context) {
        return new Key(Segment.fromContext(context).orElse(null), event.identifier());
    }

    /**
     * The outcome of an attempt to handle an event in a batch that was rolled back.
     *
     * @param error the error to dead-letter the event with, or {@code null} when the event is to be handled again
     */
    record Attempt(@Nullable Throwable error) {

        private static final Attempt UNMARKED = new Attempt(null);
    }

    private record Key(@Nullable Segment segment, String eventIdentifier) {

    }

    private record Batch(Map<Key, Attempt> attempts, AtomicBoolean failed) {

    }

    private record RolledBack(Attempt attempt, Instant at) {

    }
}

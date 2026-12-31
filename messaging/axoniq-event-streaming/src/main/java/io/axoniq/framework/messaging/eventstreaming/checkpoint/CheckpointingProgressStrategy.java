/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.eventstreaming.checkpoint;

import io.axoniq.license.entitlement.EntitlementManager;
import org.axonframework.common.FutureUtils;
import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.processing.streaming.progress.SegmentProgressContext;
import org.axonframework.messaging.eventhandling.processing.streaming.progress.SegmentProgressStrategy;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingTokenUtils;
import org.axonframework.messaging.eventhandling.processing.streaming.token.WrappedToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.invoke.MethodHandles;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static org.axonframework.common.FutureUtils.emptyCompletedFuture;
import static org.axonframework.common.FutureUtils.joinAndUnwrap;

/**
 * {@link SegmentProgressStrategy} that lets self-checkpointing {@link Checkpointing} units manage when their segment's
 * stored {@link TrackingToken} advances. The progress-persistence counterpart of the self-checkpointing protocol: it
 * collects the safe positions reported by the segment's participants, reconciles them to a single agreed token, and
 * persists that through the {@link SegmentProgressContext}.
 * <p>
 * It runs in one of two modes, fixed per processor at construction:
 * <ul>
 *     <li><b>Auto</b> ({@code autoCheckpointing == true}): at least one ordinary handler is co-located with the
 *     participants, so a checkpoint at the batch-end token is requested every batch and the participants are driven to
 *     cover it; they cannot defer the stored token.</li>
 *     <li><b>Fully-deferred</b> ({@code autoCheckpointing == false}): every handler is a participant, so the stored
 *     token advances on an explicit {@link CheckpointTrigger} request, and without one only past skipped events.</li>
 * </ul>
 * <p>
 * Right before it stores a token, the strategy lets every participant write what belongs with that token, through
 * {@link Checkpointing#onCheckpointStore(Segment, TrackingToken, ProcessingContext)}. A participant that writes its
 * projection there, in the transaction of the given {@link ProcessingContext}, commits the projection and the token
 * together or not at all. After a restart, such a projection matches the stored token.
 * <p>
 * <b>Internal API.</b> This class is marked {@link Internal}: it is part of the self-checkpointing support, intended
 * primarily for internal and advanced use, and its shape may change in a minor or patch release.
 *
 * @author Allard Buijze
 * @see Checkpointing
 * @see CheckpointTrigger
 * @since 5.3.0
 */
@Internal
public final class CheckpointingProgressStrategy implements SegmentProgressStrategy {

    private static final Logger logger = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
    /**
     * How long a fully-deferred agreement may stay open before a warning is logged. Matches the default timeout that
     * {@link FutureUtils#joinAndUnwrap(CompletableFuture)} gives an agreement awaited on the worker thread.
     */
    private static final Duration DEFAULT_AGREEMENT_WARNING_THRESHOLD = Duration.ofSeconds(30);

    private final SegmentProgressContext context;
    private final List<Checkpointing> participants;
    private final boolean autoCheckpointing;
    // The claim of the segment is checked only when both are set.
    private final @Nullable TokenStore tokenStore;
    private final @Nullable String processorName;

    /**
     * The pending segment-scoped checkpoint request: the position any participant declared safe, forward-merged via
     * {@link TrackingToken#upperBound(TrackingToken)}. Set from arbitrary threads through the {@link CheckpointTrigger}
     * (and by this strategy itself every batch in auto mode); consumed on the worker thread.
     */
    private final AtomicReference<@Nullable TrackingToken> requestedCheckpoint = new AtomicReference<>();
    /**
     * Guards the {@link CheckpointTrigger} once the segment is released. Set during {@link #onAbort()}; once set, a
     * checkpoint request is a no-op (a late async-write acknowledgement has no safe point left to record).
     */
    private final AtomicBoolean checkpointsReleased = new AtomicBoolean();
    /**
     * Fully-deferred mode only: the agreement the participants did not reach at once. While it is not done, requests
     * wait in {@link #requestedCheckpoint}, so a participant is not asked again while it still works toward the
     * previous request. It completes once its outcome is recorded.
     */
    private final AtomicReference<CompletableFuture<?>> awaitedAgreement =
            new AtomicReference<>(emptyCompletedFuture());
    /**
     * Fully-deferred mode only: a position the participants agreed to off the worker thread, stored by the next cycle
     * without asking them again.
     */
    private final AtomicReference<@Nullable TrackingToken> agreedCheckpoint = new AtomicReference<>();
    /**
     * Fully-deferred mode only: the failure of an agreement awaited off the worker thread, which fails the next cycle.
     */
    private final AtomicReference<@Nullable Throwable> failedAgreement = new AtomicReference<>();
    private final Duration agreementWarningThreshold;
    private final CheckpointTrigger trigger = this::onCheckpointRequested;
    // The consumed position at the claim, then after each committed cycle. A failed batch does not move it.
    private volatile @Nullable TrackingToken committedToken;

    /**
     * Constructs a {@code CheckpointingProgressStrategy} bound to the given {@code context}.
     *
     * @param context           the work package's progress context to persist progress through
     * @param participants      the self-checkpointing units on this segment; must not be empty
     * @param autoCheckpointing {@code true} when an ordinary handler is co-located (auto mode), {@code false} when every
     *                          handler is self-checkpointing (fully-deferred)
     */
    public CheckpointingProgressStrategy(SegmentProgressContext context,
                                         List<Checkpointing> participants,
                                         boolean autoCheckpointing) {
        this(context, participants, autoCheckpointing, null, null);
    }

    /**
     * Creates a strategy that also checks the claim of the segment, see
     * {@link Checkpointing#onCheckpointStore(Segment, TrackingToken, ProcessingContext)}.
     *
     * @param context           the context of the segment this strategy keeps the progress of
     * @param participants      the self-checkpointing components of the segment
     * @param autoCheckpointing {@code true} when an ordinary handler shares the processor
     * @param tokenStore        the token store holding the claim of the segment, or {@code null} to not check it
     * @param processorName     the name of the processor the claim is held under, or {@code null} to not check it
     */
    public CheckpointingProgressStrategy(SegmentProgressContext context,
                                         List<Checkpointing> participants,
                                         boolean autoCheckpointing,
                                         @Nullable TokenStore tokenStore,
                                         @Nullable String processorName) {
        this(context, participants, autoCheckpointing, tokenStore, processorName, DEFAULT_AGREEMENT_WARNING_THRESHOLD);
    }

    /**
     * Constructs a {@code CheckpointingProgressStrategy} that warns once an agreement awaited off the worker thread
     * stays open longer than the given {@code agreementWarningThreshold}. Package-private, so tests can use a short
     * threshold.
     *
     * @param context                   the work package's progress context to persist progress through
     * @param participants              the self-checkpointing units on this segment; must not be empty
     * @param autoCheckpointing         {@code true} when an ordinary handler is co-located (auto mode), {@code false}
     *                                  when every handler is self-checkpointing (fully-deferred)
     * @param agreementWarningThreshold how long an agreement may stay open before a warning is logged
     */
    CheckpointingProgressStrategy(SegmentProgressContext context,
                                  List<Checkpointing> participants,
                                  boolean autoCheckpointing,
                                  Duration agreementWarningThreshold) {
        this(context, participants, autoCheckpointing, null, null, agreementWarningThreshold);
    }

    private CheckpointingProgressStrategy(SegmentProgressContext context,
                                          List<Checkpointing> participants,
                                          boolean autoCheckpointing,
                                          @Nullable TokenStore tokenStore,
                                          @Nullable String processorName,
                                          Duration agreementWarningThreshold) {
        this.context = requireNonNull(context, "The SegmentProgressContext may not be null.");
        this.participants = List.copyOf(requireNonNull(participants, "The participants may not be null."));
        if (this.participants.isEmpty()) {
            throw new IllegalArgumentException("The participants may not be empty.");
        }
        this.autoCheckpointing = autoCheckpointing;
        this.tokenStore = tokenStore;
        this.processorName = processorName;
        this.agreementWarningThreshold =
                requireNonNull(agreementWarningThreshold, "The agreement warning threshold may not be null.");
        EntitlementManager.INSTANCE.registerAddon(CheckpointingAxoniqAddon.class);
    }

    @Override
    public void contributeBatchResources(ProcessingContext processingContext) {
        // Expose the per-segment trigger so a handler may request checkpoints via a CheckpointTrigger parameter.
        processingContext.putResource(CheckpointTrigger.RESOURCE_KEY, trigger);
    }

    /**
     * Decides <em>which</em> token (if any) to store for this cycle and persists it through the context.
     * <ul>
     *     <li><b>Auto mode</b> checkpoints at the batch-end token ({@code lastConsumedToken}); a participant is
     *     therefore forced to cover it.</li>
     *     <li><b>Fully-deferred mode</b> stores the requested position when a participant explicitly requested a
     *     checkpoint, once the participants agree to it. When they cannot agree at once, the agreement is awaited off
     *     the worker thread, so the worker keeps handing over events: a participant may only agree once its work up to
     *     that position is safe, and that work may wait for events this very worker still has to hand over. Nothing is
     *     stored meanwhile, and requests wait until the agreement is done. The next cycle then stores the agreed
     *     position, or fails when the agreement failed, exactly like an agreement that fails at once. Without a
     *     request, it stores the consumed position when the stored token already covers every event handed to the
     *     participants, so the segment only moved past skipped events.</li>
     * </ul>
     * A requested or batch-end position is stored only after the participants are {@link #reconcile(Map) reconciled}
     * to a single agreed position, so no participant is left ahead of the stored token. The skipped-events position
     * needs no participant, so it is stored directly. A store is skipped when nothing is to be checkpointed.
     */
    @Override
    public CompletableFuture<Void> onBatchCommit(ProcessingContext processingContext) {
        processingContext.runOnAfterCommit(committed -> committedToken = context.lastConsumedToken());
        Throwable failure = failedAgreement.getAndSet(null);
        if (failure != null) {
            return CompletableFuture.failedFuture(failure);
        }
        TrackingToken agreedEarlier = agreedCheckpoint.getAndSet(null);
        if (agreedEarlier != null) {
            return store(agreedEarlier, processingContext, false);
        }
        if (!awaitedAgreement.get().isDone()) {
            return emptyCompletedFuture();
        }
        TrackingToken pending = requestedCheckpoint.getAndSet(null);
        if (!autoCheckpointing && pending == null) {
            return store(skippedEventsPosition(), processingContext, false);
        }
        TrackingToken consumed = context.lastConsumedToken();
        // The auto component(s) are durable to the batch-end token within this transaction: cover at least there.
        TrackingToken requested = autoCheckpointing
                ? (pending == null || consumed == null ? consumed : furthest(pending, consumed))
                : pending;
        if (requested == null) {
            return emptyCompletedFuture();
        }
        var agreement = requestEach(participant -> requestAdvance(participant, requested)).thenCompose(this::reconcile);
        // In auto mode, the co-located handlers commit with this batch, so its token must be stored with it.
        if (autoCheckpointing || agreement.isDone()) {
            return persistOnCallingThread(agreement, processingContext, false);
        }
        awaitOffWorkerThread(requested, agreement);
        return emptyCompletedFuture();
    }

    /**
     * Awaits the given fully-deferred {@code agreement} off the worker thread and records its outcome for the next
     * cycle: the agreed position to store, or the failure that fails that cycle. A released segment runs no further
     * cycle, so its final checkpoint comes from {@link #onSegmentReleased(ProcessingContext)} alone. Logs a warning
     * when the agreement stays open longer than the {@code agreementWarningThreshold}, as the stored token does not
     * advance meanwhile.
     */
    private void awaitOffWorkerThread(TrackingToken requested, CompletableFuture<@Nullable TrackingToken> agreement) {
        var recorded = agreement.whenComplete((agreed, error) -> {
            if (error != null) {
                failedAgreement.set(FutureUtils.unwrap(error));
            } else {
                agreedCheckpoint.set(agreed);
            }
        });
        awaitedAgreement.set(recorded);
        // Wake the worker only once the agreement counts as done, so the requests that waited for it are seen.
        recorded.whenComplete((ignored, error) -> context.scheduleWorker());
        CompletableFuture.delayedExecutor(agreementWarningThreshold.toMillis(), TimeUnit.MILLISECONDS).execute(() -> {
            if (!agreement.isDone() && !checkpointsReleased.get()) {
                logger.warn("The checkpointing components of {} have not agreed on checkpoint {} for {}ms. The stored "
                                    + "token does not advance until they do. A component that cannot reach it should "
                                    + "complete its future exceptionally.",
                            context.segment(), requested, agreementWarningThreshold.toMillis());
            }
        });
    }

    /**
     * Returns the consumed position when the stored token covers the last event handed to the participants, and
     * {@code null} otherwise. Every event between those positions was skipped, so storing the consumed position needs
     * no participant: on a restart, the segment would skip those events again.
     */
    private @Nullable TrackingToken skippedEventsPosition() {
        TrackingToken handled = context.lastHandledToken();
        TrackingToken stored = context.lastStoredToken();
        return handled == null || (stored != null && TrackingTokenUtils.coversWhenUnwrapped(stored, handled))
                ? context.lastConsumedToken()
                : null;
    }

    @Override
    public boolean hasPendingWork() {
        // Out-of-band signal only: an agreement outcome, or a request no awaited agreement holds back, needs a cycle.
        return failedAgreement.get() != null
                || agreedCheckpoint.get() != null
                || (requestedCheckpoint.get() != null && awaitedAgreement.get().isDone());
    }

    @Override
    public void onSegmentClaimed() {
        Segment segment = context.segment();
        TrackingToken from = context.lastConsumedToken();
        committedToken = from;
        participants.forEach(participant -> participant.onSegmentClaimed(segment, from, trigger));
    }

    /**
     * Performs the final checkpoint for the segment being released: asks each participant to drain toward
     * the {@link #releasePosition() release position} through
     * {@link Checkpointing#onSegmentReleased(Segment, TrackingToken)}, then
     * {@link #reconcile(Map) reconciles} their reported positions to a single agreed token and persists that within the
     * given {@code context} (if it advances). Only when reconciliation cannot be reached (a lagging participant fails to
     * cover the agreed position) does it fall back to persisting the
     * {@link TrackingTokenUtils#lowerBound(java.util.Collection) lowerBound} of the reported tokens, so the claim can still be
     * released and the uncovered tail is simply reprocessed on the next claim.
     */
    @Override
    public CompletableFuture<Void> onSegmentReleased(ProcessingContext processingContext) {
        Segment segment = context.segment();
        TrackingToken upTo = releasePosition();
        if (upTo == null) {
            // Nothing was ever handled by this segment: there is no position to drain the participants toward, nor
            // anything to store.
            return emptyCompletedFuture();
        }
        return persistOnCallingThread(requestEach(participant -> participant.onSegmentReleased(segment, upTo)
                                                     .thenApply(this::resolveLatest))
                .thenCompose(reported -> reconcile(reported).exceptionally(error -> {
                    // The claim must still be released: if the components cannot be reconciled, fall back to the
                    // lowest reported safe token (which may cause idempotent reprocessing of the gap on the next claim).
                    logger.warn("Could not reconcile the release checkpoint for {} across components; "
                                        + "storing the lowest reported safe token.",
                                segment, error);
                    return TrackingTokenUtils.lowerBound(reported.values());
                })), processingContext, true)
                // The claim must be released regardless of whether a final token could be stored: if a component's
                // release future failed (so no safe token could even be determined) or the store itself failed, leave
                // the stored token where it is and let the uncovered tail be reprocessed from there on the next claim.
                // Completing normally here ensures the Coordinator still releases the claim.
                .exceptionallyCompose(error -> {
                    logger.warn("Failed to store a final checkpoint on release of {}; releasing the claim without "
                                        + "advancing the stored token. The uncovered tail will be reprocessed on the "
                                        + "next claim.",
                                segment, error);
                    return emptyCompletedFuture();
                });
    }

    /**
     * Returns the position the participants drain toward on release: the consumed position, unless a batch failed. The
     * events of a failed batch count as consumed, so then it is the position before that batch, whose events the next
     * claim delivers again.
     */
    private @Nullable TrackingToken releasePosition() {
        TrackingToken committed = committedToken;
        TrackingToken handled = context.lastHandledToken();
        return handled == null || (committed != null && TrackingTokenUtils.coversWhenUnwrapped(committed, handled))
                ? context.lastConsumedToken()
                : committed;
    }

    @Override
    public void onAbort() {
        // Deactivate the CheckpointTrigger before the release sequence runs: any late requestCheckpoint becomes a
        // no-op. The final safe token is taken solely from the onSegmentReleased return value.
        checkpointsReleased.set(true);
    }

    /**
     * Records a checkpoint request from a {@link CheckpointTrigger}, forward-merging {@code token} into the pending
     * segment-scoped request via {@link TrackingToken#upperBound(TrackingToken)} and waking the worker. Ignored once the
     * segment is released, or when {@code token} resolves to {@code null} (nothing safe yet).
     */
    private void onCheckpointRequested(@Nullable TrackingToken token) {
        TrackingToken resolved = resolveLatest(token);
        if (resolved == null || checkpointsReleased.get()) {
            // segment released, or nothing handled yet: a late async ack has no safe point to record, so ignore it
            return;
        }
        // The accumulator's `next` parameter is always `resolved`, but is typed by the reference's @Nullable element
        // type; using the null-checked `resolved` keeps the non-null contract of TrackingToken#upperBound intact.
        requestedCheckpoint.accumulateAndGet(resolved,
                                             (current, next) -> current == null
                                                     ? resolved
                                                     : furthest(current, resolved));
        context.scheduleWorker();
    }

    /**
     * Returns the furthest of two positions of this segment. After a merge both can be a merged token, for which
     * {@link TrackingToken#upperBound(TrackingToken)} fails. A wrapped token was advanced by the processor, so it holds
     * the complete position already.
     */
    private static TrackingToken furthest(TrackingToken current, TrackingToken next) {
        if (TrackingTokenUtils.coversWhenUnwrapped(current, next)) {
            return current;
        }
        return next instanceof WrappedToken ? next : current.upperBound(next);
    }

    /**
     * Drives the participants to a <em>single agreed</em> checkpoint position and returns it.
     * <p>
     * Storing the {@link TrackingToken#lowerBound(TrackingToken) lowerBound} of differing reported positions would leave
     * any component that advanced <em>further</em> than the stored token having to reprocess the events between the
     * stored token and its own position on the next claim (events it already made durable), which is only safe if that
     * processing is idempotent. To avoid relying on idempotency, this reconciles the reported positions: it takes the
     * highest reported position and re-requests every component that has not yet reached it (through
     * {@link Checkpointing#onCheckpointAdvanced(Segment, TrackingToken)}), repeating until every component reports the
     * same position.
     * <p>
     * This terminates: the agreed position only ever rises and is bounded by {@code lastConsumedToken} (a component
     * cannot be durable past what it was handed). A component that cannot reach the agreed position fails its future,
     * which fails the surrounding checkpoint without storing: the safe outcome.
     *
     * @param reported the latest position reported by each participant
     * @return the single position every participant has durably reached (or {@code null} if none reported one)
     */
    private CompletableFuture<@Nullable TrackingToken> reconcile(Map<Checkpointing, @Nullable TrackingToken> reported) {
        TrackingToken agreed = TrackingTokenUtils.upperBound(reported.values());
        if (agreed == null || reported.size() == 1) {
            // Nothing reported, or a single participant that trivially agrees with itself: no reconciliation needed.
            return CompletableFuture.completedFuture(agreed);
        }
        List<Checkpointing> laggards =
                reported.entrySet()
                        .stream()
                        .filter(entry -> entry.getValue() == null || !entry.getValue().covers(agreed))
                        .map(Map.Entry::getKey)
                        .toList();
        if (laggards.isEmpty()) {
            return CompletableFuture.completedFuture(agreed);
        }
        // Re-request the laggards to also reach `agreed` (keeping the others' positions), then reconcile again.
        // `agreed` only rises (bounded by lastConsumedToken), so this converges; a laggard that cannot reach it fails
        // the checkpoint via requestAdvance.
        return requestEach(participant -> laggards.contains(participant)
                ? requestAdvance(participant, agreed)
                : CompletableFuture.completedFuture(reported.get(participant)))
                .thenCompose(this::reconcile);
    }

    /**
     * Asks a single participant to ensure it is durable up to {@code target} and returns the (LATEST-resolved,
     * cover-validated) position it reports.
     */
    private CompletableFuture<TrackingToken> requestAdvance(Checkpointing participant, TrackingToken target) {
        return participant.onCheckpointAdvanced(context.segment(), target)
                          .thenApply(this::resolveLatest)
                          .thenApply(actual -> validateCovers(participant, actual, target));
    }

    /**
     * Enforces the actual-covers-requested contract; a violation (including a {@code null} report) fails the checkpoint
     * (no store).
     */
    private TrackingToken validateCovers(Checkpointing participant,
                                         @Nullable TrackingToken actual,
                                         TrackingToken requested) {
        if (actual == null || !TrackingTokenUtils.coversWhenUnwrapped(actual, requested)) {
            throw new IllegalStateException(
                    "Checkpointing component [" + participant + "] returned checkpoint token [" + actual
                            + "] that does not cover the requested position [" + requested + "]."
            );
        }
        return actual;
    }

    private CompletableFuture<Void> persistOnCallingThread(CompletableFuture<@Nullable TrackingToken> agreed,
                                                           ProcessingContext processingContext,
                                                           boolean release) {
        try {
            return store(joinAndUnwrap(agreed), processingContext, release);
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Lets every participant write what belongs with the token, then stores it, in the transaction of the context.
     */
    private CompletableFuture<Void> store(@Nullable TrackingToken token,
                                          ProcessingContext processingContext,
                                          boolean release) {
        try {
            if (token == null) {
                return context.persistProgress(null, processingContext);
            }
            if (release && tokenStore != null && processorName != null) {
                // A failed release still commits, so check the claim before any participant writes.
                joinAndUnwrap(tokenStore.extendClaim(processorName,
                                                     context.segment().getSegmentId(),
                                                     processingContext));
            }
            TrackingToken storedBefore = context.lastStoredToken();
            for (Checkpointing participant : participants) {
                joinAndUnwrap(participant.onCheckpointStore(context.segment(), token, processingContext));
            }
            return context.persistProgress(token, processingContext)
                          .thenCompose(stored -> extendClaimUnlessStored(storedBefore, processingContext));
        } catch (Exception e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    /**
     * Extends the claim when no token was stored, so a node that lost the segment cannot commit what the participants
     * wrote. Storing a token makes the same owner check.
     */
    private CompletableFuture<Void> extendClaimUnlessStored(@Nullable TrackingToken storedBefore,
                                                            ProcessingContext processingContext) {
        if (tokenStore == null || processorName == null || context.lastStoredToken() != storedBefore) {
            return emptyCompletedFuture();
        }
        return tokenStore.extendClaim(processorName, context.segment().getSegmentId(), processingContext);
    }

    /**
     * Resolves the {@link TrackingToken#LATEST} sentinel to the segment's {@code lastConsumedToken}: the latest position
     * actually handed to the handler. A component may use {@code LATEST} (via the {@link CheckpointTrigger} or as a
     * return value) to mean "checkpoint as far as you have given me" without tracking a concrete token; it is
     * deliberately <em>not</em> interpreted as the end of the stream. Any other token is returned unchanged, so the
     * sentinel never reaches the token algebra or the {@link TokenStore}.
     */
    private @Nullable TrackingToken resolveLatest(@Nullable TrackingToken token) {
        return TrackingToken.LATEST.equals(token) ? context.lastConsumedToken() : token;
    }

    /**
     * Invokes {@code request} on every participant concurrently, returning their reported tokens keyed by participant.
     */
    private CompletableFuture<Map<Checkpointing, @Nullable TrackingToken>> requestEach(
            Function<Checkpointing, CompletableFuture<@Nullable TrackingToken>> request
    ) {
        Map<Checkpointing, CompletableFuture<@Nullable TrackingToken>> futures = new LinkedHashMap<>();
        participants.forEach(participant -> futures.put(participant, request.apply(participant)));
        return CompletableFuture.allOf(futures.values().toArray(new CompletableFuture[0]))
                                .thenApply(ignored -> {
                                    Map<Checkpointing, @Nullable TrackingToken> reported = new LinkedHashMap<>();
                                    futures.forEach((participant, future) -> reported.put(participant, future.join()));
                                    return reported;
                                });
    }
}

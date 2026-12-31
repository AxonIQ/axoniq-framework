/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.messaging.eventstreaming.checkpoint.CheckpointTrigger;
import io.axoniq.framework.messaging.eventstreaming.checkpoint.Checkpointing;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken;
import org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingTokenUtils;
import org.axonframework.messaging.eventhandling.processing.streaming.token.WrappedToken;
import org.jspecify.annotations.Nullable;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static java.util.Objects.requireNonNull;
import static org.axonframework.common.BuilderUtils.assertPositive;

/**
 * A {@link Checkpointing} implementation dedicated for a {@link WorkflowEngine}, to separate check pointing behavior
 * from it.
 * <p>
 * This class has one job: coordinate checkpoint requests and complete
 * {@link #onCheckpointAdvanced(Segment, TrackingToken)} only after the host confirms that workflow-owned asynchronous
 * work is safe. It does not track processor progress or decide when the engine should switch to live mode.
 * <p>
 * Everything here is kept <em>per segment</em>. The processor hands out one {@link CheckpointTrigger} per claimed
 * segment, a request through it advances only that segment's stored token, and it is inert once that claim ends.
 * <p>
 * The trigger map is concurrent, and its updates are deliberately small: they never invoke processor or workflow
 * callbacks while a claim is being recorded or dropped. The coordinator callback supplied to
 * {@link #onCheckpointAdvanced(Segment, TrackingToken)} re-enters the support only after all the
 * {@link WorkflowExecution} latches (attached by the {@link CheckpointLatchCoordinator}) have been crossed.
 * <p>
 * A positive checkpoint interval forwards at most one checkpoint request per segment within that interval, so the
 * workflows are asked to reach a safe point less often under load. The stored token then lags by at most the events of
 * one interval, and those events are processed again after a crash.
 *
 * @author Simon Zambrovski
 * @author Steven van Beelen
 * @since 5.4.0
 */
@Internal
public class WorkflowEngineCheckpointingSupport implements Checkpointing {

    private final CheckpointLatchCoordinator checkpointLatchCoordinator;
    private final Map<Integer, CheckpointTrigger> segmentIdToTrigger = new ConcurrentHashMap<>();
    private final long checkpointIntervalNanos;
    private final Map<Integer, Long> lastForwardNanos = new ConcurrentHashMap<>();
    private final Map<Integer, TrackingToken> lastHandled = new ConcurrentHashMap<>();

    /**
     * Creates checkpointing support for a {@link WorkflowEngine} that forwards at most one checkpoint request per
     * segment within the given {@code checkpointInterval}.
     * <p>
     * Every forwarded request asks all workflows of the segment to reach a safe point, and the event processor stores
     * the position once they all have, while it keeps handing over events. A request that is not forwarded is
     * dropped, not deferred: the stored token stays at the last forwarded request until the next one or the release of
     * the segment. So the stored token lags by at most the events of one interval, also on a segment that goes idle,
     * and those events are processed again after a crash.
     *
     * @param checkpointLatchCoordinator adds a latch to coordinated {@link WorkflowExecution WorkflowExecutions} to
     *                                   ensure all have reached a safe point to advance the checkpoint
     * @param checkpointInterval         the minimum time, in milliseconds, between two forwarded checkpoint requests
     *                                   of the same segment, where {@code 0} forwards every request
     * @throws AxonConfigurationException if {@code checkpointInterval} is negative
     */
    public WorkflowEngineCheckpointingSupport(CheckpointLatchCoordinator checkpointLatchCoordinator,
                                              long checkpointInterval) {
        this.checkpointLatchCoordinator = requireNonNull(
                checkpointLatchCoordinator, "The CheckpointLatchCoordinator must not be null."
        );
        assertPositive(checkpointInterval, "The checkpoint interval must not be negative.");
        this.checkpointIntervalNanos = TimeUnit.MILLISECONDS.toNanos(checkpointInterval);
    }

    @Override
    public void onSegmentClaimed(Segment segment,
                                 @Nullable TrackingToken from,
                                 CheckpointTrigger trigger) {
        segmentIdToTrigger.put(segment.getSegmentId(), trigger);
        if (from != null) {
            lastHandled.put(segment.getSegmentId(), from);
        }
    }

    @Override
    public CompletableFuture<TrackingToken> onCheckpointAdvanced(Segment segment,
                                                                 TrackingToken requested) {
        CompletableFuture<TrackingToken> result = new CompletableFuture<>();
        completeWhenSafe(segment, requested, result);
        return result;
    }

    /**
     * Completes the given {@code result} with the {@code requested} token once the given {@code segment} holds no
     * unsafe checkpoint work, re-checking each time a latch is crossed.
     * <p>
     * Every re-check completes the same {@code result}, so no chain of futures builds up while the work stays unsafe
     * for many rounds. The coordinator attaches one latch to every unsafe execution, but only its first crossing
     * re-checks: later crossings of that latch are no-ops, so each crossing schedules at most one follow-up latch
     * instead of one per execution that shared the previous latch.
     * <p>
     * A failure to check or to attach a latch completes the {@code result} exceptionally. Re-checks run inside a latch
     * callback on a workflow thread, where a thrown exception would leave the {@code result} incomplete and skip the
     * other callbacks waiting on that execution.
     *
     * @param segment   the segment whose checkpoint is being advanced
     * @param requested the token to complete the {@code result} with
     * @param result    the future to complete once the checkpoint work of the {@code segment} is safe
     */
    private void completeWhenSafe(Segment segment,
                                  TrackingToken requested,
                                  CompletableFuture<TrackingToken> result) {
        try {
            if (!checkpointLatchCoordinator.hasUnsafeCheckpointWork(segment)) {
                result.complete(requested);
                return;
            }

            AtomicBoolean crossed = new AtomicBoolean();
            checkpointLatchCoordinator.addCheckpointLatch(segment, () -> {
                if (crossed.compareAndSet(false, true) && !result.isDone()) {
                    completeWhenSafe(segment, requested, result);
                }
            });
        } catch (RuntimeException e) {
            result.completeExceptionally(e);
        }
    }

    @Override
    public CompletableFuture<Void> onCheckpointStore(Segment segment,
                                                     TrackingToken token,
                                                     ProcessingContext processingContext) {
        return checkpointLatchCoordinator.onCheckpointStore(segment, token, processingContext);
    }

    @Override
    public CompletableFuture<TrackingToken> onSegmentReleased(Segment segment,
                                                              TrackingToken requested) {
        // The requested position also covers the events of a batch that failed before the engine handled them.
        var handled = lastHandled.get(segment.getSegmentId());
        var released = checkpointLatchCoordinator.holdsCheckpoint(segment)
                ? CompletableFuture.<TrackingToken>failedFuture(new IllegalStateException(
                        "Segment " + segment.getSegmentId() + " holds workflow work that is not durable yet"))
                : onCheckpointAdvanced(segment, requested).thenApply(safe -> handled);
        return released
                // Only this segment's trigger dies with its claim; the segments still held keep checkpointing.
                .whenComplete((ignored, cause) -> {
                    segmentIdToTrigger.remove(segment.getSegmentId());
                    lastForwardNanos.remove(segment.getSegmentId());
                    lastHandled.remove(segment.getSegmentId());
                });
    }

    /**
     * Get and sets the {@link CheckpointTrigger} from the given {@code context}.
     * <p>
     * A batch context carries both the segment being handled and that segment's {@link CheckpointTrigger}, so this
     * registers the trigger under its own segment even when the claim callback was missed.
     *
     * @param context the current processor context
     */
    void getAndSetTriggerFrom(ProcessingContext context) {
        Segment.fromContext(context).ifPresent(
                segment -> CheckpointTrigger.fromContext(context)
                                            .ifPresent(trigger -> onSegmentClaimed(segment, null, trigger))
        );
    }

    /**
     * Requests a checkpoint of the given {@code segment} to be made at the given {@code token}.
     * <p>
     * The request is dropped when this node does not currently hold the segment, which includes a request without a
     * segment to attribute it to. The trigger of a segment that is not claimed is inert and ignores requests anyway;
     * pushing the token through any other segment's trigger would advance that segment past events it never handled. A
     * request can also arrive for a segment this node holds whose trigger has not been registered yet, and is dropped
     * the same way. That is safe: the stored token merely stays behind, so the events are re-processed after a restart
     * instead of being skipped.
     *
     * @param segment the segment the requested position belongs to, ignored when {@code null}
     * @param token   the token to request, ignored when {@code null}
     */
    void requestCheckpoint(@Nullable Segment segment, @Nullable TrackingToken token) {
        if (segment != null && token != null) {
            // A finished workflow requests the position it started at, which must not move this one back.
            lastHandled.merge(segment.getSegmentId(), token,
                              (handled, next) -> TrackingTokenUtils.coversWhenUnwrapped(handled, next)
                                      ? handled
                                      : WrappedToken.advance(handled, next));
        }
        if (segment == null || token == null || checkpointLatchCoordinator.holdsCheckpoint(segment)) {
            return;
        }
        var trigger = segmentIdToTrigger.get(segment.getSegmentId());
        if (trigger != null && tryClaimForwardSlot(segment)) {
            trigger.requestCheckpoint(token);
        }
    }

    /**
     * Claims the right to forward a checkpoint request for the given {@code segment}, recording the time of the claim.
     * The map updates are compare-and-set, so of concurrent requests within one interval exactly one claims the slot.
     */
    private boolean tryClaimForwardSlot(Segment segment) {
        if (checkpointIntervalNanos == 0) {
            return true;
        }
        int segmentId = segment.getSegmentId();
        long now = System.nanoTime();
        Long last = lastForwardNanos.putIfAbsent(segmentId, now);
        if (last == null) {
            return true;
        }
        return now - last >= checkpointIntervalNanos && lastForwardNanos.replace(segmentId, last, now);
    }

    /**
     * Coordinates workflow work that must complete before checkpoint advancement.
     */
    @Internal
    public interface CheckpointLatchCoordinator {

        /**
         * Returns whether any {@link WorkflowExecution WorkflowExecutions} owned by the given {@code segment} still
         * makes checkpoint advancement unsafe.
         *
         * @param segment the segment whose checkpoint is being advanced
         * @return {@code true} when checkpoint advancement must wait, {@code false} otherwise
         */
        boolean hasUnsafeCheckpointWork(Segment segment);

        boolean holdsCheckpoint(Segment segment);

        /**
         * Adds a checkpoint latch across the current set of {@link WorkflowExecution WorkflowExecutions} owned by the
         * given {@code segment} that are still performing tasks for the supported {@link WorkflowEngine}.
         * <p>
         * The given {@code latch} should be attached to all {@code WorkflowExecutions} that still have tasks to
         * perform. Or in other terms, executions that are "unsafe" to checkpoint on
         *
         * @param segment the segment whose checkpoint is being advanced
         * @param latch   the latch to invoke after all unsafe {@link WorkflowExecution WorkflowExecutions} have reached
         *                it
         */
        void addCheckpointLatch(Segment segment, Runnable latch);

        /**
         * Invoked right before the processor stores the given {@code token}, in the transaction that stores it, so the
         * coordinator writes what belongs with that token in the same transaction. Defaults to doing nothing.
         *
         * @param segment           the segment the token is stored for
         * @param token             the position about to be stored
         * @param processingContext the context of the transaction that stores the token
         * @return a future completing once what belongs with {@code token} is written
         */
        default CompletableFuture<Void> onCheckpointStore(Segment segment,
                                                          TrackingToken token,
                                                          ProcessingContext processingContext) {
            return CompletableFuture.completedFuture(null);
        }
    }
}

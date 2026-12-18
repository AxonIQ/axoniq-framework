/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import org.axonframework.common.lock.LockFactory;
import org.axonframework.common.lock.PessimisticLockFactory;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Hibernates the idle workflows of a {@link WorkflowEngine}: a workflow that only waits for an external event or a
 * deadline leaves memory, and is restored from the event store when that event arrives or that deadline expires.
 * <p>
 * Residency follows the execution repository: a workflow is in memory while the {@link WorkflowExecutionRepository}
 * holds its execution. A lock per workflow id, from a {@link PessimisticLockFactory}, keeps hibernation, event delivery
 * and wakes of one workflow apart, so an event either reaches the execution in memory or finds the workflow hibernated,
 * never neither. The execution itself only reports whether it is at a safe point, through its
 * {@link WorkflowExecutionHibernationSupport}.
 * <p>
 * A cancellation takes no lock. Hibernation registers a stand-in {@link WorkflowCancellation} in place of the
 * execution's, which closes the execution's: a request that still reaches it fails, and a repeated request reaches the
 * stand-in.
 * <p>
 * Every idle scan interval, an idle scan asks the running executions in memory to hibernate. A hibernated workflow
 * keeps a timer for its nearest deadline and a stand-in {@link WorkflowCancellation}, and its wait association rows
 * stay in the index.
 * <p>
 * An event for a hibernated workflow never waits for the event store. It is queued for the workflow, and a wake on a
 * wake thread restores the workflow and hands it the queued events in order. Until then the segment holds its
 * checkpoint, so a crash or a release replays the queued events instead of skipping them.
 * <p>
 * When a segment is released or when the application stops, hibernated workflows are forgotten. With a
 * {@link WorkflowIndex} that keeps wake times, the next claim of the segment, on any node, adopts the hibernated
 * workflows that no event touched after the stored token, instead of loading them into memory. An adopted workflow
 * wakes only once the claim started its restored executions, so a wake never starts a body twice and never runs one
 * while the segment catches up. Without such an index, the next claim restores every running workflow of the segment,
 * and the next idle scan sends the idle ones out of memory again.
 * <p>
 * The {@link WorkflowEngine} creates a {@code WorkflowEngineHibernationSupport} when the hibernation setting of the
 * workflow module is enabled. The {@code WorkflowEngineHibernationSupport} is started and shut down by the
 * {@code WorkflowEngine} that owns it.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
final class WorkflowEngineHibernationSupport implements WorkflowEngineHibernation {

    private static final Logger logger = LoggerFactory.getLogger(WorkflowEngineHibernationSupport.class);
    // The lock that keeps a hibernation and the completion of a claim apart from a release of the same segment. Taken
    // after the lock of a workflow, never before it.
    private static final String SEGMENT_LOCK = "__segment-lock";
    // The wait before the first retry of a failed wake. Each next retry waits twice as long, up to the awaken retry
    // interval.
    private static final Duration FIRST_RETRY_DELAY = Duration.ofSeconds(1);
    // The most events queued for 1 hibernated workflow. An event that finds the queue full fails, so the processor
    // releases the segment and reads the queued events again once the workflows of the segment are back in memory.
    static final int MAX_QUEUED_EVENTS = 1000;
    // For a wake that needs nothing done to the restored execution before its body starts.
    private static final Consumer<WorkflowExecution> NO_OP = restored -> {
    };

    private final WorkflowScheduler scheduler;
    private final Clock clock;
    private final WorkflowExecutionRepository repository;
    private final WorkflowCancellationService cancellationService;
    private final UnsafeCheckpointWorkIndex checkpointWorkIndex;
    private final UnitOfWorkFactory unitOfWorkFactory;
    private final Supplier<Duration> restoreTimeout;
    private final WorkflowLoader loader;
    private final Duration idleScanInterval;
    private final Duration awakenRetryInterval;
    private final Executor wakeExecutor;
    private final Supplier<@Nullable WorkflowEngineIndexSupport> indexSupport;
    private final LockFactory lockFactory = PessimisticLockFactory.usingDefaults();
    private final Map<String, Hibernation> hibernations = new ConcurrentHashMap<>();
    // The hibernated workflows of each segment by segment id, so a segment's are found directly.
    private final Map<Integer, Set<String>> hibernatedBySegment = new ConcurrentHashMap<>();
    // The events that arrived for a hibernated workflow before a wake handed them over. Changed under the lock of the
    // workflow; the keys alone are read without it, to tell whether a segment holds its checkpoint.
    private final Map<String, List<EventMessage>> queuedEvents = new ConcurrentHashMap<>();
    // The claims of segments on this node, by segment id.
    private final Map<Integer, SegmentClaim> claims = new ConcurrentHashMap<>();
    // Cleared on stop, so no workflow hibernates after the hibernated ones are dropped.
    private volatile boolean running;
    private volatile WorkflowScheduler.@Nullable ScheduledTask nextIdleScan;

    /**
     * Creates the hibernation support of an engine.
     *
     * @param scheduler           schedules the idle scans and the deadlines of hibernated workflows
     * @param clock               the clock the scheduler measures deadlines with
     * @param repository          the repository of the engine's executions, which holds a workflow's execution
     *                            while it is in memory
     * @param cancellationService the cancellation registrations of the live workflows
     * @param checkpointWorkIndex the workflows with unsafe checkpoint work
     * @param unitOfWorkFactory   creates the unit of work of a wake outside event handling
     * @param restoreTimeout      the time a wake may take to load a workflow
     * @param loader              reads a hibernated workflow back from the event store
     * @param idleScanInterval    the time between 2 idle scans
     * @param awakenRetryInterval the longest wait before a failed wake is tried again
     * @param wakeExecutor        runs the wakes, which load from the store, so they never run on the timer thread or
     *                            the event processor thread
     * @param indexSupport        supplies the index support of the engine, or {@code null} without a
     *                            {@link WorkflowIndex}
     */
    WorkflowEngineHibernationSupport(WorkflowScheduler scheduler,
                                     Clock clock,
                                     WorkflowExecutionRepository repository,
                                     WorkflowCancellationService cancellationService,
                                     UnsafeCheckpointWorkIndex checkpointWorkIndex,
                                     UnitOfWorkFactory unitOfWorkFactory,
                                     Supplier<Duration> restoreTimeout,
                                     WorkflowLoader loader,
                                     Duration idleScanInterval,
                                     Duration awakenRetryInterval,
                                     Executor wakeExecutor,
                                     Supplier<@Nullable WorkflowEngineIndexSupport> indexSupport) {
        this.scheduler = Objects.requireNonNull(scheduler, "The WorkflowScheduler must not be null.");
        this.clock = Objects.requireNonNull(clock, "The Clock must not be null.");
        this.repository = Objects.requireNonNull(repository, "The WorkflowExecutionRepository must not be null.");
        this.cancellationService = Objects.requireNonNull(cancellationService,
                                                          "The WorkflowCancellationService must not be null.");
        this.checkpointWorkIndex = Objects.requireNonNull(checkpointWorkIndex,
                                                          "The UnsafeCheckpointWorkIndex must not be null.");
        this.unitOfWorkFactory = Objects.requireNonNull(unitOfWorkFactory, "The UnitOfWorkFactory must not be null.");
        this.restoreTimeout = Objects.requireNonNull(restoreTimeout, "The restore timeout must not be null.");
        this.loader = Objects.requireNonNull(loader, "The WorkflowLoader must not be null.");
        this.idleScanInterval = Objects.requireNonNull(idleScanInterval, "The idle scan interval must not be null.");
        this.awakenRetryInterval = Objects.requireNonNull(awakenRetryInterval,
                                                          "The awaken retry interval must not be null.");
        this.wakeExecutor = Objects.requireNonNull(wakeExecutor, "The wake Executor must not be null.");
        this.indexSupport = Objects.requireNonNull(indexSupport, "The index support supplier must not be null.");
    }

    /**
     * Starts the idle scans.
     */
    @Override
    public void start() {
        running = true;
        scheduleNextIdleScan();
    }

    /**
     * Stops the idle scans and forgets every hibernated workflow. An idle scan that is running finishes.
     */
    @Override
    public void stop() {
        try (var ignored = lockFactory.obtainLock(SEGMENT_LOCK)) {
            // Under the segment lock, so a hibernation is either recorded before this and dropped below, or sees it.
            running = false;
            claims.clear();
        }
        var scan = nextIdleScan;
        if (scan != null) {
            scan.cancel();
        }
        drop(Map.copyOf(hibernations));
    }

    /**
     * Asks every running execution in memory to hibernate at its next safe point.
     */
    void scanForIdleWorkflows() {
        for (var execution : repository.findAll()) {
            try {
                if (execution instanceof WorkflowHibernationProvider provider) {
                    provider.workflowHibernation().request();
                }
            } catch (RuntimeException e) {
                logger.warn("Could not ask workflow [{}] to hibernate.", execution.workflowId(), e);
            }
        }
    }

    /**
     * Enables hibernation for the given execution, which the engine just added to the repository.
     *
     * @param execution the execution that may hibernate from now on
     */
    @Override
    public void allow(WorkflowExecution execution) {
        if (execution instanceof WorkflowHibernationProvider provider) {
            provider.workflowHibernation().enable(this::hibernate);
        }
    }

    /**
     * Delivers the event to the given workflow: to its execution in memory, or, when it is hibernated, to the events
     * queued for it, which a wake hands to the restored workflow in order.
     * <p>
     * Never waits for the event store, so the event handler neither blocks nor fails on a wake. The first queued event
     * starts a wake, and the segment holds its checkpoint until that wake hands the queued events over.
     * <p>
     * At most {@value #MAX_QUEUED_EVENTS} events are queued for a workflow. An event that finds the queue full fails,
     * so the event processor releases the segment. The next claim of the segment restores the workflow and reads the
     * queued events again.
     *
     * @param workflowId the identifier of the workflow the event is for
     * @param event      the event to deliver
     * @param context    the context of the event, handed to the workflow with the event
     * @return {@code false} when the workflow is neither in memory nor hibernated here, so it belongs to another
     * engine, which is expected in multi-module setups
     * @throws IllegalStateException when the queue of the hibernated workflow is full
     */
    @Override
    public boolean deliver(String workflowId, EventMessage event, ProcessingContext context) {
        boolean firstQueued;
        try (var ignored = lockFactory.obtainLock(workflowId)) {
            var execution = repository.findById(workflowId);
            if (execution.isPresent()) {
                execution.get().onEvent(event, context);
                return true;
            }
            if (!hibernations.containsKey(workflowId)) {
                return false;
            }
            var queued = queuedEvents.computeIfAbsent(workflowId, id -> new ArrayList<>());
            if (queued.size() >= MAX_QUEUED_EVENTS) {
                throw new IllegalStateException(
                        "Workflow '" + workflowId + "' is hibernated with " + MAX_QUEUED_EVENTS
                                + " queued events that no wake handed over yet"
                );
            }
            queued.add(event);
            firstQueued = queued.size() == 1;
        }
        if (firstQueued) {
            wakeAsync(workflowId, NO_OP);
        }
        return true;
    }

    /**
     * Whether the given workflow is hibernated here.
     *
     * @param workflowId the identifier of the workflow
     * @return {@code true} when the workflow is hibernated here
     */
    @Override
    public boolean isHibernated(String workflowId) {
        return hibernations.containsKey(workflowId);
    }

    /**
     * Whether the given segment must keep its stored token where it is, because a hibernated workflow it owns has
     * queued events that no wake handed over yet. A crash or a release then replays those events instead of skipping
     * them.
     *
     * @param segment the segment whose checkpoint is asked for
     * @return {@code true} when a workflow the segment owns has queued events
     */
    @Override
    public boolean hasQueuedEvents(Segment segment) {
        return queuedEvents.keySet()
                           .stream()
                           .anyMatch(workflowId -> WorkflowSegmentOwnership.ownedBy(segment, workflowId));
    }

    /**
     * Starts a claim of the given segment. Its workflows hibernate only once the restore of the segment
     * {@link #claimed(SegmentClaim) completed} the claim.
     *
     * @param segment the segment being claimed
     * @return the claim, which the engine hands to {@link #claimed(SegmentClaim)} once the segment is restored
     */
    @Override
    public SegmentClaim claiming(Segment segment) {
        var claim = new SegmentClaim(segment);
        claims.put(segment.getSegmentId(), claim);
        return claim;
    }

    /**
     * Completes the given claim, so the segment's workflows may hibernate from now on. Does nothing when the segment
     * was released meanwhile, also when a later claim of the same segment id started since: that later claim is
     * completed by its own restore.
     *
     * @param claim the claim {@link #claiming(Segment)} returned
     */
    @Override
    public void claimed(SegmentClaim claim) {
        try (var ignored = lockFactory.obtainLock(SEGMENT_LOCK)) {
            if (claims.get(claim.segment.getSegmentId()) == claim) {
                claim.completed = true;
            }
        }
    }

    /**
     * Keeps the given workflow of a claimed segment hibernated instead of restoring it. It gets a deadline timer and a
     * stand-in cancellation as when it hibernated, but wakes only after {@link #arm(Segment)} for its segment.
     *
     * @param workflowId the identifier of the workflow
     * @param segment    the claimed segment that owns it
     * @param workflow   the hibernated workflow, as its row recorded it
     * @param claim      the claim {@link #claiming(Segment)} returned
     * @return {@code false}, so the claim restores the workflow, when hibernation stopped, the segment was released
     * since the claim started, or the workflow is already known here
     */
    @Override
    public boolean adopt(String workflowId,
                         Segment segment,
                         HibernatedWorkflows.HibernatedWorkflow workflow,
                         SegmentClaim claim) {
        try (var ignored = lockFactory.obtainLock(workflowId)) {
            if (!running
                    || claims.get(segment.getSegmentId()) != claim
                    || hibernations.containsKey(workflowId)
                    || repository.findById(workflowId).isPresent()) {
                return false;
            }
            recordHibernation(workflowId, segment, workflow.wakesAt(), new CompletableFuture<>());
            return true;
        }
    }

    /**
     * Lets the workflows adopted by the claim of the given segment wake. The engine calls it once that claim started
     * its restored executions, so a wake can neither start a body a second time nor run one while the segment catches
     * up.
     *
     * @param segment the segment whose restored executions started, or {@code null} outside a segmented processor
     */
    @Override
    public void arm(@Nullable Segment segment) {
        if (segment == null) {
            return;
        }
        hibernatedWorkflowsFor(segment).values().forEach(hibernation -> hibernation.armed().complete(null));
    }

    /**
     * Forgets the hibernated workflows of the given released segment, so none of them wakes on this node. The next
     * claim of the segment, on any node, adopts them from the rows of its {@link WorkflowIndex}, or restores them.
     *
     * @param segment the released segment
     */
    @Override
    public void release(Segment segment) {
        try (var ignored = lockFactory.obtainLock(SEGMENT_LOCK)) {
            claims.remove(segment.getSegmentId());
        }
        // Outside the segment lock: dropping takes the lock of each workflow, which a hibernation holds before it.
        drop(hibernatedWorkflowsFor(segment));
    }

    /**
     * Wakes the given hibernated workflow and runs the given request once the restored execution is ready for it: as
     * a task of the execution, queued before its body starts. When another wake restored the workflow first, the
     * request is queued on that execution, and when the workflow ended elsewhere, it runs at once.
     *
     * @param workflowId the identifier of the hibernated workflow
     * @param request    the request to run once the workflow is ready
     * @param <T>        the result type of the request
     * @return the result of the request, failed when the workflow could not be woken
     */
    <T> CompletableFuture<T> wakeThen(String workflowId, Supplier<CompletableFuture<T>> request) {
        var ready = new CompletableFuture<Void>();
        // Attached before the wake, so the request runs in the task that completes ready.
        var result = ready.thenCompose(ignored -> request.get());
        var queued = new AtomicBoolean();
        wakeAsync(workflowId, restored -> {
            restored.appendTask(ignored -> ready.complete(null));
            queued.set(true);
        }).whenComplete((ignored, failure) -> {
            if (queued.get()) {
                return;
            }
            if (failure != null || hibernations.containsKey(workflowId)) {
                ready.completeExceptionally(new IllegalStateException(
                        "Workflow '" + workflowId + "' could not be woken from hibernation", failure
                ));
            } else {
                // Another wake restored it first, so queue the request there too, or it ended elsewhere and the
                // cancellation service answers for it.
                repository.findById(workflowId).ifPresentOrElse(
                        restored -> restored.appendTask(task -> ready.complete(null)),
                        () -> ready.complete(null)
                );
            }
        });
        return result;
    }

    private void scheduleNextIdleScan() {
        if (!running) {
            return;
        }
        WorkflowScheduler.ScheduledTask scan;
        try {
            scan = scheduler.schedule(clock.instant().plus(idleScanInterval));
        } catch (RuntimeException e) {
            logger.error("Idle scans stopped: the next idle scan could not be scheduled.", e);
            return;
        }
        nextIdleScan = scan;
        if (!running) {
            // stop() ran after the check above, so it cancelled the timer before this one.
            scan.cancel();
            return;
        }
        scan.completion().whenComplete((ignored, cancelled) -> {
            // Only stop() cancels the timer of an idle scan, so a cancelled one runs no scan and schedules no next one.
            if (cancelled != null) {
                return;
            }
            try {
                scanForIdleWorkflows();
            } finally {
                scheduleNextIdleScan();
            }
        });
    }

    /**
     * Records the given execution as hibernated and removes it from memory, when it is at a safe point. Runs on the
     * workflow thread, under the lock of the workflow, so no event can reach the execution between the safe point
     * check and its removal.
     */
    private void hibernate(WorkflowExecution execution, Supplier<Set<String>> openWaitsAtSafePoint) {
        var workflowId = execution.workflowId();
        try (var ignored = lockFactory.obtainLock(workflowId)) {
            if (!running || repository.findById(workflowId).isEmpty()) {
                return;
            }
            var openWaits = openWaitsAtSafePoint.get();
            if (openWaits.isEmpty()) {
                return;
            }
            var deadline = nearestDeadline(execution, openWaits);
            if (deadline.isEmpty()) {
                logger.debug("Not hibernating workflow [{}]: not each of its waits {} has a readable timeout.",
                             workflowId, openWaits);
                return;
            }
            var segment = Segment.fromContext(execution.processingContext()).orElse(null);
            try (var ignoredSegment = lockFactory.obtainLock(SEGMENT_LOCK)) {
                if (!running) {
                    // The engine stopped since the check above, and no longer drops what hibernates from now on.
                    return;
                }
                if (segment != null && !isClaimed(segment)) {
                    // Its segment is being released, and the release stops the execution instead, or it is still
                    // being claimed, and a later idle scan hibernates it.
                    return;
                }
                recordHibernation(workflowId, segment, deadline.get(), CompletableFuture.completedFuture(null));
                var index = indexSupport.get();
                if (index != null) {
                    index.wakesAt(segment, workflowId, deadline.get());
                }
            }
            repository.remove(workflowId);
            checkpointWorkIndex.unregister(workflowId);
            execution.stopForShutdown();
            logger.debug("Workflow [{}] hibernated until an awaited event or its deadline at {}.",
                         workflowId, deadline.get());
        }
    }

    /**
     * Returns the nearest timeout of the given open waits, each read by
     * {@link WaitForDelegate#recordedTimeout(WorkflowExecution, String)}, which the wait itself times out by.
     *
     * @return the nearest timeout, or empty when one of the waits has no readable timeout
     */
    private static Optional<Instant> nearestDeadline(WorkflowExecution execution, Set<String> openWaits) {
        Instant nearest = null;
        for (var stepName : openWaits) {
            var timeout = WaitForDelegate.recordedTimeout(execution, stepName);
            if (timeout.isEmpty()) {
                return Optional.empty();
            }
            if (nearest == null || timeout.get().isBefore(nearest)) {
                nearest = timeout.get();
            }
        }
        return Optional.ofNullable(nearest);
    }

    /**
     * Whether a completed claim of this node holds the given segment. The caller holds the segment lock.
     */
    private boolean isClaimed(Segment segment) {
        var claim = claims.get(segment.getSegmentId());
        return claim != null && claim.completed && claim.segment.equals(segment);
    }

    /**
     * Keeps the given workflow out of memory until an awaited event, its deadline or a cancellation wakes it.
     */
    private void recordHibernation(String workflowId,
                                   @Nullable Segment segment,
                                   Instant wakesAt,
                                   CompletableFuture<Void> armed) {
        var timer = scheduler.schedule(wakesAt);
        addHibernation(workflowId, new Hibernation(segment, timer, armed));
        cancellationService.register(workflowId,
                                     new HibernatedWorkflowCancellation(workflowId, this, cancellationService));
        timer.completion().thenRun(() -> wakeAsync(workflowId, NO_OP));
    }

    /**
     * Adds the hibernation of the given workflow, also to the hibernated workflows of its segment. The caller holds
     * the lock of the workflow.
     */
    private void addHibernation(String workflowId, Hibernation hibernation) {
        hibernations.put(workflowId, hibernation);
        var segment = hibernation.segment();
        if (segment != null) {
            // Added inside the compute, so removing the last workflow of the segment cannot drop the set in between.
            hibernatedBySegment.compute(segment.getSegmentId(), (segmentId, ofSegment) -> {
                Set<String> workflowIds = ofSegment == null ? ConcurrentHashMap.newKeySet() : ofSegment;
                workflowIds.add(workflowId);
                return workflowIds;
            });
        }
    }

    /**
     * Returns the hibernations of the workflows that hibernated in, or were adopted by, the given segment.
     */
    private Map<String, Hibernation> hibernatedWorkflowsFor(Segment segment) {
        var ofSegment = new HashMap<String, Hibernation>();
        for (var workflowId : hibernatedBySegment.getOrDefault(segment.getSegmentId(), Set.of())) {
            var hibernation = hibernations.get(workflowId);
            if (hibernation != null && hibernation.segment() != null
                    && hibernation.segment().getSegmentId() == segment.getSegmentId()) {
                ofSegment.put(workflowId, hibernation);
            }
        }
        return ofSegment;
    }

    /**
     * Forgets the given hibernated workflows, their queued events and their deadlines. Their durable state is
     * untouched: the next claim of their segment restores them, and replays the queued events, because the segment
     * held its checkpoint for them.
     * <p>
     * A wake that is still loading one of them finds it gone, and discards what it loaded.
     */
    private void drop(Map<String, Hibernation> dropped) {
        dropped.forEach((workflowId, hibernation) -> {
            try (var ignored = lockFactory.obtainLock(workflowId)) {
                if (removeHibernation(workflowId, hibernation)) {
                    queuedEvents.remove(workflowId);
                    hibernation.wakeTimer().cancel();
                    cancellationService.unregister(workflowId);
                    // A wake held until its segment started finds the workflow gone and does nothing.
                    hibernation.armed().complete(null);
                }
            }
        });
    }

    /**
     * Wakes a hibernated workflow on a wake thread, for a queued event, its deadline or a cancellation request. A
     * workflow a claim adopted wakes only once that claim started its restored executions. A wake that the wake
     * executor rejects is logged and {@link #retryWake(String, Hibernation, Throwable) tried again}, the way a wake
     * that fails is, so the workflow never stays hibernated with a timer that already fired.
     *
     * @return a future completing once the wake ran, or was found unnecessary, and failing when the wake failed
     */
    private CompletableFuture<Void> wakeAsync(String workflowId, Consumer<WorkflowExecution> beforeStart) {
        var hibernation = hibernations.get(workflowId);
        if (hibernation == null) {
            return CompletableFuture.completedFuture(null);
        }
        var ran = new AtomicBoolean();
        return hibernation.armed().thenRunAsync(() -> {
            ran.set(true);
            wakeDetached(workflowId, beforeStart);
        }, wakeExecutor).whenComplete((ignored, failure) -> {
            // A wake that ran scheduled its own retry. One the wake executor rejected never ran.
            if (failure != null && !ran.get()) {
                retryWake(workflowId, hibernation, failure);
            }
        });
    }

    /**
     * Wakes a hibernated workflow on the calling wake thread. The restored execution runs on a unit of work of its own,
     * the way a claimed segment's executions do. It loads outside the lock of the workflow, so an event that arrives
     * meanwhile is queued instead of waiting. It waits for the load, so a failed wake schedules its retry on this
     * thread rather than on the thread that times the load out. The failure is thrown on, so whoever requested the wake
     * learns why it failed.
     */
    private void wakeDetached(String workflowId, Consumer<WorkflowExecution> beforeStart) {
        var hibernation = hibernations.get(workflowId);
        if (hibernation == null) {
            return;
        }
        try {
            unitOfWorkFactory.create("wake-" + workflowId)
                             .executeWithResult(executionContext -> {
                                 var segment = hibernation.segment();
                                 if (segment != null) {
                                     executionContext.putResource(Segment.RESOURCE_KEY, segment);
                                 }
                                 var loaded = loader.load(workflowId, executionContext, segment);
                                 try (var ignored = lockFactory.obtainLock(workflowId)) {
                                     // Only the hibernation this wake loaded: one dropped meanwhile left this node,
                                     // and one that replaced it may be newer than what was loaded.
                                     if (hibernations.get(workflowId) == hibernation) {
                                         wake(workflowId, hibernation, loaded, beforeStart);
                                     }
                                 }
                                 return CompletableFuture.completedFuture(null);
                             })
                             .orTimeout(restoreTimeout.get().toMillis(), TimeUnit.MILLISECONDS)
                             .join();
        } catch (Throwable e) {
            retryWake(workflowId, hibernation, e);
            throw e;
        }
    }

    /**
     * Starts a loaded hibernated workflow, and hands it the events queued for it. The caller holds the lock of the
     * workflow, so no event is queued while the queued ones are handed over.
     * <p>
     * The queued events and then the given action run on the restored execution before its body starts, so the body
     * cannot hibernate again before it sees what woke it.
     */
    private void wake(String workflowId,
                      Hibernation hibernation,
                      LoadedWorkflow loaded,
                      Consumer<WorkflowExecution> beforeStart) {
        var queued = queuedEvents.getOrDefault(workflowId, List.of());
        Consumer<WorkflowExecution> handOver = restored -> {
            queued.forEach(event -> restored.onEvent(event, restored.processingContext()));
            beforeStart.accept(restored);
        };
        var inMemory = repository.findById(workflowId);
        if (inMemory.isPresent()) {
            // A later claim of its segment already loaded it, so the events and the request go to that execution.
            handOver.accept(inMemory.get());
        } else {
            loaded.start(handOver);
        }
        queuedEvents.remove(workflowId);
        removeHibernation(workflowId, hibernation);
        var index = indexSupport.get();
        if (index != null) {
            index.clearWakesAt(hibernation.segment(), workflowId);
        }
        hibernation.wakeTimer().cancel();
        // A wake held until its segment started finds the workflow gone and does nothing.
        hibernation.armed().complete(null);
        logger.debug("Workflow [{}] woken from hibernation.", workflowId);
    }

    /**
     * Replaces the timer of the given hibernation, whose wake failed, with one that wakes the workflow again. Does
     * nothing when that hibernation ended meanwhile: the workflow woke, was dropped, or hibernated again with a timer
     * of its own. The first retry comes after 1 second, and each next one after twice the wait before it, up to the
     * awaken retry interval. A short outage of the event store then delays the workflow by seconds, while a long one
     * costs at most 1 load per awaken retry interval.
     */
    private void retryWake(String workflowId, Hibernation failed, Throwable failure) {
        if (!running) {
            return;
        }
        try (var ignored = lockFactory.obtainLock(workflowId)) {
            if (hibernations.get(workflowId) != failed) {
                return;
            }
            var delay = failed.retryDelay() == null ? FIRST_RETRY_DELAY : failed.retryDelay().multipliedBy(2);
            if (delay.compareTo(awakenRetryInterval) > 0) {
                delay = awakenRetryInterval;
            }
            logger.warn("Could not wake hibernated workflow [{}]. Trying again in {}.", workflowId, delay, failure);
            WorkflowScheduler.ScheduledTask retryTimer;
            try {
                retryTimer = scheduler.schedule(clock.instant().plus(delay));
            } catch (RuntimeException e) {
                logger.error("Could not schedule retry wake for hibernated workflow [{}].", workflowId, e);
                return;
            }
            failed.retryAfter(delay, retryTimer);
            failed.wakeTimer().completion().thenRun(() -> wakeAsync(workflowId, NO_OP));
        }
    }

    /**
     * Removes the given hibernation of the given workflow, unless another one replaced it. The caller holds the lock
     * of the workflow.
     *
     * @return {@code true} when the given hibernation was removed
     */
    private boolean removeHibernation(String workflowId, Hibernation hibernation) {
        if (!hibernations.remove(workflowId, hibernation)) {
            return false;
        }
        var segment = hibernation.segment();
        if (segment != null) {
            hibernatedBySegment.computeIfPresent(segment.getSegmentId(), (segmentId, ofSegment) -> {
                ofSegment.remove(workflowId);
                return ofSegment.isEmpty() ? null : ofSegment;
            });
        }
        return true;
    }

    /**
     * Loads a hibernated workflow back from the event store, on behalf of this support, the way a
     * {@link org.axonframework.modelling.repository.SimpleRepositoryEntityLoader} loads an entity for a repository.
     */
    @FunctionalInterface
    interface WorkflowLoader {

        /**
         * Reads the workflow from the event store, without adding it to the engine. Runs outside the lock of the
         * workflow, so it may take as long as the event store needs.
         *
         * @param workflowId       the identifier of the hibernated workflow
         * @param executionContext the context the restored execution runs on
         * @param segment          the segment that owns the workflow, or {@code null} outside a segmented processor
         * @return the loaded workflow, which the wake starts under the lock of the workflow
         */
        LoadedWorkflow load(String workflowId, ProcessingContext executionContext, @Nullable Segment segment);
    }

    /**
     * A hibernated workflow read from the event store, ready to be added to the engine.
     */
    @FunctionalInterface
    interface LoadedWorkflow {

        /**
         * Adds the workflow to the engine and starts it, after handing the execution to the given action. A workflow
         * that another node ended while it hibernated is forgotten instead.
         *
         * @param beforeStart receives the execution before its body starts
         */
        void start(Consumer<WorkflowExecution> beforeStart);
    }

    /**
     * The hibernation of a workflow that left memory at a safe point, or that a claim adopted from its row. It is
     * compared by identity and keeps it until
     * the workflow wakes or is dropped: the retry of a failed wake only replaces its timer, and a later hibernation of
     * the same workflow is another one. So a drop or a retry that read it earlier still tells it apart from a later
     * one. Its timer and retry delay change under the lock of the workflow, and are read under that lock.
     */
    private static final class Hibernation {

        private final @Nullable Segment segment;
        private final CompletableFuture<Void> armed;
        private WorkflowScheduler.ScheduledTask wakeTimer;
        private @Nullable Duration retryDelay;

        /**
         * Creates the hibernation of a workflow.
         *
         * @param segment   the segment that owns the workflow, or {@code null} outside a segmented processor
         * @param wakeTimer the timer that wakes the workflow at its nearest deadline
         * @param armed     completes once the workflow may wake: at once when it hibernated here, and once its claim
         *                  started the restored executions when a claim adopted it
         */
        private Hibernation(@Nullable Segment segment,
                            WorkflowScheduler.ScheduledTask wakeTimer,
                            CompletableFuture<Void> armed) {
            this.segment = segment;
            this.wakeTimer = wakeTimer;
            this.armed = armed;
        }

        private @Nullable Segment segment() {
            return segment;
        }

        private CompletableFuture<Void> armed() {
            return armed;
        }

        private WorkflowScheduler.ScheduledTask wakeTimer() {
            return wakeTimer;
        }

        /**
         * Returns the wait before the retry of the last failed wake, or {@code null} when no wake failed yet.
         */
        private @Nullable Duration retryDelay() {
            return retryDelay;
        }

        /**
         * Replaces the timer with the given one of a retry, which comes after the given delay.
         */
        private void retryAfter(Duration delay, WorkflowScheduler.ScheduledTask retryTimer) {
            wakeTimer.cancel();
            wakeTimer = retryTimer;
            retryDelay = delay;
        }
    }

    /**
     * A claim of a segment on this node, completed once the restore of the segment finished. It is compared by
     * identity, so an earlier claim of a segment, released meanwhile, never completes a later claim of the same
     * segment id. It changes and is read under the segment lock.
     */
    static final class SegmentClaim {

        private final Segment segment;
        private boolean completed;

        SegmentClaim(Segment segment) {
            this.segment = segment;
        }
    }
}

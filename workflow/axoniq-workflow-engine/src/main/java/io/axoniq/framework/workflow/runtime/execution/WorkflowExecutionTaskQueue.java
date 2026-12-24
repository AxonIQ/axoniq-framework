/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import org.jspecify.annotations.Nullable;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * The task queue of a single {@link WorkflowExecution}, which also tells when it has remaining capacity.
 * <p>
 * The queue is unbounded, so the results of steps and timers always find room. Its capacity is a soft limit for
 * events: {@link #awaitRemainingCapacity(int)} hands out a future that completes once fewer tasks are queued than the
 * given capacity. Every method that takes tasks from the queue completes that future when there is remaining capacity
 * again.
 * <p>
 * {@link SimpleWorkflowExecution} creates it, the way it creates the {@link WorkflowExecutionCheckpointingSupport}
 * for the checkpoint mechanics of an execution.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
final class WorkflowExecutionTaskQueue {

    private final BlockingQueue<Consumer<WorkflowExecution>> tasks = new LinkedBlockingQueue<>();
    private final BooleanSupplier running;
    // Open while an event waits for remaining capacity.
    private final AtomicReference<CompletableFuture<Void>> remainingCapacity =
            new AtomicReference<>(CompletableFuture.completedFuture(null));
    private volatile int capacity = Integer.MAX_VALUE;

    /**
     * Creates the task queue of an execution.
     *
     * @param running whether the body of the execution runs, and so takes tasks from this queue
     */
    WorkflowExecutionTaskQueue(BooleanSupplier running) {
        this.running = running;
    }

    void add(Consumer<WorkflowExecution> task) {
        tasks.add(task);
    }

    boolean isEmpty() {
        return tasks.isEmpty();
    }

    @Nullable Consumer<WorkflowExecution> poll() {
        var task = tasks.poll();
        signalRemainingCapacity();
        return task;
    }

    Consumer<WorkflowExecution> take() throws InterruptedException {
        var task = tasks.take();
        signalRemainingCapacity();
        return task;
    }

    void removeIf(Predicate<Consumer<WorkflowExecution>> filter) {
        tasks.removeIf(filter);
        signalRemainingCapacity();
    }

    void clear() {
        tasks.clear();
        signalRemainingCapacity();
    }

    /**
     * Returns a future that completes once this queue has remaining capacity for the task of another event.
     *
     * @param capacity the number of queued tasks from which on there is no remaining capacity
     * @return a future that completes once there is remaining capacity
     */
    CompletableFuture<Void> awaitRemainingCapacity(int capacity) {
        this.capacity = capacity;
        if (hasRemainingCapacity()) {
            return CompletableFuture.completedFuture(null);
        }
        var waiting = remainingCapacity.updateAndGet(
                current -> current.isDone() ? new CompletableFuture<>() : current
        );
        // The workflow may have taken its last task just before the future was there to complete.
        signalRemainingCapacity();
        return waiting;
    }

    private boolean hasRemainingCapacity() {
        // Nothing takes tasks from the queue while the body does not run, so waiting for that would never end.
        return !running.getAsBoolean() || tasks.size() < capacity;
    }

    private void signalRemainingCapacity() {
        var waiting = remainingCapacity.get();
        if (!waiting.isDone() && hasRemainingCapacity()) {
            // The event processor commits on the thread that completes the future. That must not be the thread of the
            // workflow, which a cancellation interrupts.
            waiting.completeAsync(() -> null);
        }
    }
}

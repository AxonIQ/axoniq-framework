/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.util.Objects;

/**
 * Runs the idle scan of a {@link WorkflowEngineHibernationSupport} every idle scan interval, on the timer of a
 * {@link WorkflowScheduler}, from {@link #start()} until {@link #stop()}. A scan that is running when it stops
 * finishes.
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
final class IdleScanner {

    private static final Logger logger = LoggerFactory.getLogger(IdleScanner.class);

    private final WorkflowScheduler scheduler;
    private final Clock clock;
    private final Duration interval;
    private final Runnable scan;
    private volatile boolean running;
    private volatile WorkflowScheduler.@Nullable ScheduledTask nextScan;

    /**
     * Creates an idle scanner.
     *
     * @param scheduler the scheduler that times the scans
     * @param clock     the clock the scheduler measures time with
     * @param interval  the time between 2 scans
     * @param scan      the scan to run
     */
    IdleScanner(WorkflowScheduler scheduler, Clock clock, Duration interval, Runnable scan) {
        this.scheduler = Objects.requireNonNull(scheduler, "The WorkflowScheduler must not be null.");
        this.clock = Objects.requireNonNull(clock, "The Clock must not be null.");
        this.interval = Objects.requireNonNull(interval, "The idle scan interval must not be null.");
        this.scan = Objects.requireNonNull(scan, "The idle scan must not be null.");
    }

    /**
     * Schedules the first scan.
     */
    void start() {
        running = true;
        scheduleNextScan();
    }

    /**
     * Cancels the next scan, and schedules no further ones.
     */
    void stop() {
        running = false;
        var next = nextScan;
        if (next != null) {
            next.cancel();
        }
    }

    private void scheduleNextScan() {
        if (!running) {
            return;
        }
        WorkflowScheduler.ScheduledTask next;
        try {
            next = scheduler.schedule(clock.instant().plus(interval));
        } catch (RuntimeException e) {
            logger.error("Idle scans stopped: the next idle scan could not be scheduled.", e);
            return;
        }
        nextScan = next;
        if (!running) {
            // stop() ran after the check above, so it cancelled the timer before this one.
            next.cancel();
            return;
        }
        next.completion().whenComplete((ignored, cancelled) -> {
            // Only stop() cancels the timer of a scan, so a cancelled one runs no scan and schedules no next one.
            if (cancelled != null) {
                return;
            }
            try {
                scan.run();
            } finally {
                scheduleNextScan();
            }
        });
    }
}

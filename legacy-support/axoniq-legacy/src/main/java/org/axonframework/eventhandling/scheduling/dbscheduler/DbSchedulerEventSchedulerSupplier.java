/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import org.jspecify.annotations.Nullable;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Default supplier for a {@link DbSchedulerEventScheduler}, for applications without a dependency injection framework.
 * <p>
 * A db-scheduler {@link com.github.kagkarlsson.scheduler.Scheduler} is created with its tasks, before the
 * {@link DbSchedulerEventScheduler} that uses it. Pass this supplier to
 * {@link DbSchedulerEventScheduler#binaryTask(Supplier)} or
 * {@link DbSchedulerEventScheduler#humanReadableTask(Supplier)} when creating the scheduler, and
 * {@link #set(DbSchedulerEventScheduler) set} the event scheduler once it is created.
 *
 * @author Gerard Klijs
 * @since 4.9.0
 */
public class DbSchedulerEventSchedulerSupplier implements Supplier<DbSchedulerEventScheduler> {

    private final AtomicReference<@Nullable DbSchedulerEventScheduler> eventScheduler = new AtomicReference<>();

    /**
     * Returns the set {@link DbSchedulerEventScheduler}, or {@code null} if it has not been set yet.
     *
     * @return the set {@link DbSchedulerEventScheduler}, or {@code null} if it has not been set yet
     */
    @Override
    public @Nullable DbSchedulerEventScheduler get() {
        return eventScheduler.get();
    }

    /**
     * Sets the {@link DbSchedulerEventScheduler}, so that the tasks created in advance can fire events through it.
     *
     * @param eventScheduler the {@link DbSchedulerEventScheduler}
     */
    public void set(DbSchedulerEventScheduler eventScheduler) {
        this.eventScheduler.set(
                Objects.requireNonNull(eventScheduler, "The DbSchedulerEventScheduler may not be null.")
        );
    }
}

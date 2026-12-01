/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import org.axonframework.common.AxonException;

/**
 * Exception indicating a problem in the Event Scheduling mechanism, more precisely the
 * {@link DbSchedulerEventScheduler} was not supplied properly.
 *
 * @author Gerard Klijs
 * @since 4.8.0
 */
public class EventSchedulerNotSuppliedException extends AxonException {

    /**
     * Initialize an {@code EventSchedulerNotSuppliedException}.
     */
    public EventSchedulerNotSuppliedException() {
        super("The DbSchedulerEventScheduler is not properly supplied to execute the task.");
    }
}

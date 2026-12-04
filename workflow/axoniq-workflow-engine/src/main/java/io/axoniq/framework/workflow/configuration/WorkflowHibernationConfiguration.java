/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import java.time.Duration;

import static java.util.Objects.requireNonNull;
import static org.axonframework.common.BuilderUtils.assertThat;

/**
 * The hibernation settings of a workflow module, passed to
 * {@link WorkflowModule.OptionalPhase#withHibernation(WorkflowHibernationConfiguration)}.
 * <p>
 * Every {@link #interval() interval}, the workflow engine runs an idle scan, which asks every workflow in memory to
 * hibernate when it is safe to. A wake that failed, for example because the event store was unreachable, is tried
 * again after 1 second, and then after twice as long each time, up to the same interval.
 * <p>
 * Start from the {@link #defaults() defaults} and change what you need:
 * <pre>{@code
 * WorkflowModule.configure("order-workflows", SimpleWorkflowContext.class)
 *               .definition(d -> d.autodetected(c -> new OrderFulfillmentWorkflow()))
 *               .withHibernation(WorkflowHibernationConfiguration.defaults()
 *                                                                .withInterval(Duration.ofSeconds(10)));
 * }</pre>
 *
 * @param interval the time between 2 idle scans, and the longest wait before a failed wake is tried again
 * @author Stefan Dragisic
 * @since 5.5.0
 */
public record WorkflowHibernationConfiguration(Duration interval) {

    private static final Duration DEFAULT_INTERVAL = Duration.ofSeconds(30);

    /**
     * Creates hibernation settings with the given interval.
     *
     * @param interval the time between 2 idle scans, and the longest wait before a failed wake is tried again
     * @throws org.axonframework.common.AxonConfigurationException if {@code interval} is not positive
     */
    public WorkflowHibernationConfiguration {
        requireNonNull(interval, "The hibernation interval must not be null.");
        assertThat(interval, Duration::isPositive, "The hibernation interval must be positive.");
    }

    /**
     * Returns the default hibernation settings: an idle scan every 30 seconds.
     *
     * @return the default hibernation settings
     */
    public static WorkflowHibernationConfiguration defaults() {
        return new WorkflowHibernationConfiguration(DEFAULT_INTERVAL);
    }

    /**
     * Returns a copy of these settings with the given interval.
     *
     * @param interval the time between 2 idle scans, and the longest wait before a failed wake is tried again
     * @return a copy of these settings with the given interval
     * @throws org.axonframework.common.AxonConfigurationException if {@code interval} is not positive
     */
    public WorkflowHibernationConfiguration withInterval(Duration interval) {
        return new WorkflowHibernationConfiguration(interval);
    }
}

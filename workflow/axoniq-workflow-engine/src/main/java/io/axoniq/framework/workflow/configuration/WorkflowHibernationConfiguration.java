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
 * Every {@link #idleScanInterval() idle scan interval}, the workflow engine runs an idle scan, which asks every
 * workflow in memory to hibernate when it is safe to. A wake that failed, for example because the event store was
 * unreachable, is tried again after 1 second, and then after twice as long each time, up to the
 * {@link #awakenRetryInterval() awaken retry interval}.
 * <p>
 * Start from the {@link #defaults() defaults} and change what you need:
 * <pre>{@code
 * WorkflowModule.configure("order-workflows", SimpleWorkflowContext.class)
 *               .definition(d -> d.autodetected(c -> new OrderFulfillmentWorkflow()))
 *               .withHibernation(WorkflowHibernationConfiguration.defaults()
 *                                                                .withIdleScanInterval(Duration.ofSeconds(10))
 *                                                                .withAwakenRetryInterval(Duration.ofSeconds(5)));
 * }</pre>
 *
 * @param idleScanInterval    the time between 2 idle scans
 * @param awakenRetryInterval the longest wait before a failed wake is tried again
 * @author Stefan Dragisic
 * @since 5.5.0
 */
public record WorkflowHibernationConfiguration(Duration idleScanInterval, Duration awakenRetryInterval) {

    private static final Duration DEFAULT_IDLE_SCAN_INTERVAL = Duration.ofSeconds(30);
    private static final Duration DEFAULT_AWAKEN_RETRY_INTERVAL = Duration.ofSeconds(30);

    /**
     * Creates hibernation settings with the given intervals.
     *
     * @param idleScanInterval    the time between 2 idle scans
     * @param awakenRetryInterval the longest wait before a failed wake is tried again
     * @throws org.axonframework.common.AxonConfigurationException if {@code idleScanInterval} or
     *                                                             {@code awakenRetryInterval} is not positive
     */
    public WorkflowHibernationConfiguration {
        requireNonNull(idleScanInterval, "The idle scan interval must not be null.");
        assertThat(idleScanInterval, Duration::isPositive, "The idle scan interval must be positive.");
        requireNonNull(awakenRetryInterval, "The awaken retry interval must not be null.");
        assertThat(awakenRetryInterval, Duration::isPositive, "The awaken retry interval must be positive.");
    }

    /**
     * Returns the default hibernation settings: an idle scan every 30 seconds, and at most 30 seconds between 2 tries
     * of a failed wake.
     *
     * @return the default hibernation settings
     */
    public static WorkflowHibernationConfiguration defaults() {
        return new WorkflowHibernationConfiguration(DEFAULT_IDLE_SCAN_INTERVAL, DEFAULT_AWAKEN_RETRY_INTERVAL);
    }

    /**
     * Returns a copy of these settings with the given {@code idleScanInterval}.
     *
     * @param idleScanInterval the time between 2 idle scans
     * @return a copy of these settings with the given idle scan interval
     * @throws org.axonframework.common.AxonConfigurationException if {@code idleScanInterval} is not positive
     */
    public WorkflowHibernationConfiguration withIdleScanInterval(Duration idleScanInterval) {
        return new WorkflowHibernationConfiguration(idleScanInterval, awakenRetryInterval);
    }

    /**
     * Returns a copy of these settings with the given {@code awakenRetryInterval}.
     *
     * @param awakenRetryInterval the longest wait before a failed wake is tried again
     * @return a copy of these settings with the given awaken retry interval
     * @throws org.axonframework.common.AxonConfigurationException if {@code awakenRetryInterval} is not positive
     */
    public WorkflowHibernationConfiguration withAwakenRetryInterval(Duration awakenRetryInterval) {
        return new WorkflowHibernationConfiguration(idleScanInterval, awakenRetryInterval);
    }
}

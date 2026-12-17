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
 * Create the settings with a {@link #builder() builder}, which starts from the {@link #defaults() defaults}:
 * <pre>{@code
 * WorkflowModule.configure("order-workflows", SimpleWorkflowContext.class)
 *               .definition(d -> d.autodetected(c -> new OrderFulfillmentWorkflow()))
 *               .withHibernation(WorkflowHibernationConfiguration.builder()
 *                                                                .idleScanInterval(Duration.ofSeconds(10))
 *                                                                .awakenRetryInterval(Duration.ofSeconds(5))
 *                                                                .build());
 * }</pre>
 *
 * @author Stefan Dragisic
 * @since 5.5.0
 */
public final class WorkflowHibernationConfiguration {

    private static final Duration DEFAULT_IDLE_SCAN_INTERVAL = Duration.ofSeconds(30);
    private static final Duration DEFAULT_AWAKEN_RETRY_INTERVAL = Duration.ofSeconds(30);

    private final Duration idleScanInterval;
    private final Duration awakenRetryInterval;

    private WorkflowHibernationConfiguration(Builder builder) {
        this.idleScanInterval = builder.idleScanInterval;
        this.awakenRetryInterval = builder.awakenRetryInterval;
    }

    /**
     * Returns a builder of hibernation settings, which starts from the {@link #defaults() default settings}.
     *
     * @return a builder of hibernation settings
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Returns the default hibernation settings: an idle scan every 30 seconds, and at most 30 seconds between 2 tries
     * of a failed wake.
     *
     * @return the default hibernation settings
     */
    public static WorkflowHibernationConfiguration defaults() {
        return builder().build();
    }

    /**
     * Returns the time between 2 idle scans.
     *
     * @return the time between 2 idle scans
     */
    public Duration idleScanInterval() {
        return idleScanInterval;
    }

    /**
     * Returns the longest wait before a failed wake is tried again.
     *
     * @return the longest wait before a failed wake is tried again
     */
    public Duration awakenRetryInterval() {
        return awakenRetryInterval;
    }

    /**
     * Builder of a {@link WorkflowHibernationConfiguration}, created by
     * {@link WorkflowHibernationConfiguration#builder()}. A setting that is not given keeps its default: an idle scan
     * every 30 seconds, and at most 30 seconds between 2 tries of a failed wake.
     */
    public static final class Builder {

        private Duration idleScanInterval = DEFAULT_IDLE_SCAN_INTERVAL;
        private Duration awakenRetryInterval = DEFAULT_AWAKEN_RETRY_INTERVAL;

        private Builder() {
        }

        /**
         * Sets the time between 2 idle scans. Defaults to 30 seconds.
         *
         * @param idleScanInterval the time between 2 idle scans
         * @return this builder, for method chaining
         * @throws org.axonframework.common.AxonConfigurationException if {@code idleScanInterval} is not positive
         */
        public Builder idleScanInterval(Duration idleScanInterval) {
            requireNonNull(idleScanInterval, "The idle scan interval must not be null.");
            assertThat(idleScanInterval, Duration::isPositive, "The idle scan interval must be positive.");
            this.idleScanInterval = idleScanInterval;
            return this;
        }

        /**
         * Sets the longest wait before a failed wake is tried again. Defaults to 30 seconds.
         *
         * @param awakenRetryInterval the longest wait before a failed wake is tried again
         * @return this builder, for method chaining
         * @throws org.axonframework.common.AxonConfigurationException if {@code awakenRetryInterval} is not positive
         */
        public Builder awakenRetryInterval(Duration awakenRetryInterval) {
            requireNonNull(awakenRetryInterval, "The awaken retry interval must not be null.");
            assertThat(awakenRetryInterval, Duration::isPositive, "The awaken retry interval must be positive.");
            this.awakenRetryInterval = awakenRetryInterval;
            return this;
        }

        /**
         * Builds the hibernation settings.
         *
         * @return the hibernation settings
         */
        public WorkflowHibernationConfiguration build() {
            return new WorkflowHibernationConfiguration(this);
        }
    }
}

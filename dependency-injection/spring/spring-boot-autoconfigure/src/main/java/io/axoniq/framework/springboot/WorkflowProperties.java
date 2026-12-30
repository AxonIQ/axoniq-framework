/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.springboot;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The workflow properties exposed to Spring Boot applications under the {@code axon.workflow} prefix.
 * <p>
 * Every property mirrors a setting Axon's own {@code EventProcessorProperties.ProcessorSettings} exposes per named
 * processor, without the per-processor-name split: these top-level properties apply to every workflow module's engine
 * processor uniformly. Each defaults to the exact same value {@code ProcessorSettings} itself defaults to, so an
 * application that sets none of them gets identical behavior to a plain {@code PooledStreamingEventProcessor}.
 * <p>
 * The history projector runs in its own, separate event processor - see {@link #getHistory()} for the equivalent
 * properties that apply to that processor instead.
 *
 * @author Stefan Dragisic
 * @author Steven van Beelen
 * @since 5.4.0
 */
@ConfigurationProperties(prefix = "axon.workflow")
public class WorkflowProperties {

    /**
     * The number of segments to initialize the workflow event processor with. Workflow instances are partitioned over
     * segments by workflow id, so this decides how far the instances of one application can spread over its nodes.
     * <p>
     * Defaults to {@code 16}, matching {@code EventProcessorProperties.ProcessorSettings}. Only the initial count is
     * set here: once the processor has stored its tokens, the segment count changes through splitting and merging
     * them.
     * <p>
     * Setting this above 1 only spreads instances across nodes when the application also registers a durable
     * {@code TokenStore}. Without one, the processor falls back to an in-memory token store and every claim stays
     * process-local, so multiple segments run on the same node without actually distributing any load.
     */
    private int initialSegmentCount = 16;

    /**
     * The maximum number of events read from the event store per source poll.
     * <p>
     * Defaults to {@code 1}, matching {@code EventProcessorProperties.ProcessorSettings}.
     */
    private int batchSize = 1;

    /**
     * The number of threads the workflow event processor uses to process events concurrently.
     * <p>
     * Defaults to {@code 4}, matching {@code EventProcessorProperties.ProcessorSettings}.
     */
    private int threadCount = 4;

    /**
     * The interval, in milliseconds, at which the workflow event processor's coordinator attempts to claim unclaimed
     * segments.
     * <p>
     * Defaults to {@code 5000}, matching {@code EventProcessorProperties.ProcessorSettings}.
     */
    private long tokenClaimInterval = 5000L;

    /**
     * The duration, in milliseconds, after which the workflow event processor extends a segment claim to keep other
     * nodes from stealing it while this node is still working it.
     * <p>
     * Defaults to {@code 5000}, matching {@code EventProcessorProperties.ProcessorSettings}.
     */
    private long claimExtensionThreshold = 5000L;

    /**
     * Whether the workflow event processor's coordinator - not only its workers - also extends segment claims.
     * <p>
     * Has no effect for the `WorkflowEngine`: the coordinator of the workflow event processor always extends segment claims. A worker cannot
     * extend its claim while its batch waits for a workflow with a full task queue.
     */
    private boolean coordinatorClaimExtension = false;

    /**
     * The minimum time, in milliseconds, between two checkpoint requests of one segment of the workflow event
     * processor.
     * <p>
     * Defaults to {@code 0}, which requests a checkpoint after every event.
     */
    private long checkpointInterval = 0L;

    /**
     * The task queue size for a given workflow before its next task, like a next event, has to wait before being
     * added to the queue.
     * <p>
     * Defaults to {@code 1000}.
     */
    private int taskQueueCapacity = 1000;
    private final HistoryProcessorProperties history = new HistoryProcessorProperties();
    private final SnapshotProperties snapshots = new SnapshotProperties();
    private final IndexProperties index = new IndexProperties();

    /**
     * Returns the number of segments to initialize the workflow event processor with.
     *
     * @return the number of segments to initialize the workflow event processor with
     */
    public int getInitialSegmentCount() {
        return initialSegmentCount;
    }

    /**
     * Sets the number of segments to initialize the workflow event processor with.
     *
     * @param initialSegmentCount the number of segments to initialize the workflow event processor with
     */
    public void setInitialSegmentCount(int initialSegmentCount) {
        this.initialSegmentCount = initialSegmentCount;
    }

    /**
     * Returns the maximum number of events read from the event store per source poll.
     *
     * @return the maximum number of events read from the event store per source poll
     */
    public int getBatchSize() {
        return batchSize;
    }

    /**
     * Sets the maximum number of events read from the event store per source poll.
     *
     * @param batchSize the maximum number of events read from the event store per source poll
     */
    public void setBatchSize(int batchSize) {
        this.batchSize = batchSize;
    }

    /**
     * Returns the number of threads the workflow event processor uses to process events concurrently.
     *
     * @return the number of threads the workflow event processor uses to process events concurrently
     */
    public int getThreadCount() {
        return threadCount;
    }

    /**
     * Sets the number of threads the workflow event processor uses to process events concurrently.
     *
     * @param threadCount the number of threads the workflow event processor uses to process events concurrently
     */
    public void setThreadCount(int threadCount) {
        this.threadCount = threadCount;
    }

    /**
     * Returns the interval, in milliseconds, at which the workflow event processor's coordinator attempts to claim
     * unclaimed segments.
     *
     * @return the segment-claim interval, in milliseconds
     */
    public long getTokenClaimInterval() {
        return tokenClaimInterval;
    }

    /**
     * Sets the interval, in milliseconds, at which the workflow event processor's coordinator attempts to claim
     * unclaimed segments.
     *
     * @param tokenClaimInterval the segment-claim interval, in milliseconds
     */
    public void setTokenClaimInterval(long tokenClaimInterval) {
        this.tokenClaimInterval = tokenClaimInterval;
    }

    /**
     * Returns the duration, in milliseconds, after which the workflow event processor extends a segment claim.
     *
     * @return the claim extension threshold, in milliseconds
     */
    public long getClaimExtensionThreshold() {
        return claimExtensionThreshold;
    }

    /**
     * Sets the duration, in milliseconds, after which the workflow event processor extends a segment claim.
     *
     * @param claimExtensionThreshold the claim extension threshold, in milliseconds
     */
    public void setClaimExtensionThreshold(long claimExtensionThreshold) {
        this.claimExtensionThreshold = claimExtensionThreshold;
    }

    /**
     * Returns whether the workflow event processor's coordinator also extends segment claims.
     *
     * @return whether the workflow event processor's coordinator also extends segment claims
     */
    public boolean getCoordinatorClaimExtension() {
        return coordinatorClaimExtension;
    }

    /**
     * Sets whether the workflow event processor's coordinator also extends segment claims.
     *
     * @param coordinatorClaimExtension whether the workflow event processor's coordinator also extends segment claims
     */
    public void setCoordinatorClaimExtension(boolean coordinatorClaimExtension) {
        this.coordinatorClaimExtension = coordinatorClaimExtension;
    }

    /**
     * Returns the minimum time, in milliseconds, between two checkpoint requests of one segment of the workflow event
     * processor.
     * <p>
     * Defaults to {@code 0}, which requests a checkpoint after every event.
     *
     * @return the checkpoint interval, in milliseconds, where {@code 0} requests a checkpoint after every event
     */
    public long getCheckpointInterval() {
        return checkpointInterval;
    }

    /**
     * Sets the minimum time, in milliseconds, between two checkpoint requests of one segment of the workflow event
     * processor.
     * <p>
     * Defaults to {@code 0}, which requests a checkpoint after every event.
     *
     * @param checkpointInterval the checkpoint interval, in milliseconds, where {@code 0} requests a checkpoint after
     *                           every event
     */
    public void setCheckpointInterval(long checkpointInterval) {
        this.checkpointInterval = checkpointInterval;
    }

    /**
     * Returns the task queue size for a given workflow before its next task, like a next event, has to wait before
     * being added to the queue.
     * <p>
     * Defaults to {@code 1000}.
     *
     * @return the task queue size for a given workflow
     */
    public int getTaskQueueCapacity() {
        return taskQueueCapacity;
    }

    /**
     * Sets the task queue size for a given workflow before its next task, like a next event, has to wait before being
     * added to the queue.
     * <p>
     * Defaults to {@code 1000}.
     *
     * @param taskQueueCapacity the task queue size for a given workflow, at least {@code 1}
     */
    public void setTaskQueueCapacity(int taskQueueCapacity) {
        this.taskQueueCapacity = taskQueueCapacity;
    }

    /**
     * The properties of the history projector's own, dedicated event processor, under the
     * {@code axoniq.workflow.history} prefix.
     * <p>
     * The history projector runs in a separate event processor from the workflow engine's own, so it can be given a
     * different (e.g. durable) token store and tuned independently - for example to make history projections durable
     * without also changing how the engine's own processor behaves.
     *
     * @return the history projector's own processor properties
     */
    public HistoryProcessorProperties getHistory() {
        return history;
    }

    /**
     * The snapshot properties of the workflow engine, under the {@code axon.workflow.snapshots} prefix.
     *
     * @return the snapshot properties of the workflow engine
     */
    public SnapshotProperties getSnapshots() {
        return snapshots;
    }

    /**
     * The workflow index properties of the workflow engine, under the {@code axon.workflow.index} prefix.
     *
     * @return the workflow index properties of the workflow engine
     */
    public IndexProperties getIndex() {
        return index;
    }

    /**
     * The properties of the workflow index, the store a segment claim reads its running workflows and open waits from.
     */
    public static class IndexProperties {

        private IndexStore store = IndexStore.EVENT_STORE;

        /**
         * Returns where the workflow index reads from.
         * <p>
         * Defaults to {@link IndexStore#EVENT_STORE}.
         *
         * @return where the workflow index reads from
         */
        public IndexStore getStore() {
            return store;
        }

        /**
         * Sets where the workflow index reads from.
         * <p>
         * Defaults to {@link IndexStore#EVENT_STORE}.
         *
         * @param store where the workflow index reads from
         */
        public void setStore(IndexStore store) {
            this.store = store;
        }
    }

    /**
     * The places a workflow index can read from.
     */
    public enum IndexStore {

        /**
         * Reads the event store on every segment claim. Needs no tables and works with every token store.
         */
        EVENT_STORE,

        /**
         * Keeps rows through JPA, on the {@code EntityManagerFactory} of the application.
         */
        JPA,

        /**
         * Keeps rows through JDBC, on the {@code DataSource} of the application.
         */
        JDBC
    }

    /**
     * The snapshot properties of the workflow engine.
     * <p>
     * Snapshots are disabled by default. Enabling them requires a {@code SnapshotStore} bean.
     */
    public static class SnapshotProperties {

        private boolean enabled = false;
        private final SnapshotPolicyProperties runningWorkflows = new SnapshotPolicyProperties();
        private final SnapshotPolicyProperties workflowState = new SnapshotPolicyProperties();
        private final SnapshotPolicyProperties waitAssociations = new SnapshotPolicyProperties();

        /**
         * Returns whether snapshots are taken.
         *
         * @return whether snapshots are taken
         */
        public boolean isEnabled() {
            return enabled;
        }

        /**
         * Sets whether snapshots are taken.
         *
         * @param enabled whether snapshots are taken
         */
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        /**
         * The snapshot properties of the running-workflow list, under the
         * {@code axon.workflow.snapshots.running-workflows} prefix.
         *
         * @return the snapshot properties of the running-workflow list
         */
        public SnapshotPolicyProperties getRunningWorkflows() {
            return runningWorkflows;
        }

        /**
         * The snapshot properties of the state of each workflow instance, under the
         * {@code axon.workflow.snapshots.workflow-state} prefix.
         *
         * @return the snapshot properties of the state of each workflow instance
         */
        public SnapshotPolicyProperties getWorkflowState() {
            return workflowState;
        }

        /**
         * The snapshot properties of the open-wait list, under the
         * {@code axon.workflow.snapshots.wait-associations} prefix.
         *
         * @return the snapshot properties of the open-wait list
         */
        public SnapshotPolicyProperties getWaitAssociations() {
            return waitAssociations;
        }
    }

    /**
     * The properties deciding when a snapshot is taken.
     */
    public static class SnapshotPolicyProperties {

        private int afterEvents = 50;

        /**
         * Returns the number of sourced events after which a snapshot is taken.
         *
         * @return the number of sourced events after which a snapshot is taken
         */
        public int getAfterEvents() {
            return afterEvents;
        }

        /**
         * Sets the number of sourced events after which a snapshot is taken.
         *
         * @param afterEvents the number of sourced events after which a snapshot is taken
         */
        public void setAfterEvents(int afterEvents) {
            this.afterEvents = afterEvents;
        }
    }

    /**
     * The properties of the history projector's own, dedicated event processor.
     * <p>
     * Mirrors the same settings {@link WorkflowProperties} exposes for the workflow engine's own processor - see there
     * for what each property means and what it defaults to.
     */
    public static class HistoryProcessorProperties {

        private int initialSegmentCount = 16;
        private int batchSize = 1;
        private int threadCount = 4;
        private long tokenClaimInterval = 5000L;
        private long claimExtensionThreshold = 5000L;
        private boolean coordinatorClaimExtension = false;

        /**
         * Returns the number of segments to initialize the history projector's event processor with.
         *
         * @return the number of segments to initialize the history projector's event processor with
         */
        public int getInitialSegmentCount() {
            return initialSegmentCount;
        }

        /**
         * Sets the number of segments to initialize the history projector's event processor with.
         *
         * @param initialSegmentCount the number of segments to initialize the history projector's event processor with
         */
        public void setInitialSegmentCount(int initialSegmentCount) {
            this.initialSegmentCount = initialSegmentCount;
        }

        /**
         * Returns the maximum number of events read from the event store per source poll.
         *
         * @return the maximum number of events read from the event store per source poll
         */
        public int getBatchSize() {
            return batchSize;
        }

        /**
         * Sets the maximum number of events read from the event store per source poll.
         *
         * @param batchSize the maximum number of events read from the event store per source poll
         */
        public void setBatchSize(int batchSize) {
            this.batchSize = batchSize;
        }

        /**
         * Returns the number of threads the history processor uses to process events concurrently.
         *
         * @return the number of threads the history processor uses to process events concurrently
         */
        public int getThreadCount() {
            return threadCount;
        }

        /**
         * Sets the number of threads the history processor uses to process events concurrently.
         *
         * @param threadCount the number of threads the history processor uses to process events concurrently
         */
        public void setThreadCount(int threadCount) {
            this.threadCount = threadCount;
        }

        /**
         * Returns the interval, in milliseconds, at which the history processor's coordinator attempts to claim
         * unclaimed segments.
         *
         * @return the segment-claim interval, in milliseconds
         */
        public long getTokenClaimInterval() {
            return tokenClaimInterval;
        }

        /**
         * Sets the interval, in milliseconds, at which the history processor's coordinator attempts to claim unclaimed
         * segments.
         *
         * @param tokenClaimInterval the segment-claim interval, in milliseconds
         */
        public void setTokenClaimInterval(long tokenClaimInterval) {
            this.tokenClaimInterval = tokenClaimInterval;
        }

        /**
         * Returns the duration, in milliseconds, after which the history processor extends a segment claim.
         *
         * @return the claim extension threshold, in milliseconds
         */
        public long getClaimExtensionThreshold() {
            return claimExtensionThreshold;
        }

        /**
         * Sets the duration, in milliseconds, after which the history processor extends a segment claim.
         *
         * @param claimExtensionThreshold the claim extension threshold, in milliseconds
         */
        public void setClaimExtensionThreshold(long claimExtensionThreshold) {
            this.claimExtensionThreshold = claimExtensionThreshold;
        }

        /**
         * Returns whether the history processor's coordinator also extends segment claims.
         *
         * @return whether the history processor's coordinator also extends segment claims
         */
        public boolean getCoordinatorClaimExtension() {
            return coordinatorClaimExtension;
        }

        /**
         * Sets whether the history processor's coordinator also extends segment claims.
         *
         * @param coordinatorClaimExtension whether the history processor's coordinator also extends segment claims
         */
        public void setCoordinatorClaimExtension(boolean coordinatorClaimExtension) {
            this.coordinatorClaimExtension = coordinatorClaimExtension;
        }
    }
}

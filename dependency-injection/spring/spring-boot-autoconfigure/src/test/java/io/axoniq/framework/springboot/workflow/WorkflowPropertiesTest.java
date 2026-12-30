/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.springboot.workflow;

import io.axoniq.framework.springboot.WorkflowProperties;
import io.axoniq.framework.springboot.autoconfig.WorkflowAutoConfiguration;
import io.axoniq.framework.workflow.configuration.WorkflowConfigurationDefaults;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import org.axonframework.eventsourcing.snapshot.api.SnapshotPolicy;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The workflow properties are the application-facing surface of the {@code axon.workflow} prefix, so the binding of
 * every property is asserted here: a renamed prefix or setter still starts the application, silently on the default.
 */
class WorkflowPropertiesTest {

    private final ApplicationContextRunner contextRunner =
            new ApplicationContextRunner().withUserConfiguration(TestConfiguration.class);

    @Test
    void initialSegmentCountBindsFromTheApplicationProperties() {
        contextRunner.withPropertyValues("axon.workflow.initial-segment-count=16")
                     .run(context -> assertThat(
                             context.getBean(WorkflowProperties.class).getInitialSegmentCount()
                     ).isEqualTo(16));
    }

    @Test
    void batchSizeBindsFromTheApplicationProperties() {
        contextRunner.withPropertyValues("axon.workflow.batch-size=50")
                     .run(context -> assertThat(
                             context.getBean(WorkflowProperties.class).getBatchSize()
                     ).isEqualTo(50));
    }

    @Test
    void threadCountBindsFromTheApplicationProperties() {
        contextRunner.withPropertyValues("axon.workflow.thread-count=4")
                     .run(context -> assertThat(
                             context.getBean(WorkflowProperties.class).getThreadCount()
                     ).isEqualTo(4));
    }

    @Test
    void tokenClaimIntervalBindsFromTheApplicationProperties() {
        contextRunner.withPropertyValues("axon.workflow.token-claim-interval=2500")
                     .run(context -> assertThat(
                             context.getBean(WorkflowProperties.class).getTokenClaimInterval()
                     ).isEqualTo(2500L));
    }

    @Test
    void claimExtensionThresholdBindsFromTheApplicationProperties() {
        contextRunner.withPropertyValues("axon.workflow.claim-extension-threshold=7500")
                     .run(context -> assertThat(
                             context.getBean(WorkflowProperties.class).getClaimExtensionThreshold()
                     ).isEqualTo(7500L));
    }

    @Test
    void coordinatorClaimExtensionBindsFromTheApplicationProperties() {
        contextRunner.withPropertyValues("axon.workflow.coordinator-claim-extension=true")
                     .run(context -> assertThat(context.getBean(WorkflowProperties.class)
                                                       .getCoordinatorClaimExtension()).isTrue());
    }

    @Test
    void checkpointIntervalBindsFromTheApplicationProperties() {
        contextRunner.withPropertyValues("axon.workflow.checkpoint-interval=1000")
                     .run(context -> assertThat(
                             context.getBean(WorkflowProperties.class).getCheckpointInterval()
                     ).isEqualTo(1000L));
    }

    @Test
    void checkpointIntervalDefaultsToRequestingACheckpointAfterEveryEvent() {
        contextRunner.run(context -> assertThat(
                context.getBean(WorkflowProperties.class).getCheckpointInterval()
        ).isZero());
    }

    @Test
    void taskQueueCapacityBindsFromTheApplicationProperties() {
        contextRunner.withPropertyValues("axon.workflow.task-queue-capacity=50")
                     .run(context -> assertThat(
                             context.getBean(WorkflowProperties.class).getTaskQueueCapacity()
                     ).isEqualTo(50));
    }

    @Test
    void taskQueueCapacityDefaultsToTheDefaultOfTheWorkflowModule() {
        contextRunner.run(context -> assertThat(
                context.getBean(WorkflowProperties.class).getTaskQueueCapacity()
        ).isEqualTo(WorkflowConfiguration.DEFAULT_TASK_QUEUE_CAPACITY));
    }

    @Test
    void everyPropertyDefaultsToTheSameValueAsEventProcessorPropertiesProcessorSettings() {
        contextRunner.run(context -> {
            var properties = context.getBean(WorkflowProperties.class);
            assertThat(properties.getInitialSegmentCount())
                    .as("Matches EventProcessorProperties.ProcessorSettings' own default, so an application that "
                                + "sets none of these properties gets identical processor behavior.")
                    .isEqualTo(16);
            assertThat(properties.getBatchSize()).isEqualTo(1);
            assertThat(properties.getThreadCount()).isEqualTo(4);
            assertThat(properties.getTokenClaimInterval()).isEqualTo(5000L);
            assertThat(properties.getClaimExtensionThreshold()).isEqualTo(5000L);
            assertThat(properties.getCoordinatorClaimExtension()).isFalse();
        });
    }

    @Nested
    class Snapshots {

        private final ApplicationContextRunner autoConfigurationRunner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(WorkflowAutoConfiguration.class));

        @Test
        void snapshotsAreDisabledWithFiftyEventsPerSnapshotByDefault() {
            contextRunner.run(context -> {
                // when
                var snapshots = context.getBean(WorkflowProperties.class).getSnapshots();

                // then
                assertThat(snapshots.isEnabled()).isFalse();
                assertThat(snapshots.getRunningWorkflows().getAfterEvents()).isEqualTo(50);
                assertThat(snapshots.getWorkflowState().getAfterEvents()).isEqualTo(50);
                assertThat(snapshots.getWaitAssociations().getAfterEvents()).isEqualTo(50);
            });
        }

        @Test
        void snapshotPropertiesBindFromTheApplicationProperties() {
            contextRunner.withPropertyValues(
                    "axon.workflow.snapshots.enabled=true",
                    "axon.workflow.snapshots.running-workflows.after-events=250",
                    "axon.workflow.snapshots.workflow-state.after-events=75",
                    "axon.workflow.snapshots.wait-associations.after-events=300"
            ).run(context -> {
                // when
                var snapshots = context.getBean(WorkflowProperties.class).getSnapshots();

                // then
                assertThat(snapshots.isEnabled()).isTrue();
                assertThat(snapshots.getRunningWorkflows().getAfterEvents()).isEqualTo(250);
                assertThat(snapshots.getWorkflowState().getAfterEvents()).isEqualTo(75);
                assertThat(snapshots.getWaitAssociations().getAfterEvents()).isEqualTo(300);
            });
        }

        @Test
        void snapshotPoliciesAreRegisteredOnlyWhenSnapshotsAreEnabled() {
            autoConfigurationRunner.run(context -> assertThat(context).doesNotHaveBean(SnapshotPolicy.class));

            autoConfigurationRunner.withPropertyValues("axon.workflow.snapshots.enabled=true")
                                   .run(context -> assertThat(context)
                                           .hasBean(WorkflowConfigurationDefaults.RUNNING_WORKFLOWS_SNAPSHOT_POLICY)
                                           .hasBean(WorkflowConfigurationDefaults.WORKFLOW_STATE_SNAPSHOT_POLICY)
                                           .hasBean(WorkflowConfigurationDefaults.WAIT_ASSOCIATIONS_SNAPSHOT_POLICY));
        }
    }

    @Test
    void theWorkflowIndexReadsTheEventStoreUnlessThePropertyNamesAnotherStore() {
        contextRunner.run(context -> assertThat(context.getBean(WorkflowProperties.class).getIndex().getStore())
                .isEqualTo(WorkflowProperties.IndexStore.EVENT_STORE));
        contextRunner.withPropertyValues("axon.workflow.index.store=event-store")
                     .run(context -> assertThat(context.getBean(WorkflowProperties.class).getIndex().getStore())
                             .isEqualTo(WorkflowProperties.IndexStore.EVENT_STORE));
        contextRunner.withPropertyValues("axon.workflow.index.store=jdbc")
                     .run(context -> assertThat(context.getBean(WorkflowProperties.class).getIndex().getStore())
                             .isEqualTo(WorkflowProperties.IndexStore.JDBC));
    }

    @Configuration
    @EnableConfigurationProperties(WorkflowProperties.class)
    static class TestConfiguration {

    }
}

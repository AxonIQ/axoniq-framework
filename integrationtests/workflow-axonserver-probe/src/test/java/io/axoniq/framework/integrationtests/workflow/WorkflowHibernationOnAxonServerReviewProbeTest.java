/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import eu.rekawek.toxiproxy.Proxy;
import eu.rekawek.toxiproxy.ToxiproxyClient;
import eu.rekawek.toxiproxy.model.ToxicDirection;
import io.axoniq.framework.axonserver.connector.api.AxonServerConfiguration;
import io.axoniq.framework.testcontainer.AxonServerContainer;
import io.axoniq.framework.workflow.configuration.WorkflowConfigurer;
import io.axoniq.framework.workflow.configuration.WorkflowModule;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.PayloadMapping;
import io.axoniq.framework.workflow.dsl.api.PrimitiveMetadata;
import io.axoniq.framework.workflow.dsl.api.StepStatus;
import io.axoniq.framework.workflow.dsl.api.Timing;
import io.axoniq.framework.workflow.dsl.api.WaitForStepDefinition;
import io.axoniq.framework.workflow.dsl.api.WorkflowStatus;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowConfiguration;
import io.axoniq.framework.workflow.runtime.api.execution.context.WorkflowExecution;
import io.axoniq.framework.workflow.runtime.execution.AbstractWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.DefaultEventNameCustomizer;
import io.axoniq.framework.workflow.runtime.execution.EventSourcedWorkflowState;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.payload.GlobalOnlyPayloadReducer;
import io.axoniq.framework.workflow.runtime.execution.payload.LocalOnlyPayloadReducer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.axonframework.modelling.repository.Repository;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;

/**
 * Review probe for PR 799, not for merge: can a wake's read of a real Axon Server finish after the restore timeout,
 * which leaves the workflow stuck in memory on the PR head? Axon Server runs in a container (DCB context, dev mode);
 * the application reaches it through toxiproxy, which can add latency for a while.
 * <p>
 * The same file runs on the PR base (no hibernation API, the workflow stays in memory) and the head (hibernation on,
 * through reflection).
 *
 * @author Mateusz Nowak
 */
class WorkflowHibernationOnAxonServerReviewProbeTest {

    private static final String SLEEP_STEP = "cooldown";
    private static final String WAIT_STEP = "awaitPaid";
    private static final Network NETWORK = Network.newNetwork();
    private static final AxonServerContainer AXON_SERVER =
            new AxonServerContainer("docker.axoniq.io/axoniq/axonserver:latest")
                    .withAxonServerHostname("localhost")
                    .withDevMode(true)
                    .withDcbContext(true);
    private static final GenericContainer<?> TOXIPROXY =
            new GenericContainer<>("ghcr.io/shopify/toxiproxy:2.12.0").withExposedPorts(8474, 8666);
    private static Proxy proxy;

    private final List<AxonConfiguration> configurations = new ArrayList<>();
    private String module;
    private boolean hibernationOff;
    private boolean cutAtWakeCommit;
    private final List<String> wakeWork = java.util.Collections.synchronizedList(new ArrayList<>());
    private final List<String> wakeOutcomes = java.util.Collections.synchronizedList(new ArrayList<>());

    @BeforeAll
    static void startContainers() throws Exception {
        AXON_SERVER.withNetwork(NETWORK).withNetworkAliases("axonserver");
        TOXIPROXY.withNetwork(NETWORK);
        AXON_SERVER.start();
        TOXIPROXY.start();
        var client = new ToxiproxyClient(TOXIPROXY.getHost(), TOXIPROXY.getMappedPort(8474));
        proxy = client.createProxy("axonserver", "0.0.0.0:8666", "axonserver:8124");
    }

    @AfterAll
    static void stopContainers() {
        TOXIPROXY.stop();
        AXON_SERVER.stop();
    }

    @AfterEach
    void tearDown() throws Exception {
        proxy.enable();
        for (var toxic : proxy.toxics().getAll()) {
            toxic.remove();
        }
        configurations.forEach(AxonConfiguration::shutdown);
    }

    @RepeatedTest(3)
    void deadlineWakeWithAOneMillisecondRestoreTimeout(RepetitionInfo repetition) {
        // given: a hibernated sleep of 2 seconds; the restore timeout drops to 1 ms once the segments are claimed, so
        // the wake's read of Axon Server cannot finish within it
        module = "asprobe1x" + repetition.getCurrentRepetition();
        var configuration = start();
        var workflowId = startSleepingWorkflow(configuration);
        restoreTimeout(configuration, Duration.ofMillis(1));

        // when / then: the deadline wakes it
        report("oneMillisecondRestoreTimeout", configuration, workflowId);
    }

    @RepeatedTest(3)
    void deadlineWakeWhileAxonServerAnswersThreeSecondsLate(RepetitionInfo repetition) throws Exception {
        // given: a hibernated sleep of 2 seconds and a restore timeout of 1 second
        module = "asprobe2x" + repetition.getCurrentRepetition();
        var configuration = start();
        var workflowId = startSleepingWorkflow(configuration);
        restoreTimeout(configuration, Duration.ofSeconds(1));

        // when: every answer of Axon Server is 3 seconds late while the deadline wakes it, then the network recovers
        proxy.toxics().latency("late", ToxicDirection.DOWNSTREAM, 3000);
        LockSupport.parkNanos(Duration.ofSeconds(7).toNanos());
        proxy.toxics().get("late").remove();

        // then
        report("threeSecondsLate", configuration, workflowId);
    }

    @RepeatedTest(3)
    void eventWakeWithAOneMillisecondRestoreTimeout(RepetitionInfo repetition) {
        // given: a hibernated workflow waiting for a paid event; the restore timeout drops to 1 ms once the segments
        // are claimed, so the event wake's read of Axon Server cannot finish within it
        module = "asprobe3x" + repetition.getCurrentRepetition();
        var configuration = start();
        var workflowId = startWorkflow(configuration, "wait", WAIT_STEP);
        restoreTimeout(configuration, Duration.ofMillis(1));

        // when
        publish(configuration, new GenericEventMessage(new MessageType(module + "-paid"), Map.of("kind", "paid")));

        // then
        report("eventWakeOneMillisecondRestoreTimeout", configuration, workflowId);
    }

    /**
     * F2 real: the connection to Axon Server is cut (toxiproxy disabled) in the wake's prepare-commit phase and
     * restored once the wake's unit of work ended, so anything the wake still sends to Axon Server at commit fails.
     */
    @RepeatedTest(3)
    void eventWakeWithTheConnectionCutAtItsCommit(RepetitionInfo repetition) {
        // given
        module = "asf2event" + repetition.getCurrentRepetition();
        cutAtWakeCommit = true;
        var configuration = start();
        var workflowId = startWorkflow(configuration, "wait", WAIT_STEP);

        // when
        publish(configuration, new GenericEventMessage(new MessageType(module + "-paid"), Map.of("kind", "paid")));

        // then
        reportWake("asCutEventWake", configuration, workflowId);
    }

    @RepeatedTest(3)
    void deadlineWakeWithTheConnectionCutAtItsCommit(RepetitionInfo repetition) {
        // given
        module = "asf2deadline" + repetition.getCurrentRepetition();
        cutAtWakeCommit = true;
        var configuration = start();
        var workflowId = startSleepingWorkflow(configuration);

        // when / then: the deadline wakes it
        reportWake("asCutDeadlineWake", configuration, workflowId);
    }

    @RepeatedTest(3)
    void eventWithTheSameHookAndHibernationOff(RepetitionInfo repetition) {
        // given
        module = "asf2off" + repetition.getCurrentRepetition();
        cutAtWakeCommit = true;
        hibernationOff = true;
        var configuration = start();
        var workflowId = startWorkflow(configuration, "wait", WAIT_STEP);

        // when
        publish(configuration, new GenericEventMessage(new MessageType(module + "-paid"), Map.of("kind", "paid")));

        // then
        reportWake("asCutHibernationOff", configuration, workflowId);
    }

    private void reportWake(String row, AxonConfiguration configuration, String workflowId) {
        try {
            await().atMost(20, TimeUnit.SECONDS).until(() -> wakeOutcomes.stream().anyMatch(
                    outcome -> outcome.equals("completed") || outcome.startsWith("failed")));
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            wakeOutcomes.add("no wake ended within 20s");
        }
        System.out.println("PROBE-AS-F2 " + row + " wakeOutcomes=" + wakeOutcomes
                                   + " wakeQueuedAfterInvocation=" + wakeWork);
        report(row, configuration, workflowId);
    }

    /** Marks a wake's unit of work: lists its queued work and cuts the link to Axon Server during its commit. */
    private final class CuttingWakeUnitOfWorkFactory implements UnitOfWorkFactory {

        private final UnitOfWorkFactory delegate;

        private CuttingWakeUnitOfWorkFactory(UnitOfWorkFactory delegate) {
            this.delegate = delegate;
        }

        @Override
        public org.axonframework.messaging.core.unitofwork.UnitOfWork create(
                String identifier,
                java.util.function.Function<org.axonframework.messaging.core.unitofwork.UnitOfWorkConfiguration,
                        org.axonframework.messaging.core.unitofwork.UnitOfWorkConfiguration> customization) {
            var unitOfWork = delegate.create(identifier, customization);
            if (identifier.startsWith("wake-")) {
                WakeCommitInspector.recordAfterInvocation(unitOfWork, wakeWork);
                unitOfWork.runOnPrepareCommit(ctx -> {
                    try {
                        proxy.disable();
                        wakeOutcomes.add("connection cut");
                    } catch (java.io.IOException e) {
                        throw new IllegalStateException(e);
                    }
                });
                unitOfWork.whenComplete(ctx -> {
                    wakeOutcomes.add("completed");
                    reconnect();
                });
                unitOfWork.onError((ctx, phase, e) -> {
                    wakeOutcomes.add("failed in " + phase + ": " + e);
                    reconnect();
                });
            }
            return unitOfWork;
        }

        private void reconnect() {
            try {
                proxy.enable();
            } catch (java.io.IOException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    private boolean hibernating() {
        return hibernationAvailable() && !hibernationOff;
    }

    // ---- harness ----

    private AxonConfiguration start() {
        var axonServer = new AxonServerConfiguration();
        axonServer.setServers(TOXIPROXY.getHost() + ":" + TOXIPROXY.getMappedPort(8666));
        axonServer.setForceReconnectThroughServers(true);
        var wfModule = WorkflowModule.configure(module, ProbeContext.class)
                                     .definition(d -> d.declarative(c -> this::body)
                                                       .workflowName(module)
                                                       .on(c -> EventConditions.fromQualifiedName(
                                                               new QualifiedName(module + "-start")))
                                                       .notCustomized())
                                     .contextFactory(c -> ProbeContext::new);
        if (hibernating()) {
            try {
                var settingsType = Class.forName("io.axoniq.framework.workflow.configuration.WorkflowHibernationConfiguration");
                var settings = settingsType.getConstructor(java.time.Duration.class)
                                           .newInstance(java.time.Duration.ofMillis(60_000L));
                WorkflowModule.OptionalPhase.class.getMethod("withHibernation", settingsType).invoke(wfModule, settings);
            } catch (ReflectiveOperationException e) {
                throw new IllegalStateException(e);
            }
        }
        var configurer = WorkflowConfigurer.create();
        configurer.componentRegistry(cr -> cr
                .registerComponent(AxonServerConfiguration.class, c -> axonServer)
                .registerComponent(TokenStore.class, c -> new InMemoryTokenStore())
                .registerModule(wfModule));
        if (cutAtWakeCommit) {
            configurer.componentRegistry(cr -> cr.registerDecorator(
                    org.axonframework.common.configuration.DecoratorDefinition.forType(UnitOfWorkFactory.class)
                                                                              .with((cfg, name, delegate) ->
                                                                                            new CuttingWakeUnitOfWorkFactory(delegate))));
        }
        var configuration = configurer.build();
        configurations.add(configuration);
        configuration.start();
        return configuration;
    }

    private String startSleepingWorkflow(AxonConfiguration configuration) {
        return startWorkflow(configuration, "sleep", SLEEP_STEP);
    }

    private String startWorkflow(AxonConfiguration configuration, String kind, String step) {
        var event = new GenericEventMessage(new MessageType(module + "-start"), Map.of("kind", kind));
        publish(configuration, event);
        var workflowId = event.identifier();
        await().atMost(20, TimeUnit.SECONDS).ignoreExceptions()
               .until(() -> durableState(configuration, workflowId).getStep(step).status() == StepStatus.STARTED);
        if (hibernating()) {
            var engine = engine(configuration);
            await().atMost(10, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(50)).until(() -> {
                runPass(engine);
                return engine.workflowExecutions().stream().noneMatch(e -> e.workflowId().equals(workflowId));
            });
        }
        return workflowId;
    }

    private void report(String row, AxonConfiguration configuration, String workflowId) {
        boolean completed;
        try {
            await().atMost(20, TimeUnit.SECONDS).pollInterval(Duration.ofMillis(200)).ignoreExceptions()
                   .until(() -> durableState(configuration, workflowId).workflowStatus() == WorkflowStatus.COMPLETED);
            completed = true;
        } catch (org.awaitility.core.ConditionTimeoutException e) {
            completed = false;
        }
        var engine = engine(configuration);
        var held = engine.workflowExecutions().stream()
                         .filter(e -> e.workflowId().equals(workflowId))
                         .map(WorkflowExecution::isRunning)
                         .map(running -> running ? "running" : "heldButNotRunning")
                         .findFirst().orElse("notInMemory");
        String status;
        try {
            var state = durableState(configuration, workflowId);
            var step = state.getStep(SLEEP_STEP) != null ? state.getStep(SLEEP_STEP) : state.getStep(WAIT_STEP);
            status = state.workflowStatus() + " step=" + step.status();
        } catch (RuntimeException e) {
            status = "unreadable";
        }
        System.out.println("PROBE-AS " + row + " hibernation=" + hibernating() + " status=" + status
                                   + " execution=" + held);
        assertThat(completed).as("%s: the workflow completes (status %s, execution %s)", row, status, held)
                             .isTrue();
    }

    private void body(ProbeContext ctx) {
        if ("wait".equals(String.valueOf(ctx.workflowPayload().get("kind")))) {
            ctx.awaitEvent(new WaitForStepDefinition(
                    new PrimitiveMetadata(WAIT_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                    EventConditions.fromQualifiedName(new QualifiedName(module + "-paid")),
                    new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                    new Timing(Duration.ofMinutes(5))
            ));
            return;
        }
        ctx.waitForEvent(new WaitForStepDefinition(
                new PrimitiveMetadata(SLEEP_STEP, DefaultEventNameCustomizer.Builder.defaults()),
                EventConditions.never(),
                new PayloadMapping(LocalOnlyPayloadReducer.INSTANCE, GlobalOnlyPayloadReducer.INSTANCE),
                new Timing(Duration.ofSeconds(2))
        )).await();
    }

    private static void publish(AxonConfiguration configuration, GenericEventMessage event) {
        await().atMost(20, TimeUnit.SECONDS).ignoreExceptions().until(() -> {
            configuration.getComponent(UnitOfWorkFactory.class)
                         .create("publish")
                         .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                                .publish(ctx, event)
                                                                .thenApply(ignored -> event))
                         .orTimeout(10, TimeUnit.SECONDS)
                         .join();
            return true;
        });
    }

    @SuppressWarnings("unchecked")
    private static EventSourcedWorkflowState durableState(AxonConfiguration configuration, String workflowId) {
        var repository = (Repository<String, EventSourcedWorkflowState>) configuration
                .getComponents(Repository.class).values().stream()
                .filter(candidate -> candidate.entityType().equals(EventSourcedWorkflowState.class))
                .findFirst()
                .or(() -> configuration.getModuleConfigurations().stream()
                                       .flatMap(m -> m.getComponents(Repository.class).values().stream())
                                       .filter(candidate -> candidate.entityType()
                                                                     .equals(EventSourcedWorkflowState.class))
                                       .findFirst())
                .orElseThrow();
        return configuration.getComponent(UnitOfWorkFactory.class)
                            .create("read-" + workflowId)
                            .executeWithResult(ctx -> repository.loadOrCreate(workflowId, ctx)
                                                                .thenApply(managed -> managed.entity()))
                            .orTimeout(10, TimeUnit.SECONDS)
                            .join();
    }

    private static WorkflowEngine engine(Configuration configuration) {
        return configuration.getComponents(WorkflowEngine.class).values().stream().findFirst()
                            .or(() -> configuration.getModuleConfigurations().stream()
                                                   .flatMap(m -> m.getComponents(WorkflowEngine.class).values()
                                                                  .stream())
                                                   .findFirst())
                            .orElseThrow();
    }

    private static boolean hibernationAvailable() {
        try {
            Class.forName("io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationSupport");
            return true;
        } catch (ClassNotFoundException e) {
            return false;
        }
    }

    private static void runPass(WorkflowEngine engine) {
        try {
            var field = WorkflowEngine.class.getDeclaredField("hibernationSupport");
            field.setAccessible(true);
            var support = field.get(engine);
            var pass = java.util.Arrays.stream(support.getClass().getDeclaredMethods()).filter(m -> m.getParameterCount() == 0 && (m.getName().equals("scanForIdleWorkflows") || m.getName().equals("pass"))).findFirst().orElseThrow();
            pass.setAccessible(true);
            pass.invoke(support);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void restoreTimeout(AxonConfiguration configuration, Duration timeout) {
        try {
            var field = WorkflowEngine.class.getDeclaredField("restoreTimeout");
            field.setAccessible(true);
            field.set(engine(configuration), timeout);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Workflow context of the probe workflows.
     */
    static class ProbeContext extends AbstractWorkflowContext {

        ProbeContext(Map<String, @Nullable Object> payload,
                     String workflowId,
                     ProcessingContext processingContext,
                     WorkflowConfiguration<?> workflowConfiguration) {
            super(workflowId, payload, processingContext, workflowConfiguration);
        }
    }
}

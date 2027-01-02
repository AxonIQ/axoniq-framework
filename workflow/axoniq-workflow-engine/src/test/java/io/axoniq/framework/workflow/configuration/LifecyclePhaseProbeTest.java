/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.configuration;

import org.axonframework.messaging.core.unitofwork.*;
import org.junit.jupiter.api.*;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import static org.assertj.core.api.Assertions.*;

class LifecyclePhaseProbeTest {
    @Test
    void timeoutCleanupSharesTheAlternativePhase() throws Exception {
        for (int order : new int[]{30001, 40000, 40001}) {
            var config = WorkflowConfigurer.create().build();
            var scheduler = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
            try {
                var factory = new org.axonframework.messaging.core.timeout.TimeoutUnitOfWorkFactory(
                        config.getComponent(UnitOfWorkFactory.class), "probe", 100, 1000, 1000, scheduler);
                var uow = factory.create("timeout-phase");
                var gate = new CompletableFuture<Void>();
                uow.on(() -> order, c -> gate);
                var result = uow.execute();
                Thread.sleep(400);
                System.out.println("TIMEOUT_PROBE order=" + order + " done=" + result.isDone() + " failed=" + result.isCompletedExceptionally());
                if (order == 40001) assertThat(result).isNotDone();
                else assertThat(result).isCompletedExceptionally();
                gate.complete(null);
            } finally { scheduler.shutdownNow(); }
        }
    }

    @Test
    void failuresSkipLaterPhasesAndAllSamePhaseActionsStart() {
        for (String failure : new String[]{"none", "invocation", "commit", "wait"}) {
            var config = WorkflowConfigurer.create().build();
            var uow = config.getComponent(UnitOfWorkFactory.class).create("phase-probe");
            var trace = new ArrayList<String>();
            var gate = new CompletableFuture<Void>();
            uow.onInvocation(c -> {
                trace.add("invocation");
                return failure.equals("invocation") ? CompletableFuture.failedFuture(new IllegalStateException()) : CompletableFuture.completedFuture(null);
            });
            uow.onCommit(c -> {
                trace.add("commit");
                return failure.equals("commit") ? CompletableFuture.failedFuture(new IllegalStateException()) : CompletableFuture.completedFuture(null);
            });
            uow.on(() -> ProcessingLifecycle.DefaultPhases.COMMIT.order() + 1, c -> {
                trace.add("wait"); return gate;
            });
            uow.runOnAfterCommit(c -> trace.add("after"));
            uow.runOn(() -> ProcessingLifecycle.DefaultPhases.AFTER_COMMIT.order() + 1, c -> trace.add("cleanup"));
            uow.onError((c,p,e) -> trace.add("error:"+p.order()));
            var result = uow.execute();
            if (failure.equals("none") || failure.equals("wait")) {
                assertThat(trace).containsExactly("invocation", "commit", "wait");
                assertThat(result).isNotDone();
                if (failure.equals("wait")) gate.completeExceptionally(new IllegalStateException());
                else gate.complete(null);
            }
            try { result.orTimeout(2, TimeUnit.SECONDS).join(); } catch (Exception ignored) { }
            System.out.println("PHASE_PROBE " + failure + " " + trace);
            if (failure.equals("none")) assertThat(trace).containsExactly("invocation", "commit", "wait", "after", "cleanup");
            if (failure.equals("commit")) assertThat(trace).containsExactly("invocation", "commit", "error:30000");
            if (failure.equals("invocation")) assertThat(trace).containsExactly("invocation", "error:0");
            if (failure.equals("wait")) assertThat(trace).containsExactly("invocation", "commit", "wait", "error:30001");
        }
    }
}

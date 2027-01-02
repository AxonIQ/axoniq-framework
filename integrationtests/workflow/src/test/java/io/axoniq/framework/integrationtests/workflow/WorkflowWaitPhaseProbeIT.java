/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import com.zaxxer.hikari.HikariDataSource;
import io.axoniq.framework.workflow.annotation.Workflow;
import io.axoniq.framework.workflow.dsl.api.EventConditions;
import io.axoniq.framework.workflow.dsl.api.WorkflowStepResult;
import io.axoniq.framework.workflow.dsl.simple.SimpleWorkflowContext;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngine;
import io.axoniq.framework.workflow.runtime.execution.WorkflowEngineHibernationAccess;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.ConfigurationEnhancer;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.MessageHandlerInterceptor;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.PostgresTokenTableFactory;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.TokenSchema;
import org.axonframework.messaging.monitoring.MessageMonitor;
import org.axonframework.messaging.monitoring.configuration.MessageMonitorRegistry;
import org.axonframework.messaging.tracing.LoggingSpanFactory;
import org.axonframework.messaging.tracing.SpanFactory;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.LazyConnectionDataSourceProxy;
import org.springframework.jdbc.datasource.lookup.AbstractRoutingDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.lang.reflect.Proxy;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import javax.sql.DataSource;

/** Probe, not a regression test: prints what the wait for a full task queue does to connections, tokens and rows. */
class WorkflowWaitPhaseProbeIT {

    private static final int CAPACITY = 5;
    private static int SEGMENTS = 4;
    private static final String PROCESSOR = "SimpleWorkflowContext";
    private static final String NO_JPA =
            "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration,"
                    + "org.springframework.boot.autoconfigure.data.jpa.JpaRepositoriesAutoConfiguration";
    private static final String LAZY_COMMIT = "spring.datasource.hikari.auto-commit=false";
    private static final AtomicInteger schemas = new AtomicInteger();
    private static PostgreSQLContainer postgres;

    @BeforeAll
    static void startDatabase() {
        postgres = new PostgreSQLContainer("postgres:16.2-alpine");
        postgres.start();
    }

    @AfterAll
    static void stopDatabase() {
        postgres.stop();
    }

    // ---------------------------------------------------------------- 1. connections held while 3 queues are full

    @Test
    void connections() {
        held("JPA, auto-commit true (default)", false, false);
        held("JPA, auto-commit false", false, false, LAZY_COMMIT);
        held("JPA, auto-commit false, routing data source", false, false, List.of(Routing.class), LAZY_COMMIT);
        held("JPA, auto-commit false, interceptor writes a row", false, false, List.of(Audit.class), LAZY_COMMIT);
        held("JPA, auto-commit false, JPA workflow index", false, false, LAZY_COMMIT, "axon.workflow.index.store=jpa");
        held("JDBC, auto-commit true (default)", true, false, NO_JPA);
        held("JDBC, auto-commit false", true, false, NO_JPA, LAZY_COMMIT);
        held("JDBC, auto-commit false, axoniq-postgresql events", true, true, NO_JPA, LAZY_COMMIT);
        held("JPA, auto-commit false, axoniq-postgresql events", false, true, LAZY_COMMIT);
        held("JDBC, lazy data source proxy", true, false, List.of(LazyProxy.class), NO_JPA);
        held("JDBC, lazy data source proxy, interceptor writes a row", true, false,
             List.of(LazyProxy.class, Audit.class), NO_JPA);
    }

    private static void held(String name, boolean jdbc, boolean postgresEvents, String... properties) {
        held(name, jdbc, postgresEvents, List.of(), properties);
    }

    private static void held(String name, boolean jdbc, boolean postgresEvents, List<Class<?>> extra,
                             String... properties) {
        try (var app = start(jdbc, postgresEvents, extra, with(properties, "spring.datasource.hikari.maximum-pool-size=8"))) {
            var workflow = app.getBean(BusyWorkflow.class);
            try {
                int before = connections(app);
                publish(app, ids(3).map(id -> event("start", Map.of("id", id, "ticks", 1))));
                waitFor(20, () -> workflow.busy.get() == 3);
                publish(app, ticks(20));
                boolean full = waitFor(20, () -> fullQueues(app) == 3);
                sleep(1500);
                int during = connections(app);
                probe("held | %s | full queues=%d (%s) | connections in use before=%d while full=%d | token rows locked=%d",
                      name, fullQueues(app), full, before, during, lockedTokens(app));
            } finally {
                workflow.mayContinue.countDown();
            }
        } catch (Exception e) {
            probe("held | %s | FAILED %s", name, root(e));
        }
    }

    // ---------------------------------------------------------------- 2. one timeout of the wait

    /** The workflow stays busy for longer than the 30 s the release of its segment waits for it. */
    @Test
    void timeoutWhileTheReleaseGivesUpToo() {
        for (int i = 0; i < Integer.getInteger("probe.repeat", 1); i++) timeout(35_000);
    }

    @Test
    void timeout() {
        timeout(0);
    }

    private static void timeout(long busyAfterTheTimeout) {
        for (int batchSize : new int[]{1, 10}) {
            Observed.reset();
            try (var app = start(false, false, List.of(Audit.class, Observing.class),
                                 "axon.workflow.batch-size=" + batchSize)) {
                var workflow = app.getBean(BusyWorkflow.class);
                WorkflowEngineHibernationAccess.capacityTimeout(engine(app), Duration.ofSeconds(3));
                publish(app, ids(1).map(id -> event("start", Map.of("id", id, "ticks", 20))));
                waitFor(20, () -> workflow.busy.get() == 1);
                publish(app, ticks(20));
                waitFor(20, () -> fullQueues(app) == 1);
                sleep(1000);
                probe("timeout | batch size %d | while waiting: rows committed=%s, monitor success=%s", batchSize,
                      rows(app).values().stream().mapToInt(i -> i).sum(), Observed.count("success"));
                boolean failed = waitFor(20, () -> Observed.failures() > 0);
                String token = tokens(app).toString();
                sleep(busyAfterTheTimeout);
                workflow.mayContinue.countDown();
                boolean done = waitFor(60, () -> workflow.completed.size() == 1);
                sleep(3000);
                var left = workflow.threads.stream().filter(Thread::isAlive).toList();
                probe("timeout | busy " + busyAfterTheTimeout / 1000 + "s more | batch size %d | old workflow threads still waiting=%d of %d",
                      batchSize, left.size(), workflow.threads.size());
                left.forEach(Thread::interrupt);
                var rows = rows(app);
                probe("timeout | batch size %d | batch failed=%s stored tokens then=%s | workflow completed=%s runs=%d ticks missing=%d",
                      batchSize, failed, token, done, workflow.busy.get(), 20 - rows.size());
                probe("timeout | busy " + busyAfterTheTimeout / 1000 + "s more | batch size %d | rows written per tick=%s total=%d", batchSize, rows,
                      rows.values().stream().mapToInt(i -> i).sum());
                probe("timeout | batch size %d | monitor: success=%d failure=%d, same event reported as both=%d",
                      batchSize, Observed.count("success"), Observed.failures(), Observed.both());
                if (batchSize == 1) {
                    probe("observability | monitored components=%s", Observed.monitored);
                    probe("observability | span names=%s", Observed.spans);
                }
            } catch (Exception e) {
                probe("timeout | batch size %d | FAILED %s", batchSize, root(e));
            }
        }
    }

    // ---------------------------------------------------------------- 3. many timeouts while workflows make progress

    @Test
    void manyTimeouts() {
        int ticks = 60;
        for (int round = 1; round <= 3; round++) {
            Observed.reset();
            try (var app = start(false, false, List.of(Observing.class), "axon.workflow.batch-size=10",
                                 "axon.workflow.token-claim-interval=200")) {
                var workflow = app.getBean(BusyWorkflow.class);
                workflow.mayContinue.countDown();
                workflow.stallEvery = 15;
                WorkflowEngineHibernationAccess.capacityTimeout(engine(app), Duration.ofMillis(300));
                publish(app, ids(4).map(id -> event("start", Map.of("id", id, "ticks", ticks))));
                waitFor(20, () -> workflow.busy.get() == 4);
                var running = new AtomicBoolean(true);
                var regressions = new AtomicInteger();
                var stores = new AtomicInteger();
                var sampler = Thread.ofPlatform().start(() -> {
                    Map<Integer, Long> last = new HashMap<>();
                    while (running.get()) {
                        tokens(app).forEach((segment, position) -> {
                            Long previous = last.put(segment, position);
                            if (previous != null && position < previous) regressions.incrementAndGet();
                            if (previous != null && position > previous) stores.incrementAndGet();
                        });
                        sleep(10);
                    }
                });
                publish(app, ticks(ticks));
                boolean done = waitFor(120, () -> workflow.completed.size() == 4);
                running.set(false);
                sampler.join();
                probe("many timeouts | round %d | completed=%d of 4 (%s) got every tick in order=%s | failed events=%d workflow runs=%d | token moved forward=%d backward=%d",
                      round, workflow.completed.size(), done,
                      workflow.completed.values().stream().allMatch(got -> got.equals(IntStream.range(0, ticks).boxed().toList())),
                      Observed.failures(), workflow.busy.get(), stores.get(), regressions.get());
            } catch (Exception e) {
                probe("many timeouts | round %d | FAILED %s", round, root(e));
            }
        }
    }

    // ---------------------------------------------------------------- 4. an ordinary handler in the workflow processor

    @Test
    void ordinaryHandlerInTheWorkflowProcessor() {
        OrdinaryHandler.threads.clear();
        try (var app = start(false, false, List.of(SameProcessor.class))) {
            var names = new ArrayList<String>();
            collect(app.getBean(AxonConfiguration.class), "root", names);
            probe("same processor | application started, processors=%s", names);
            var workflow = app.getBean(BusyWorkflow.class);
            workflow.mayContinue.countDown();
            publish(app, ids(1).map(id -> event("start", Map.of("id", id, "ticks", 5))));
            boolean started = waitFor(10, () -> workflow.busy.get() == 1);
            publish(app, ticks(5));
            waitFor(10, () -> workflow.completed.size() == 1);
            probe("same processor | workflow started=%s completed=%d, ordinary handler called=%d on %s", started,
                  workflow.completed.size(), OrdinaryHandler.threads.size(), new TreeSet<>(OrdinaryHandler.threads));
        } catch (Exception e) {
            probe("same processor | application does not start: %s", root(e));
        }
    }

    // ---------------------------------------------------------------- 5. auto-commit false for the rest of the application

    @Test
    void plainWriteOutsideATransaction() {
        for (String autoCommit : List.of("true", "false")) {
            try (var app = start(false, false, List.of(), "spring.datasource.hikari.auto-commit=" + autoCommit)) {
                int updated = app.getBean(JdbcTemplate.class).update("insert into audit values (1)");
                probe("plain write | auto-commit %s | JdbcTemplate reported %d row, rows in the table afterwards=%s",
                      autoCommit, updated, rows(app).getOrDefault(1, 0));
            }
        }
    }

    // ---------------------------------------------------------------- 6. the dead letter queue on the workflow processor

    @Test
    void deadLetterQueue() {
        try (var app = start(false, false, List.of(Poison.class),
                             "axon.eventhandling.processors[" + PROCESSOR + "].dlq.enabled=true")) {
            var workflow = app.getBean(BusyWorkflow.class);
            WorkflowEngineHibernationAccess.capacityTimeout(engine(app), Duration.ofSeconds(3));
            publish(app, ids(1).map(id -> event("start", Map.of("id", id, "ticks", 20))));
            waitFor(20, () -> workflow.busy.get() == 1);
            publish(app, ticks(20));
            boolean full = waitFor(20, () -> fullQueues(app) == 1);
            sleep(6000);
            workflow.mayContinue.countDown();
            probe("dead letters | queue full=%s, dead letters after the timeout=%d", full, deadLetters(app));
            boolean done = waitFor(60, () -> workflow.completed.size() == 1);
            publish(app, Stream.of(event("tick", Map.of()).andMetadata(Map.of("n", "99", "poison", "yes"))));
            sleep(3000);
            probe("dead letters | workflow completed=%s, control: an interceptor that throws gives dead letters=%d", done, deadLetters(app));
        }
    }

    private static int deadLetters(ConfigurableApplicationContext app) {
        return direct(app, c -> {
            try (var rs = c.createStatement().executeQuery("select count(*) from dead_letter_entry")) {
                rs.next();
                return rs.getInt(1);
            }
        });
    }

    @Configuration
    static class Poison {

        @Bean
        MessageHandlerInterceptor<EventMessage> poisonInterceptor() {
            return (message, context, chain) -> message.metadata().containsKey("poison")
                    ? org.axonframework.messaging.core.MessageStream.failed(new IllegalStateException("poison"))
                    : chain.proceed(message, context);
        }
    }

    // ---------------------------------------------------------------- 7. connections while the segments are released after the timeout

    @Test
    void connectionsDuringTheRelease() {
        for (String autoCommit : List.of("true", "false")) {
            try (var app = start(false, false, List.of(), "spring.datasource.hikari.auto-commit=" + autoCommit)) {
                var workflow = app.getBean(BusyWorkflow.class);
                WorkflowEngineHibernationAccess.capacityTimeout(engine(app), Duration.ofSeconds(4));
                publish(app, ids(3).map(id -> event("start", Map.of("id", id, "ticks", 20))));
                waitFor(20, () -> workflow.busy.get() == 3);
                publish(app, ticks(20));
                boolean full = waitFor(20, () -> fullQueues(app) == 3);
                var series = new ArrayList<Integer>();
                for (int second = 0; second < 40; second++) series.add(connections(app));
                workflow.mayContinue.countDown();
                boolean done = waitFor(60, () -> workflow.completed.size() == 3);
                probe("release | auto-commit %s | 3 full queues=%s, timeout after 4 s | lowest number of connections in use per second=%s | completed=%s",
                      autoCommit, full, series, done);
            }
        }
    }

    // ---------------------------------------------------------------- 8. what is true while a batch waits, and the order of the steps

    @Test
    void stepsAroundTheWait() {
        SEGMENTS = 1;
        try {
            Steps.reset();
            int waiting = 0;
            try (var app = start(false, false, List.of(StepRecorder.class), "axon.workflow.batch-size=1")) {
                var workflow = app.getBean(BusyWorkflow.class);
                fill(app, workflow);
                waiting = Steps.lastHandled();
                int connections = connections(app);
                String last = "tick " + waiting + ": ";
                probe("during the wait | the batch of tick %d fills the queue | connections in use=%d | its row is committed=%s | stored position=%d, position the processor reports=%d, position of the event=%d | reported as handled to the metrics=%s | application callback runOnAfterCommit ran=%s",
                      waiting, connections, rows(app).containsKey(waiting), tokens(app).get(0), reported(app),
                      Steps.position, Steps.all.contains(last + "metrics: success"),
                      Steps.all.contains(last + "runOnAfterCommit callback"));
                Steps.all.add("-- the workflow takes events again --");
                workflow.mayContinue.countDown();
                waitFor(30, () -> workflow.completed.size() == 1);
                sleep(1500);
                int from = Steps.all.indexOf(last + "handled");
                var steps = Steps.all.stream().skip(from).filter(s -> s.startsWith(last) || s.startsWith("--")).toList();
                probe("order of the steps | %s", String.join(" -> ", steps));
                probe("afterwards | position the processor reports=%d stored=%d, workflow completed with every tick=%s, rows per tick=%s",
                      reported(app), tokens(app).get(0), everyTick(workflow), rows(app));
            }
            probe("threads | %s", Steps.threads);
            commitFails(waiting);
        } finally {
            SEGMENTS = 4;
        }
    }

    /** PostgreSQL itself rejects the commit: the row breaks a unique constraint that is checked at commit. */
    private static void commitFails(int tick) {
        Steps.reset();
        Steps.failCommitOf = tick;
        try (var app = start(false, false, List.of(StepRecorder.class), "axon.workflow.batch-size=1")) {
            var workflow = app.getBean(BusyWorkflow.class);
            publish(app, ids(1).map(id -> event("start", Map.of("id", id, "ticks", 20))));
            waitFor(20, () -> workflow.busy.get() == 1);
            publish(app, ticks(20));
            waitFor(20, () -> Steps.all.contains("tick " + tick + ": handled"));
            long start = System.nanoTime();
            boolean failed = waitFor(5, () -> Steps.all.contains("tick " + tick + ": onError callback"));
            long millis = (System.nanoTime() - start) / 1_000_000;
            probe("failed commit | the commit of tick %d, which fills the queue, fails | failure seen while the workflow is still busy=%s after %d ms | steps=%s",
                  tick, failed, millis, Steps.all.stream().filter(s -> s.startsWith("tick " + tick + ": ")).toList());
            workflow.mayContinue.countDown();
            boolean done = waitFor(60, () -> workflow.completed.size() == 1);
            sleep(1000);
            probe("failed commit | workflow completed=%s with every tick=%s, rows lost=%s written twice=%s", done,
                  everyTick(workflow), lost(rows(app)), twice(rows(app)));
        } finally {
            Steps.failCommitOf = -1;
        }
    }

    // ---------------------------------------------------------------- 9. SQL and callbacks of a batch whose wait times out

    @Test
    void sqlOfABatchThatTimesOutWorkflowContinues() {
        sqlOfABatchThatTimesOut(0);
    }

    @Test
    void sqlOfABatchThatTimesOutWorkflowStaysStuck() {
        sqlOfABatchThatTimesOut(35_000);
    }

    private static void sqlOfABatchThatTimesOut(int busyAfter) {
        SEGMENTS = 1;
        try {
            for (int batchSize : new int[]{1, 10}) {
                Steps.reset();
                try (var app = start(false, false, List.of(StepRecorder.class), "axon.workflow.batch-size=" + batchSize)) {
                    var workflow = app.getBean(BusyWorkflow.class);
                    WorkflowEngineHibernationAccess.capacityTimeout(engine(app), Duration.ofSeconds(3));
                    fill(app, workflow);
                    waitFor(20, () -> Steps.all.stream().anyMatch(s -> s.endsWith("onError callback")));
                    var failed = Steps.all.stream().filter(s -> s.endsWith("onError callback"))
                                          .map(s -> Integer.parseInt(s.substring(5, s.indexOf(':')))).collect(java.util.stream.Collectors.toCollection(TreeSet::new));
                    var saved = new TreeSet<>(rows(app).keySet());
                    saved.retainAll(failed);
                    long stored = tokens(app).get(0);
                    int first = failed.first();
                    probe("timeout | batch size %d, workflow busy %d s more | failed batch=ticks %s, of these saved in the database=%s | stored position=%d | first tick of it: %s",
                          batchSize, busyAfter / 1000, failed, saved, stored, Steps.all.stream().filter(s -> s.startsWith("tick " + first + ": ")).toList());
                    sleep(busyAfter);
                    workflow.mayContinue.countDown();
                    boolean done = waitFor(90, () -> workflow.completed.size() == 1);
                    sleep(3000);
                    probe("timeout | batch size %d, workflow busy %d s more | workflow completed=%s with every tick=%s | rows lost=%s, rows written twice or more=%s, row saved but runOnAfterCommit callback never ran=%s",
                          batchSize, busyAfter / 1000, done, everyTick(workflow), lost(rows(app)), twice(rows(app)),
                          rows(app).keySet().stream().filter(n -> !Steps.all.contains("tick " + n + ": runOnAfterCommit callback")).toList());
                    workflow.threads.forEach(Thread::interrupt);
                }
            }
        } finally {
            SEGMENTS = 4;
        }
    }

    /** Another workflow starts in the same batch whose wait times out: it must not get lost when the position is already stored. */
    @Test
    void aWorkflowStartsInTheBatchThatTimesOut() {
        SEGMENTS = 1;
        try {
            for (int startAt : new int[]{0, 7}) {
                Steps.reset();
                try (var app = start(false, false, List.of(StepRecorder.class), "axon.workflow.batch-size=10")) {
                    var workflow = app.getBean(BusyWorkflow.class);
                    WorkflowEngineHibernationAccess.capacityTimeout(engine(app), Duration.ofSeconds(3));
                    publish(app, ids(1).map(id -> event("start", Map.of("id", id, "ticks", 20))));
                    waitFor(20, () -> workflow.busy.get() == 1);
                    var events = new ArrayList<>(ticks(20).toList());
                    events.add(startAt, event("start", Map.of("id", "second", "ticks", 0)));
                    publish(app, events.stream());
                    boolean failed = waitFor(20, () -> Steps.all.stream().anyMatch(s -> s.endsWith("onError callback")));
                    var ticksInBatch = Steps.all.stream().filter(s -> s.endsWith("onError callback")).count();
                    long stored = tokens(app).get(0);
                    workflow.mayContinue.countDown();
                    boolean done = waitFor(60, () -> workflow.completed.size() == 2);
                    probe("start in the failed batch | start event before tick %d | batch failed=%s (%d ticks in it) stored position=%d | both workflows completed=%s: %s",
                          startAt, failed, ticksInBatch, stored, done, workflow.completed.keySet());
                    workflow.threads.forEach(Thread::interrupt);
                }
            }
        } finally {
            SEGMENTS = 4;
        }
    }

    /** The queue never gets full and no wait times out: the segment is released while the workflow still has open events. */
    @Test
    void sqlIsWrittenAgainWithoutAnyFullQueue() {
        SEGMENTS = 1;
        try {
            Steps.reset();
            try (var app = start(false, false, List.of(StepRecorder.class), "axon.workflow.batch-size=1")) {
                var workflow = app.getBean(BusyWorkflow.class);
                publish(app, ids(1).map(id -> event("start", Map.of("id", id, "ticks", 2))));
                waitFor(20, () -> workflow.busy.get() == 1);
                publish(app, ticks(2));
                waitFor(20, () -> rows(app).size() == 2);
                sleep(1000);
                probe("no full queue | full queues=%d, rows per tick before the release=%s, stored position=%d reported=%d", fullQueues(app), rows(app), tokens(app).get(0), reported(app));
                processor(app).releaseSegment(0);
                boolean again = waitFor(60, () -> rows(app).values().stream().anyMatch(n -> n > 1));
                sleep(1000);
                probe("no full queue | after the release of the segment: written again=%s, rows per tick=%s", again, rows(app));
                workflow.mayContinue.countDown();
                waitFor(60, () -> workflow.completed.size() == 1);
                workflow.threads.forEach(Thread::interrupt);
            }
        } finally {
            SEGMENTS = 4;
        }
    }

    // ---------------------------------------------------------------- 10. the node dies while a batch waits

    /** Events and tokens are in PostgreSQL. The first node loses its database for good, a second node takes over. */
    @Test
    void theNodeDiesDuringTheWait() {
        SEGMENTS = 1;
        try {
            Steps.reset();
            String schema = "s" + schemas.incrementAndGet();
            var first = start(schema, false, true, List.of(StepRecorder.class), "axon.workflow.batch-size=1");
            var workflow = first.getBean(BusyWorkflow.class);
            fill(first, workflow);
            int waiting = Steps.lastHandled();
            long stored = tokens(first).get(0);
            ((HikariDataSource) first.getBean(DataSource.class)).close();
            sleep(1000);
            var before = rows(first);
            probe("node dies | while the batch of tick %d waits | rows saved=%s, stored position=%d, position of that tick=%d",
                  waiting, before.keySet(), stored, Steps.position);
            try (var second = start(schema, false, true, List.of(StepRecorder.class), "axon.workflow.batch-size=1")) {
                var other = second.getBean(BusyWorkflow.class);
                other.mayContinue.countDown();
                boolean done = waitFor(90, () -> other.completed.size() == 1);
                sleep(1500);
                probe("node dies | second node: workflow completed=%s with every tick=%s | rows lost=%s, written twice=%s",
                      done, everyTick(other), lost(rows(second)), twice(rows(second)));
            }
            workflow.threads.forEach(Thread::interrupt);
            workflow.mayContinue.countDown();
            try { first.close(); } catch (Exception e) { probe("node dies | closing the dead node: %s", root(e)); }
        } finally {
            SEGMENTS = 4;
        }
    }

    private static void fill(ConfigurableApplicationContext app, BusyWorkflow workflow) {
        publish(app, ids(1).map(id -> event("start", Map.of("id", id, "ticks", 20))));
        if (!waitFor(20, () -> workflow.busy.get() == 1)) throw new IllegalStateException("workflow did not start");
        publish(app, ticks(20));
        if (!waitFor(20, () -> fullQueues(app) == 1)) throw new IllegalStateException("queue not full");
        sleep(1500);
    }

    private static boolean everyTick(BusyWorkflow workflow) {
        return !workflow.completed.isEmpty() && workflow.completed.values().stream().allMatch(
                got -> got.equals(IntStream.range(0, got.size()).boxed().toList()) && !got.isEmpty());
    }

    private static List<Integer> lost(Map<Integer, Integer> rows) {
        return IntStream.range(0, 20).filter(n -> !rows.containsKey(n)).boxed().toList();
    }

    private static List<Integer> twice(Map<Integer, Integer> rows) {
        return rows.entrySet().stream().filter(e -> e.getValue() > 1).map(Map.Entry::getKey).toList();
    }

    private static org.axonframework.messaging.eventhandling.processing.streaming.StreamingEventProcessor processor(ConfigurableApplicationContext app) {
        var found = new ArrayList<org.axonframework.messaging.eventhandling.processing.streaming.StreamingEventProcessor>();
        find(app.getBean(AxonConfiguration.class), found);
        return found.getFirst();
    }

    private static void find(org.axonframework.common.configuration.Configuration c,
                             List<org.axonframework.messaging.eventhandling.processing.streaming.StreamingEventProcessor> found) {
        c.getComponents(org.axonframework.messaging.eventhandling.processing.EventProcessor.class).values().forEach(
                p -> { if (p instanceof org.axonframework.messaging.eventhandling.processing.streaming.StreamingEventProcessor s) found.add(s); });
        c.getModuleConfigurations().forEach(m -> find(m, found));
    }

    private static long reported(ConfigurableApplicationContext app) {
        return processor(app).processingStatus().get(0).getCurrentPosition().orElse(-1);
    }

    static class Steps {

        static final List<String> all = new CopyOnWriteArrayList<>();
        static final Set<String> threads = new ConcurrentSkipListSet<>();
        static volatile int failCommitOf = -1;
        static volatile long position = -1;
        static final Set<Integer> failedOnce = ConcurrentHashMap.newKeySet();

        static void reset() {
            all.clear();
            failedOnce.clear();
            position = -1;
        }

        static int lastHandled() {
            return all.stream().filter(s -> s.endsWith(": handled")).map(s -> Integer.parseInt(s.substring(5, s.indexOf(':')))).reduce((a, b) -> b).orElseThrow();
        }
    }

    /** Writes an audit row per handled tick, like an application would, and records when each step of its batch runs. */
    @Configuration
    static class StepRecorder {

        private static boolean inWorkflowProcessor(EventMessage message, org.axonframework.messaging.core.unitofwork.ProcessingContext context) {
            return message.type().name().equals("tick") && Segment.fromContext(context).isPresent()
                    && Thread.currentThread().getName().contains("[workflowEngine]");
        }

        @Bean
        MessageHandlerInterceptor<EventMessage> stepInterceptor(JdbcTemplate jdbc) {
            return (message, context, chain) -> {
                if (!inWorkflowProcessor(message, context)) return chain.proceed(message, context);
                Steps.threads.add(Thread.currentThread().getName());
                int n = Integer.parseInt(message.metadata().get("n"));
                String tick = "tick " + n + ": ";
                Steps.all.add(tick + "handled");
                org.axonframework.messaging.eventhandling.processing.streaming.token.TrackingToken.fromContext(context)
                        .ifPresent(t -> Steps.position = t.position().orElse(-1));
                jdbc.update("insert into audit values (?)", n);
                if (n == Steps.failCommitOf && Steps.failedOnce.add(n)) {
                    jdbc.execute("create table once (x int unique deferrable initially deferred)");
                    jdbc.update("insert into once values (1), (1)");
                }
                org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
                        new org.springframework.transaction.support.TransactionSynchronization() {
                            @Override
                            public void afterCompletion(int status) {
                                Steps.all.add(tick + (status == STATUS_COMMITTED ? "transaction committed" : "transaction rolled back"));
                            }
                        });
                context.runOnPrepareCommit(c -> Steps.all.add(tick + "PREPARE_COMMIT"));
                context.runOnAfterCommit(c -> Steps.all.add(tick + "runOnAfterCommit callback"));
                context.onError((c, phase, e) -> Steps.all.add(tick + "onError callback"));
                context.whenComplete(c -> Steps.all.add(tick + "whenComplete callback"));
                return chain.proceed(message, context);
            };
        }

        @Bean
        ConfigurationEnhancer stepMonitor() {
            return registry -> registry.registerDecorator(
                    MessageMonitorRegistry.class, 0,
                    (config, name, delegate) -> delegate.registerEventMonitor((c, type, component) -> message -> {
                        boolean counts = PROCESSOR.equals(component) && message.type().name().equals("tick");
                        return new MessageMonitor.MonitorCallback() {
                            @Override
                            public void reportSuccess() {
                                if (counts) Steps.all.add("tick " + message.metadata().get("n") + ": metrics: success");
                            }

                            @Override
                            public void reportFailure(Throwable cause) {
                                if (counts) Steps.all.add("tick " + message.metadata().get("n") + ": metrics: failure");
                            }

                            @Override
                            public void reportIgnored() {
                            }
                        };
                    }));
        }
    }

    // ---------------------------------------------------------------- wiring

    private static ConfigurableApplicationContext start(boolean jdbc, boolean postgresEvents, List<Class<?>> extra,
                                                        String... properties) {
        return start("s" + schemas.incrementAndGet(), jdbc, postgresEvents, extra, properties);
    }

    private static ConfigurableApplicationContext start(String schema, boolean jdbc, boolean postgresEvents,
                                                        List<Class<?>> extra, String... properties) {
        try (var c = DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())) {
            c.createStatement().execute("create schema if not exists " + schema);
            c.setSchema(schema);
            c.createStatement().execute("create table if not exists audit (tick int)");
            if (jdbc) PostgresTokenTableFactory.INSTANCE.createTable(c, new TokenSchema()).executeUpdate();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
        List<Class<?>> sources = new ArrayList<>(List.of(App.class));
        if (!postgresEvents) sources.add(InMemoryEvents.class);
        sources.addAll(extra);
        List<String> all = new ArrayList<>(List.of(
                "axon.axonserver.enabled=false", "axon.postgresql.enabled=" + postgresEvents,
                "axon.springcloud.enabled=false", "axon.multitenancy.enabled=false",
                "axon.workflow.initial-segment-count=" + SEGMENTS, "axon.workflow.task-queue-capacity=" + CAPACITY,
                "spring.datasource.url=" + postgres.getJdbcUrl() + (postgres.getJdbcUrl().contains("?") ? "&" : "?") + "currentSchema=" + schema,
                "spring.datasource.username=" + postgres.getUsername(),
                "spring.datasource.password=" + postgres.getPassword(), "spring.jpa.hibernate.ddl-auto=update"));
        all.addAll(List.of(properties));
        var app = new SpringApplicationBuilder(sources.toArray(Class[]::new))
                .web(WebApplicationType.NONE)
                .run(all.stream().map(p -> "--" + p).toArray(String[]::new));
        waitFor(20, () -> tokens(app).size() == SEGMENTS);
        sleep(500);
        return app;
    }

    private static String[] with(String[] properties, String more) {
        return Stream.concat(Stream.of(properties), Stream.of(more)).toArray(String[]::new);
    }

    @Configuration
    @EnableAutoConfiguration
    static class App {

        @Bean
        BusyWorkflow busyWorkflow() {
            return new BusyWorkflow();
        }
    }

    @Configuration
    static class InMemoryEvents {

        @Bean
        EventStorageEngine eventStorageEngine() {
            return new InMemoryEventStorageEngine();
        }
    }

    /** What an application does that keeps an audit trail of handled events in its own table. */
    @Configuration
    static class Audit {

        @Bean
        MessageHandlerInterceptor<EventMessage> auditInterceptor(JdbcTemplate jdbc) {
            return (message, context, chain) -> {
                if (message.type().name().equals("tick") && Segment.fromContext(context).isPresent()
                        && Thread.currentThread().getName().contains("orkflow")) {
                    jdbc.update("insert into audit values (?)", Integer.parseInt(message.metadata().get("n")));
                }
                return chain.proceed(message, context);
            };
        }
    }

    @Configuration
    static class Routing {

        @Bean
        static BeanPostProcessor routing() {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String name) {
                    if (!(bean instanceof HikariDataSource hikari)) return bean;
                    var routing = new AbstractRoutingDataSource() {
                        @Override
                        protected Object determineCurrentLookupKey() {
                            return "only";
                        }
                    };
                    routing.setTargetDataSources(Map.of("only", hikari));
                    routing.afterPropertiesSet();
                    return routing;
                }
            };
        }
    }

    /** What {@code spring.datasource.connection-fetch=lazy} of Spring Boot 4.1 does. */
    @Configuration
    static class LazyProxy {

        @Bean
        static BeanPostProcessor lazy() {
            return new BeanPostProcessor() {
                @Override
                public Object postProcessAfterInitialization(Object bean, String name) {
                    return bean instanceof HikariDataSource hikari ? new LazyConnectionDataSourceProxy(hikari) : bean;
                }
            };
        }
    }

    @Configuration
    static class SameProcessor {

        @Bean
        OrdinaryHandler ordinaryHandler() {
            return new OrdinaryHandler();
        }
    }

    @org.axonframework.messaging.core.annotation.Namespace(PROCESSOR)
    static class OrdinaryHandler {

        static final List<String> threads = new CopyOnWriteArrayList<>();

        @EventHandler(eventName = "tick")
        void on(EventMessage event) {
            threads.add(Thread.currentThread().getName().replaceAll("-\\d+$", ""));
        }
    }

    @Configuration
    static class Observing {

        @Bean
        ConfigurationEnhancer monitors() {
            return registry -> registry.registerDecorator(
                    MessageMonitorRegistry.class, 0,
                    (config, name, delegate) -> delegate.registerEventMonitor((c, type, component) -> Observed.monitor(component))
            );
        }

        @Bean
        SpanFactory spanFactory() {
            return (SpanFactory) Proxy.newProxyInstance(
                    getClass().getClassLoader(), new Class<?>[]{SpanFactory.class},
                    (proxy, method, args) -> {
                        if (args != null && args.length > 0 && args[0] instanceof String operation) Observed.spans.add(operation);
                        return method.invoke(LoggingSpanFactory.INSTANCE, args);
                    });
        }
    }

    static class Observed {

        static final Set<String> spans = new ConcurrentSkipListSet<>();
        static final Set<String> monitored = new ConcurrentSkipListSet<>();
        static final Map<String, List<String>> reports = new ConcurrentHashMap<>();

        static void reset() {
            spans.clear();
            monitored.clear();
            reports.clear();
        }

        static MessageMonitor<EventMessage> monitor(String component) {
            return message -> {
                monitored.add(String.valueOf(component));
                List<String> report = reports.computeIfAbsent(UUID.randomUUID().toString(), k -> new CopyOnWriteArrayList<>());
                boolean counts = PROCESSOR.equals(component) && message.type().name().equals("tick");
                return new MessageMonitor.MonitorCallback() {
                    @Override
                    public void reportSuccess() {
                        if (counts) report.add("success");
                    }

                    @Override
                    public void reportFailure(Throwable cause) {
                        if (counts) report.add("failure");
                    }

                    @Override
                    public void reportIgnored() {
                    }
                };
            };
        }

        static long count(String kind) {
            return reports.values().stream().filter(r -> r.contains(kind)).count();
        }

        static long failures() {
            return count("failure");
        }

        static long both() {
            return reports.values().stream().filter(r -> r.contains("failure") && r.contains("success")).count();
        }
    }

    /** Waits for every tick, but first stays busy in its own code until the probe lets it continue. */
    public static class BusyWorkflow {

        final AtomicInteger busy = new AtomicInteger();
        final Set<Thread> threads = ConcurrentHashMap.newKeySet();
        final CountDownLatch mayContinue = new CountDownLatch(1);
        final Map<String, List<Integer>> completed = new ConcurrentHashMap<>();
        final Set<String> stalled = ConcurrentHashMap.newKeySet();
        volatile int stallEvery = Integer.MAX_VALUE;

        @Workflow(workflowName = "BusyWorkflow", idProperty = "id", startOnEventName = "start")
        public void run(SimpleWorkflowContext context) throws InterruptedException {
            String id = String.valueOf(context.workflowPayload().get("id"));
            int ticks = ((Number) context.workflowPayload().get("ticks")).intValue();
            List<WorkflowStepResult> waits = new ArrayList<>();
            for (int i = 0; i < ticks; i++) {
                String n = String.valueOf(i);
                waits.add(context.waitForEvent("tick" + i, new Tick(n)));
            }
            busy.incrementAndGet();
            threads.add(Thread.currentThread());
            mayContinue.await();
            List<Integer> got = new ArrayList<>();
            for (int i = 0; i < ticks; i++) {
                if (i > 0 && i % stallEvery == 0 && stalled.add(id + i)) Thread.sleep(1200);
                waits.get(i).await();
                got.add(i);
            }
            completed.put(id, got);
        }
    }

    record Tick(String n) implements io.axoniq.framework.workflow.dsl.api.EventCondition {

        @Override
        public java.util.function.BiPredicate<EventMessage, org.axonframework.messaging.core.unitofwork.ProcessingContext> predicate() {
            return (event, context) -> event.type().name().equals("tick") && n.equals(event.metadata().get("n"));
        }

        @Override
        public QualifiedName qualifiedName() {
            return new QualifiedName("tick");
        }
    }

    // ---------------------------------------------------------------- helpers

    private static void collect(org.axonframework.common.configuration.Configuration c, String path, List<String> names) {
        c.getComponents(org.axonframework.messaging.eventhandling.processing.EventProcessor.class)
         .forEach((name, processor) -> names.add(path + ":" + name + "@" + System.identityHashCode(processor)));
        c.getModuleConfigurations().forEach(m -> collect(m, path + "/m", names));
    }

    private static Stream<String> ids(int count) {
        return Segment.splitBalanced(Segment.ROOT_SEGMENT, SEGMENTS - 1).stream().limit(count).map(
                segment -> IntStream.iterate(0, i -> i + 1).mapToObj(i -> "busy-" + i).filter(segment::matches).findFirst().orElseThrow());
    }

    private static EventMessage event(String name, Map<String, Object> payload) {
        return new GenericEventMessage(new MessageType(new QualifiedName(name)), payload);
    }

    private static Stream<EventMessage> ticks(int count) {
        return IntStream.range(0, count).mapToObj(n -> event("tick", Map.of()).andMetadata(Map.of("n", "" + n)));
    }

    private static void publish(ConfigurableApplicationContext app, Stream<EventMessage> events) {
        List<EventMessage> messages = events.toList();
        var configuration = app.getBean(AxonConfiguration.class);
        configuration.getComponent(UnitOfWorkFactory.class).create("publish")
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class).publish(ctx, messages))
                     .orTimeout(10, TimeUnit.SECONDS).join();
    }

    private static WorkflowEngine engine(ConfigurableApplicationContext app) {
        return app.getBean(AxonConfiguration.class).getComponents(WorkflowEngine.class).get("WorkflowEngine[" + PROCESSOR + "]");
    }

    private static long fullQueues(ConfigurableApplicationContext app) {
        return engine(app).workflowExecutions().stream().filter(e -> !e.hasRemainingCapacity()).count();
    }

    /** The lowest number of connections in use over 100 samples, so a short query does not count. */
    private static int connections(ConfigurableApplicationContext app) {
        try {
            var pool = app.getBean(DataSource.class).unwrap(HikariDataSource.class).getHikariPoolMXBean();
            int lowest = Integer.MAX_VALUE;
            for (int i = 0; i < 100; i++) {
                lowest = Math.min(lowest, pool.getActiveConnections());
                sleep(10);
            }
            return lowest;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static <T> T direct(ConfigurableApplicationContext app, Sql<T> sql) {
        try (var c = DriverManager.getConnection(app.getEnvironment().getProperty("spring.datasource.url"),
                                                 postgres.getUsername(), postgres.getPassword())) {
            return sql.run(c);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private interface Sql<T> {

        T run(java.sql.Connection connection) throws Exception;
    }

    private static boolean jpa(ConfigurableApplicationContext app) {
        return app.containsBean("entityManagerFactory");
    }

    private static Map<Integer, Long> tokens(ConfigurableApplicationContext app) {
        return direct(app, c -> {
            Map<Integer, Long> tokens = new TreeMap<>();
            String sql = jpa(app)
                    ? "select segment, convert_from(lo_get(token), 'UTF8') from token_entry where processor_name = '" + PROCESSOR + "'"
                    : "select segment, convert_from(token, 'UTF8') from tokenentry where processorname = '" + PROCESSOR + "'";
            try (var rs = c.createStatement().executeQuery(sql)) {
                while (rs.next()) {
                    var digits = java.util.regex.Pattern.compile("\\d+").matcher(String.valueOf(rs.getString(2)));
                    tokens.put(rs.getInt(1), digits.find() ? Long.parseLong(digits.group()) : -1L);
                }
            }
            return tokens;
        });
    }

    private static int lockedTokens(ConfigurableApplicationContext app) {
        return direct(app, c -> {
            String from = jpa(app) ? "token_entry where processor_name" : "tokenentry where processorname";
            try (var rs = c.createStatement().executeQuery(
                    "select (select count(*) from " + from + " = '" + PROCESSOR + "') - (select count(*) from (select 1 from "
                            + from + " = '" + PROCESSOR + "' for update skip locked) free)")) {
                rs.next();
                return rs.getInt(1);
            }
        });
    }

    private static Map<Integer, Integer> rows(ConfigurableApplicationContext app) {
        return direct(app, c -> {
            Map<Integer, Integer> rows = new TreeMap<>();
            try (var rs = c.createStatement().executeQuery("select tick, count(*) from audit group by tick")) {
                while (rs.next()) rows.put(rs.getInt(1), rs.getInt(2));
            }
            return rows;
        });
    }

    private static boolean waitFor(int seconds, BooleanSupplier condition) {
        long end = System.nanoTime() + seconds * 1_000_000_000L;
        while (System.nanoTime() < end) {
            if (condition.getAsBoolean()) return true;
            sleep(20);
        }
        return false;
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String root(Throwable e) {
        while (e.getCause() != null) e = e.getCause();
        return e.toString().replaceAll("\\s+", " ").substring(0, Math.min(300, e.toString().replaceAll("\\s+", " ").length()));
    }

    private static void probe(String format, Object... args) {
        System.out.println("PROBE " + format.formatted(args));
    }
}

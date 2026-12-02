/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.integrationtests.workflow;

import com.zaxxer.hikari.HikariDataSource;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.configuration.EventSourcingConfigurer;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.TokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStore;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.JdbcTokenStoreConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.jdbc.PostgresTokenTableFactory;
import org.junit.jupiter.api.*;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.*;

/**
 * Review probe for PR 799, not for merge: on a real PostgreSQL event store with a JDBC token store and the default
 * pooled streaming processor settings (default error handler), is an event whose plain event handler throws once
 * handed to the handler again, or skipped? No workflow engine is involved.
 *
 * @author Mateusz Nowak
 */
class PlainHandlerTransientFailureReviewProbeTest {

    private static EmbeddedPostgres postgres;

    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicInteger handled = new AtomicInteger();
    private AxonConfiguration configuration;
    private HikariDataSource pool;

    @BeforeAll
    static void startPostgres() throws Exception {
        postgres = EmbeddedPostgres.builder().start();
    }

    @AfterAll
    static void stopPostgres() throws Exception {
        postgres.close();
    }

    @AfterEach
    void tearDown() {
        if (configuration != null) {
            configuration.shutdown();
        }
        if (pool != null) {
            pool.close();
        }
    }

    @RepeatedTest(3)
    void anEventWhoseHandlerFailsOnceIsHandledAgain(RepetitionInfo repetition) {
        // given: a pooled streaming processor with defaults, a handler that throws on its first attempt
        start("plain" + repetition.getCurrentRepetition());

        // when
        publish(Map.of("orderId", "order-1"));
        LockSupport.parkNanos(Duration.ofSeconds(15).toNanos());

        // then
        System.out.println("PROBE-PLAIN attempts=" + attempts.get() + " handledSuccessfully=" + handled.get());
        assertThat(handled.get()).as("the event is handled after its failed attempt (attempts %s)", attempts.get())
                                 .isEqualTo(1);
    }

    private void start(String database) {
        try (var connection = postgres.getPostgresDatabase().getConnection();
             var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + database);
        } catch (SQLException e) {
            throw new IllegalStateException(e);
        }
        pool = new HikariDataSource();
        pool.setJdbcUrl(postgres.getJdbcUrl("postgres", database));
        DataSource dataSource = pool;
        var handler = new PaidHandler();
        configuration = EventSourcingConfigurer.create()
                .componentRegistry(registry -> registry
                        .registerComponent(DataSource.class, c -> dataSource)
                        .registerComponent(TokenStore.class, c -> {
                            var tokenStore = new JdbcTokenStore(new JdbcTransactionalExecutorProvider(dataSource),
                                                                new org.axonframework.conversion.jackson.JacksonConverter(),
                                                                JdbcTokenStoreConfiguration.DEFAULT);
                            tokenStore.createSchema(PostgresTokenTableFactory.INSTANCE);
                            return tokenStore;
                        })
                        .registerComponent(
                                org.axonframework.messaging.core.unitofwork.transaction.TransactionManager.class,
                                c -> new JdbcTransactionManagerForProbe(dataSource)))
                .messaging(messaging -> messaging.eventProcessing(processing -> processing.pooledStreaming(
                        pooled -> pooled.defaultProcessor("plain", component -> component.autodetected(
                                "paid-handler", c -> handler))
                )))
                .start();
    }

    private void publish(Map<String, Object> payload) {
        EventMessage event = new GenericEventMessage(new MessageType("paid"), payload);
        configuration.getComponent(UnitOfWorkFactory.class)
                     .create("publish")
                     .executeWithResult(ctx -> configuration.getComponent(EventStore.class)
                                                            .publish(ctx, event)
                                                            .thenApply(ignored -> event))
                     .orTimeout(10, TimeUnit.SECONDS)
                     .join();
    }

    /**
     * Throws on the first attempt, like a handler whose database read times out once.
     */
    private class PaidHandler {

        @EventHandler(eventName = "paid")
        void on(Map<String, Object> payload) {
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("transient failure on the first attempt");
            }
            handled.incrementAndGet();
        }
    }
}

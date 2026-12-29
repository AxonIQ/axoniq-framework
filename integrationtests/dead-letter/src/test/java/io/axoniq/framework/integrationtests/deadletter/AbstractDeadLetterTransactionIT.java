/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.deadletter;

import jakarta.persistence.Entity;
import jakarta.persistence.EntityManager;
import jakarta.persistence.Id;
import jakarta.persistence.PersistenceContext;
import org.axonframework.eventsourcing.eventstore.EventStorageEngine;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.messaging.core.annotation.Namespace;
import org.axonframework.messaging.core.annotation.SequencingPolicy;
import org.axonframework.messaging.core.sequencing.PropertySequencingPolicy;
import org.axonframework.messaging.eventhandling.annotation.EventHandler;
import org.axonframework.messaging.eventhandling.gateway.EventGateway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringBootConfiguration;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.jmx.JmxAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Transactional;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Validates that an event whose handler breaks the transaction of its batch ends up in the dead-letter queue, instead
 * of stopping its segment. The handlers, the dead-letter queue, and the token store share that transaction. PostgreSQL
 * refuses every statement after a failed one, so the dead letter cannot be stored in it.
 *
 * @author Stefan Mirkovic
 */
@Testcontainers
@DirtiesContext
@SpringBootTest(properties = {
        "axon.axonserver.enabled=false",
        "axon.postgresql.enabled=false",
        "axon.eventhandling.processors.projection.dlq.enabled=true",
        "axon.eventhandling.processors.projection.initial-segment-count=1",
        "axon.eventhandling.processors.projection.batch-size=10",
        "spring.jpa.hibernate.ddl-auto=create",
        "spring.main.banner-mode=off"
})
abstract class AbstractDeadLetterTransactionIT {

    private static final Duration TIMEOUT = Duration.ofSeconds(60);

    @Container
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:17-alpine");

    @DynamicPropertySource
    static void dataSource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
    }

    @Autowired
    private EventGateway eventGateway;
    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Nested
    @TestInstance(TestInstance.Lifecycle.PER_CLASS)
    class EventThatBreaksTheTransaction {

        @ParameterizedTest
        @MethodSource("outcomesThatBreakTheTransaction")
        void isDeadLetteredWithoutStoppingItsSegment(Outcome outcome) {
            // given
            Recorded before = recorded(Outcome.SUCCESS);
            Recorded broken = recorded(outcome);
            Recorded after = recorded(Outcome.SUCCESS);

            // when
            eventGateway.publish(List.of(before, broken, after)).join();

            // then
            await().atMost(TIMEOUT).until(() -> isProjected(after));
            assertThat(isProjected(before)).isTrue();
            assertThat(isProjected(broken)).isFalse();
            assertThat(deadLettersOf(broken)).isEqualTo(1);
            assertThat(deadLettersOf(before)).isZero();
            assertThat(deadLettersOf(after)).isZero();
        }

        Stream<Outcome> outcomesThatBreakTheTransaction() {
            return brokenOutcomes();
        }

        @Test
        void isFoundAmongSeveralInOneBatch() {
            // given
            Recorded first = recorded(Outcome.REFUSED);
            Recorded second = recorded(Outcome.REFUSED_AND_HIDDEN);
            Recorded after = recorded(Outcome.SUCCESS);

            // when
            eventGateway.publish(List.of(first, second, after)).join();

            // then
            await().atMost(TIMEOUT).until(() -> isProjected(after));
            assertThat(deadLettersOf(first)).isEqualTo(1);
            assertThat(deadLettersOf(second)).isEqualTo(1);
            assertThat(deadLettersOf(after)).isZero();
        }

        @Test
        void isNotDeadLetteredWhenItSucceedsOnTheRetry() {
            // given
            Recorded recovering = recorded(Outcome.REFUSED_ONCE);

            // when
            eventGateway.publish(List.of(recovering)).join();

            // then
            await().atMost(TIMEOUT).until(() -> isProjected(recovering));
            assertThat(deadLettersOf(recovering)).isZero();
        }
    }

    /**
     * Returns what the events of this test do to the transaction of their batch.
     *
     * @return the outcomes the dead-letter queue under test must protect its segment against
     */
    protected abstract Stream<Outcome> brokenOutcomes();

    /**
     * Counts the dead letters of the given sequence.
     *
     * @param sequenceIdentifier the identifier of the sequence
     * @return the number of dead letters stored for the given {@code sequenceIdentifier}
     */
    protected abstract long deadLettersOf(String sequenceIdentifier);

    private static Recorded recorded(Outcome outcome) {
        return new Recorded(UUID.randomUUID().toString(), outcome);
    }

    private boolean isProjected(Recorded event) {
        return count("select count(*) from projection_row where id = ?", event.projectionId()) == 1;
    }

    private long deadLettersOf(Recorded event) {
        return deadLettersOf(event.projectionId());
    }

    /**
     * Counts the rows found by the given {@code query}.
     *
     * @param query the query, with one parameter for the {@code id}
     * @param id    the value of the parameter
     * @return the number of rows
     */
    protected long count(String query, String id) {
        Long count = jdbcTemplate.queryForObject(query, Long.class, id);
        return count == null ? 0 : count;
    }

    /**
     * What handling an event does to the transaction of its batch.
     */
    enum Outcome {
        SUCCESS,
        /** The database refuses a statement, and the handler fails with its error. */
        REFUSED,
        /** Like {@link #REFUSED}, but the statement is only sent once the persistence context is flushed. */
        REFUSED_WHEN_FLUSHED,
        /** Like {@link #REFUSED}, but the handler hides the error. */
        REFUSED_AND_HIDDEN,
        /** The database refuses a statement on the first attempt only. */
        REFUSED_ONCE,
        /** No statement fails, but an exception passes a transactional proxy, which marks the transaction. */
        ROLLBACK_ONLY
    }

    record Recorded(String projectionId, Outcome outcome) {

    }

    @Entity(name = "ProjectionRow")
    static class ProjectionRow {

        @Id
        private String id;
        private String text;

        protected ProjectionRow() {
            // required by JPA
        }

        ProjectionRow(String id, String text) {
            this.id = id;
            this.text = text;
        }
    }

    @Namespace("projection")
    @SequencingPolicy(type = PropertySequencingPolicy.class, parameters = "projectionId")
    static class Projection {

        /** PostgreSQL refuses this character in every text column. */
        private static final String REFUSED_TEXT = "refused\u0000text";

        private final Set<String> attempted = ConcurrentHashMap.newKeySet();
        private final TransactionalService transactionalService;

        @PersistenceContext
        private EntityManager entityManager;

        Projection(TransactionalService transactionalService) {
            this.transactionalService = transactionalService;
        }

        @EventHandler
        void on(Recorded event) {
            String id = event.projectionId();
            boolean firstAttempt = attempted.add(id);
            switch (event.outcome()) {
                case SUCCESS -> entityManager.persist(new ProjectionRow(id, "text"));
                case REFUSED -> persistAndFlush(id, REFUSED_TEXT);
                case REFUSED_WHEN_FLUSHED -> entityManager.persist(new ProjectionRow(id, REFUSED_TEXT));
                case REFUSED_AND_HIDDEN -> {
                    try {
                        entityManager.createNativeQuery("select * from no_such_table").getResultList();
                    } catch (RuntimeException e) {
                        // hidden on purpose
                    }
                }
                case REFUSED_ONCE -> persistAndFlush(id, firstAttempt ? REFUSED_TEXT : "text");
                case ROLLBACK_ONLY -> transactionalService.fail();
            }
        }

        private void persistAndFlush(String id, String text) {
            entityManager.persist(new ProjectionRow(id, text));
            entityManager.flush();
        }
    }

    static class TransactionalService {

        @Transactional
        public void fail() {
            throw new IllegalStateException("The event cannot be projected.");
        }
    }

    /**
     * The application under test, without a choice for a dead-letter queue.
     */
    @SpringBootConfiguration
    @EnableAutoConfiguration(exclude = JmxAutoConfiguration.class)
    static class Application {

        @Bean
        EventStorageEngine eventStorageEngine() {
            return new InMemoryEventStorageEngine();
        }

        @Bean
        TransactionalService transactionalService() {
            return new TransactionalService();
        }

        @Bean
        Projection projection(TransactionalService transactionalService) {
            return new Projection(transactionalService);
        }
    }
}

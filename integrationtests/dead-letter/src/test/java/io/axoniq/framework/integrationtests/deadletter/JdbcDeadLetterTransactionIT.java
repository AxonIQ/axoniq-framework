/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.deadletter;

import io.axoniq.framework.messaging.eventhandling.deadletter.SequencedDeadLetterQueueFactory;
import io.axoniq.framework.messaging.eventhandling.deadletter.jdbc.GenericDeadLetterTableFactory;
import io.axoniq.framework.messaging.eventhandling.deadletter.jdbc.JdbcSequencedDeadLetterQueue;
import org.axonframework.conversion.Converter;
import org.axonframework.messaging.core.unitofwork.transaction.jdbc.JdbcTransactionalExecutorProvider;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import javax.sql.DataSource;

/**
 * Runs the {@link AbstractDeadLetterTransactionIT} with the {@link JdbcSequencedDeadLetterQueue}. This queue does not
 * know the persistence context of the projection, so changes that are only flushed during the commit are left out.
 *
 * @author Stefan Mirkovic
 */
@Import(JdbcDeadLetterTransactionIT.JdbcQueueConfiguration.class)
class JdbcDeadLetterTransactionIT extends AbstractDeadLetterTransactionIT {

    @Override
    protected Stream<Outcome> brokenOutcomes() {
        return Stream.of(Outcome.REFUSED, Outcome.REFUSED_AND_HIDDEN, Outcome.ROLLBACK_ONLY);
    }

    @Override
    protected long deadLettersOf(String sequenceIdentifier) {
        return count("select count(*) from DeadLetterEntry where sequenceIdentifier = ?", sequenceIdentifier);
    }

    @TestConfiguration
    static class JdbcQueueConfiguration {

        @Bean
        SequencedDeadLetterQueueFactory jdbcDeadLetterQueueFactory(DataSource dataSource,
                                                                   EventConverter eventConverter,
                                                                   Converter converter) {
            return (processingGroup, configuration) -> {
                JdbcSequencedDeadLetterQueue<EventMessage> queue =
                        JdbcSequencedDeadLetterQueue.<EventMessage>builder()
                                                    .processingGroup(processingGroup)
                                                    .transactionalExecutorProvider(
                                                            new JdbcTransactionalExecutorProvider(dataSource)
                                                    )
                                                    .eventConverter(eventConverter)
                                                    .genericConverter(converter)
                                                    .build();
                queue.createSchema(new PostgresTableFactory(), null).orTimeout(30, TimeUnit.SECONDS).join();
                return queue;
            };
        }
    }

    private static class PostgresTableFactory extends GenericDeadLetterTableFactory {

        @Override
        protected String serializedDataType() {
            return "BYTEA";
        }
    }
}

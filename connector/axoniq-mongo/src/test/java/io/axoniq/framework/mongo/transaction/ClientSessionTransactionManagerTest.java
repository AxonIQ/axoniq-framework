/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.mongo.transaction;

import com.mongodb.client.ClientSession;
import io.axoniq.framework.mongo.util.MongoMocks;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.junit.jupiter.api.*;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.mockito.Mockito.*;

/**
 * Test class validating the {@link ClientSessionTransactionManager} without a MongoDB instance, by supplying mocked
 * {@link ClientSession ClientSessions}.
 *
 * @author Steven van Beelen
 */
class ClientSessionTransactionManagerTest {

    private final AtomicInteger startedSessions = new AtomicInteger();

    private ClientSession session;
    private MongoTransactionalExecutorProvider provider;
    private UnitOfWorkFactory unitOfWorkFactory;

    @BeforeEach
    void setUp() {
        session = mock(ClientSession.class);
        ClientSessionTransactionManager testSubject = new ClientSessionTransactionManager(() -> {
            startedSessions.incrementAndGet();
            return session;
        });
        provider = new MongoTransactionalExecutorProvider(MongoMocks.client());
        unitOfWorkFactory = new TransactionalUnitOfWorkFactory(
                testSubject, new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
        );
    }

    private CompletableFuture<Void> use(ProcessingContext context) {
        return provider.getTransactionalExecutor(context).accept(s -> {
        });
    }

    private static Throwable failureOf(AtomicReference<CompletableFuture<Void>> late) {
        assertThat(late.get()).as("the executor was used").isNotNull();
        return catchThrowable(() -> late.get().get(30, TimeUnit.SECONDS));
    }

    @Nested
    class WhenTheExecutorIsUsedBeforeTheCommit {

        @Test
        void startsOneTransactionAndCommitsItAfterwards() throws Exception {
            // given / when
            unitOfWorkFactory.create().executeWithResult(context -> use(context).thenCompose(v -> use(context)))
                             .get(30, TimeUnit.SECONDS);

            // then
            assertThat(startedSessions).hasValue(1);
            verify(session).startTransaction();
            verify(session).commitTransaction();
            verify(session).close();
        }

        @Test
        void neverStartsASessionWhenTheExecutorIsNotUsed() throws Exception {
            // given / when
            unitOfWorkFactory.create().executeWithResult(context -> CompletableFuture.completedFuture(null))
                             .get(30, TimeUnit.SECONDS);

            // then
            assertThat(startedSessions).hasValue(0);
        }
    }

    @Nested
    class WhenTheExecutorIsFirstUsedAfterTheCommit {

        @Test
        void usageInAnAfterCommitHandlerIsRejected() throws Exception {
            // given
            AtomicReference<CompletableFuture<Void>> late = new AtomicReference<>();

            // when
            unitOfWorkFactory.create().executeWithResult(context -> {
                context.runOnAfterCommit(c -> late.set(use(c)));
                return CompletableFuture.completedFuture(null);
            }).get(30, TimeUnit.SECONDS);

            // then
            assertThat(failureOf(late)).hasRootCauseInstanceOf(IllegalStateException.class);
            assertThat(startedSessions).hasValue(0);
        }

        @Test
        void usageInACommitHandlerRegisteredByTheHandlerIsRejected() throws Exception {
            // given
            AtomicReference<CompletableFuture<Void>> late = new AtomicReference<>();

            // when
            unitOfWorkFactory.create().executeWithResult(context -> {
                context.runOnCommit(c -> late.set(use(c)));
                return CompletableFuture.completedFuture(null);
            }).get(30, TimeUnit.SECONDS);

            // then
            assertThat(failureOf(late)).hasRootCauseInstanceOf(IllegalStateException.class);
            assertThat(startedSessions).hasValue(0);
        }
    }

    @Nested
    class WhenTheExecutorIsFirstUsedAfterTheRollback {

        @Test
        void usageInAnErrorHandlerIsRejected() {
            // given
            AtomicReference<CompletableFuture<Void>> late = new AtomicReference<>();

            // when
            assertThatThrownBy(() -> unitOfWorkFactory.create().executeWithResult(context -> {
                context.onError((c, phase, error) -> late.set(use(c)));
                return CompletableFuture.failedFuture(new IllegalArgumentException("handler failed"));
            }).get(30, TimeUnit.SECONDS)).hasRootCauseInstanceOf(IllegalArgumentException.class);

            // then
            assertThat(failureOf(late)).hasRootCauseInstanceOf(IllegalStateException.class);
            assertThat(startedSessions).hasValue(0);
        }

        @Test
        void rollsBackATransactionThatWasStartedBeforeTheFailure() {
            // given
            when(session.hasActiveTransaction()).thenReturn(true);

            // when
            assertThatThrownBy(() -> unitOfWorkFactory.create().executeWithResult(
                    context -> use(context).thenCompose(
                            v -> CompletableFuture.failedFuture(new IllegalArgumentException("handler failed"))
                    )
            ).get(30, TimeUnit.SECONDS)).hasRootCauseInstanceOf(IllegalArgumentException.class);

            // then
            verify(session).abortTransaction();
            verify(session, never()).commitTransaction();
            verify(session).close();
        }
    }
}

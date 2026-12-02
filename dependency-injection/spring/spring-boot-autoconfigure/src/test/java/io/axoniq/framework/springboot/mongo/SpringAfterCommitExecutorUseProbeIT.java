/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.springboot.mongo;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import io.axoniq.framework.mongo.transaction.MongoTransactionalExecutorProvider;
import io.axoniq.framework.springboot.autoconfig.MongoAutoConfiguration;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.TransactionalUnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.core.unitofwork.transaction.TransactionManager;
import org.bson.Document;
import org.junit.jupiter.api.*;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.mongodb.MongoDBContainer;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Probe for the PR 823 review: the executor bound by the {@link SpringMongoTransactionManager}, wired by the
 * {@link MongoAutoConfiguration}, is first used after the commit phase.
 *
 * @author Mateusz Nowak
 */
@Testcontainers
class SpringAfterCommitExecutorUseProbeIT {

    private static final String MONGO_IMAGE = System.getProperty("axoniq.mongo.image", "mongo:7.0");
    private static final String DATABASE = "probe";

    @Container
    private static final MongoDBContainer MONGO = new MongoDBContainer(MONGO_IMAGE).withReplicaSet();

    private ApplicationContextRunner contextRunner;
    private MongoClient independentClient;

    @BeforeEach
    void setUp() {
        independentClient = MongoClients.create(MONGO.getReplicaSetUrl(DATABASE));
        independentClient.getDatabase(DATABASE).getCollection("documents").drop();
        independentClient.getDatabase(DATABASE).createCollection("documents");
        contextRunner = new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(MongoAutoConfiguration.class))
                .withPropertyValues("axon.axonserver.enabled=false")
                .withBean(MongoDatabaseFactory.class,
                          () -> new SimpleMongoClientDatabaseFactory(MONGO.getReplicaSetUrl(DATABASE)));
    }

    @AfterEach
    void tearDown() {
        independentClient.close();
    }

    private MongoCollection<Document> documents() {
        return independentClient.getDatabase(DATABASE).getCollection("documents");
    }

    @Test
    void firstUseInRunOnAfterCommitFailsTheExecutorFutureAndLeavesTheUnitOfWorkSucceeded() {
        contextRunner.run(context -> {
            // given
            MongoTransactionalExecutorProvider provider = context.getBean(MongoTransactionalExecutorProvider.class);
            UnitOfWorkFactory unitOfWorkFactory = new TransactionalUnitOfWorkFactory(
                    context.getBean(TransactionManager.class),
                    new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
            );
            CompletableFuture<Throwable> executorOutcome = new CompletableFuture<>();

            // when
            AtomicReference<Throwable> unitOfWorkFailure = new AtomicReference<>();
            unitOfWorkFactory.create().executeWithResult(c -> {
                c.runOnAfterCommit(ac -> provider.getTransactionalExecutor(ac)
                                                 .accept(s -> documents().insertOne(s, new Document("_id", "x")))
                                                 .whenComplete((r, e) -> executorOutcome.complete(e)));
                return CompletableFuture.completedFuture(null);
            }).whenComplete((r, e) -> unitOfWorkFailure.set(e)).exceptionally(e -> null).get(30, TimeUnit.SECONDS);
            Throwable executorFailure = executorOutcome.get(30, TimeUnit.SECONDS);

            // then
            long count = documents().countDocuments();
            System.out.println("PROBE spring runOnAfterCommit: transaction manager = "
                                       + context.getBean(TransactionManager.class).getClass().getSimpleName()
                                       + ", executor future failure = " + executorFailure
                                       + ", unit of work failure = " + unitOfWorkFailure.get()
                                       + ", documents = " + count);
            assertThat(executorFailure).isInstanceOf(IllegalStateException.class);
            assertThat(unitOfWorkFailure.get()).isNull();
            assertThat(count).isZero();
        });
    }

    @Test
    void firstUseInOnAfterCommitReturningTheFutureFailsTheUnitOfWork() {
        contextRunner.run(context -> {
            // given
            MongoTransactionalExecutorProvider provider = context.getBean(MongoTransactionalExecutorProvider.class);
            UnitOfWorkFactory unitOfWorkFactory = new TransactionalUnitOfWorkFactory(
                    context.getBean(TransactionManager.class),
                    new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE)
            );

            // when
            AtomicReference<Throwable> unitOfWorkFailure = new AtomicReference<>();
            unitOfWorkFactory.create().executeWithResult(c -> {
                c.onAfterCommit(ac -> provider.getTransactionalExecutor(ac)
                                              .accept(s -> documents().insertOne(s, new Document("_id", "x"))));
                return CompletableFuture.completedFuture(null);
            }).whenComplete((r, e) -> unitOfWorkFailure.set(e)).exceptionally(e -> null).get(30, TimeUnit.SECONDS);

            // then
            long count = documents().countDocuments();
            System.out.println("PROBE spring onAfterCommit returning the future: unit of work failure = "
                                       + unitOfWorkFailure.get() + ", documents = " + count);
            assertThat(unitOfWorkFailure.get()).hasRootCauseInstanceOf(IllegalStateException.class);
            assertThat(count).isZero();
        });
    }
}

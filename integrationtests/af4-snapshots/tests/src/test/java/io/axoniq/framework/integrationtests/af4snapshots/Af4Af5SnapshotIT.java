/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.af4snapshots;

import io.axoniq.framework.integrationtests.af4snapshots.events.MoneyDeposited;
import com.thoughtworks.xstream.XStream;
import io.axoniq.framework.axonserver.connector.api.AxonServerConfiguration;
import io.axoniq.framework.messaging.transformation.snapshots.SnapshotTransformation;
import io.axoniq.framework.messaging.transformation.snapshots.SnapshotTransformerChain;
import io.axoniq.framework.testcontainer.AxonServerContainer;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.conversion.xstream.XStreamConverter;
import org.axonframework.eventsourcing.configuration.EventSourcedEntityModule;
import org.axonframework.eventsourcing.configuration.EventSourcingConfigurer;
import org.axonframework.eventsourcing.eventstore.EventStore;
import org.axonframework.eventsourcing.eventstore.TagResolver;
import org.axonframework.eventsourcing.snapshot.api.SnapshotQuery;
import org.axonframework.eventsourcing.snapshot.api.SnapshotMatch;
import org.axonframework.eventsourcing.snapshot.api.SnapshotPolicy;
import org.axonframework.eventsourcing.snapshot.store.SnapshotStore;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventstreaming.EventCriteria;
import org.axonframework.messaging.eventstreaming.Tag;
import org.axonframework.modelling.StateManager;
import org.junit.jupiter.api.*;
import org.testcontainers.utility.DockerImageName;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiFunction;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Proves that an Axon Framework 5 application can start from the snapshots an Axon Framework 4 application took of the
 * same aggregates on an Axon Server DCB context, instead of replaying every event, while both keep running against
 * those aggregates side by side:
 * <ul>
 *     <li>Axon Framework 4 keeps taking, and starting from, its own snapshots, which Axon Server stores under the
 *     aggregate identifier.</li>
 *     <li>Axon Framework 5 finds such a snapshot through the aggregate-based entry of its snapshot transformation
 *     chain, transforms it into its own entity type, and from then on takes and uses snapshots of its own.</li>
 *     <li>Each side sees the events the other appends, and neither picks up the other's snapshots by mistake.</li>
 * </ul>
 * Axon Server runs in a container, from a version that serves the aggregate-based snapshot lookup. The Axon Framework 4
 * application runs as a process of its own, as both frameworks use the same package names and cannot share a class
 * path.
 *
 * @author John Hendrikx
 */
class Af4Af5SnapshotIT {

    /*
     * The package of the Axon Framework 4 aggregates, whose class names are the payload types of their snapshots.
     */
    private static final String AF4_PACKAGE = "io.axoniq.framework.integrationtests.af4snapshots.af4.";
    private static final Converter JSON = new JacksonConverter();
    private static final AxonServerContainer AXON_SERVER =
            new AxonServerContainer(DockerImageName.parse("axoniq/axonserver:2026.1.9"))
                    .withDevMode(true)
                    .withDcbContext(true);

    private static Af4Process af4;
    private static AxonConfiguration af5;

    private static final AtomicInteger EVOLVED = new AtomicInteger();

    @BeforeAll
    static void start() throws IOException {
        AXON_SERVER.start();
        af4 = Af4Process.start(AXON_SERVER.getAxonServerAddress());
        af5 = configureAf5();
    }

    @AfterAll
    static void stop() {
        if (af5 != null) {
            af5.shutdown();
        }

        if (af4 != null) {
            af4.close();
        }

        AXON_SERVER.stop();
    }

    @Test
    void shouldStartFromAnAf4SnapshotWithoutRevisionAndThenContinueWithItsOwn() {
        String id = "bank-1";

        // given Axon Framework 4 events and a snapshot covering the first five of them, which Axon Framework 4
        // itself starts from
        af4.send("open bank " + id);
        depositWithAf4("bank", id, 10, 4);
        snapshotWithAf4("bank", id);
        assertThat(af4.send("deposit bank " + id + " 1")).isEqualTo("OK 41 0");
        assertThat(af4.send("deposit bank " + id + " 1")).isEqualTo("OK 42 1");

        // then Axon Server finds the snapshot by the aggregate identifier, reported with its payload type
        SnapshotMatch af4Snapshot = findAggregateBasedSnapshot(Af5BankAccount.class, AF4_PACKAGE + "BankAccount",
                                                               "0.0.0", id);
        assertThat(af4Snapshot).isNotNull();
        assertThat(af4Snapshot.qualifiedName()).isEqualTo(new QualifiedName(AF4_PACKAGE + "BankAccount"));

        // when Axon Framework 5 sources the account for the first time
        AccountState first = load(Af5BankAccount.class, id);

        // then it starts from the transformed snapshot, applying only the two deposits after it
        assertThat(first.balance()).isEqualTo(42);
        assertThat(EVOLVED.get()).isEqualTo(2);
        awaitOwnSnapshot(Af5BankAccount.class, id, 42);

        // when both sides carry on: Axon Framework 5 deposits, and Axon Framework 4, still starting from its own
        // snapshot, picks that deposit up among the three events after it, then takes a newer snapshot
        depositWithAf5("BankAccount", id, 100);
        assertThat(af4.send("deposit bank " + id + " 1")).isEqualTo("OK 143 3");
        snapshotWithAf4("bank", id);
        assertThat(af4.send("deposit bank " + id + " 1")).isEqualTo("OK 144 0");

        // then Axon Framework 5 keeps to its own snapshot: three events after it, rather than one after the newer
        // Axon Framework 4 snapshot
        AccountState second = load(Af5BankAccount.class, id);

        assertThat(second.balance()).isEqualTo(144);
        assertThat(EVOLVED.get()).isEqualTo(3);
        awaitOwnSnapshot(Af5BankAccount.class, id, 144);

        AccountState third = load(Af5BankAccount.class, id);

        assertThat(third.balance()).isEqualTo(144);
        assertThat(EVOLVED.get()).isZero();

        // and Axon Framework 4 still arrives at the same state from its own newer snapshot, never from the
        // snapshots Axon Framework 5 took
        assertThat(af4.send("deposit bank " + id + " 1")).isEqualTo("OK 145 1");
    }

    @Test
    void shouldStartFromAnAf4SnapshotWithADeclaredRevision() {
        String id = "savings-1";

        // given
        af4.send("open savings " + id);
        depositWithAf4("savings", id, 10, 3);
        snapshotWithAf4("savings", id);
        depositWithAf4("savings", id, 1, 1);

        // when
        AccountState account = load(Af5SavingsAccount.class, id);

        // then
        assertThat(account.balance()).isEqualTo(31);
        assertThat(EVOLVED.get()).isEqualTo(1);
    }

    @Test
    void shouldStartFromAnOlderAf4SnapshotBehindANewerOneOfAnUndeclaredRevision() throws IOException {
        String id = "savings-2";

        // given a snapshot of the declared revision 1
        af4.send("open savings " + id);
        depositWithAf4("savings", id, 10, 3);
        snapshotWithAf4("savings", id);

        // and a newer snapshot of revision 3, as after a revision change of the Axon Framework 4 aggregate
        try (Af4Process revision3 = Af4Process.start(AXON_SERVER.getAxonServerAddress(), "3")) {
            assertThat(revision3.send("deposit savings " + id + " 1")).startsWith("OK 31 ");
            assertThat(revision3.send("deposit savings " + id + " 1")).startsWith("OK 32 ");
            snapshotWithAf4(revision3, "savings", id);
        }

        // when
        AccountState account = load(Af5SavingsAccount.class, id);

        // then Axon Server passes over the newer snapshot, and the entity starts from the older one
        assertThat(account.balance()).isEqualTo(32);
        assertThat(EVOLVED.get()).isEqualTo(2);
    }

    @Test
    void shouldSourceInFullFromAnAf4SnapshotWithAnUndeclaredRevision() {
        String id = "loan-1";

        // given a snapshot of revision 2, where only revision 1 is declared
        af4.send("open loan " + id);
        depositWithAf4("loan", id, 10, 3);
        snapshotWithAf4("loan", id);
        depositWithAf4("loan", id, 1, 1);

        // then the snapshot store passes it over
        assertThat(findAggregateBasedSnapshot(Af5LoanAccount.class, AF4_PACKAGE + "LoanAccount", "1", id))
                .isNull();

        // when
        AccountState account = load(Af5LoanAccount.class, id);

        // then the account is sourced in full, and still correctly
        assertThat(account.balance()).isEqualTo(31);
        assertThat(EVOLVED.get()).isEqualTo(5);
    }

    private static AxonConfiguration configureAf5() {
        SnapshotPolicy everyLoad = SnapshotPolicy.afterEvents(0);

        AxonConfiguration configuration = EventSourcingConfigurer.create()
                .componentRegistry(registry -> {
                    registry.registerComponent(
                            AxonServerConfiguration.class,
                            c -> AxonServerConfiguration.builder()
                                                        .componentName("af4-snapshots-it")
                                                        .servers(AXON_SERVER.getAxonServerAddress())
                                                        .context("default")
                                                        .build()
                    );
                    registry.registerComponent(TagResolver.class, c -> Af4Af5SnapshotIT::tags);
                    registry.registerComponent(SnapshotTransformerChain.class, Af4Af5SnapshotIT::chain);
                })
                .registerEntity(entity(Af5BankAccount.class, "BankAccount", Af5BankAccount::new, everyLoad))
                .registerEntity(entity(Af5SavingsAccount.class, "SavingsAccount", Af5SavingsAccount::new, everyLoad))
                .registerEntity(entity(Af5LoanAccount.class, "LoanAccount", Af5LoanAccount::new, everyLoad))
                .build();

        configuration.start();

        return configuration;
    }

    /*
     * The snapshot transformations: each Axon Framework 4 aggregate type, stored with XStream, is transformed into the
     * Axon Framework 5 entity sourcing the same events. The loan account only declares revision 1, while Axon
     * Framework 4 writes revision 2.
     */
    private static SnapshotTransformerChain chain(Configuration config) {
        MessageTypeResolver types = config.getComponent(MessageTypeResolver.class);
        XStream xStream = new XStream();

        xStream.allowTypes(new Class<?>[]{LegacyAccount.class});
        xStream.alias(AF4_PACKAGE + "BankAccount", LegacyAccount.class);
        xStream.alias(AF4_PACKAGE + "SavingsAccount", LegacyAccount.class);
        xStream.alias(AF4_PACKAGE + "LoanAccount", LegacyAccount.class);

        XStreamConverter storedWith = new XStreamConverter(xStream);

        return SnapshotTransformerChain.builder()
                .register(SnapshotTransformation.fromAggregateBased(
                                                        VersionedType.of(AF4_PACKAGE + "BankAccount", "0.0.0"))
                                                .storedBy(storedWith)
                                                .to(types.resolveOrThrow(Af5BankAccount.class))
                                                .transform(LegacyAccount.class,
                                                           l -> new Af5BankAccount(l.id, l.balance)))
                .register(SnapshotTransformation.fromAggregateBased(
                                                        VersionedType.of(AF4_PACKAGE + "SavingsAccount", "1"))
                                                .storedBy(storedWith)
                                                .to(types.resolveOrThrow(Af5SavingsAccount.class))
                                                .transform(LegacyAccount.class,
                                                           l -> new Af5SavingsAccount(l.id, l.balance)))
                .register(SnapshotTransformation.fromAggregateBased(
                                                        VersionedType.of(AF4_PACKAGE + "LoanAccount", "1"))
                                                .storedBy(storedWith)
                                                .to(types.resolveOrThrow(Af5LoanAccount.class))
                                                .transform(LegacyAccount.class,
                                                           l -> new Af5LoanAccount(l.id, l.balance)))
                .build();
    }

    private static <E extends AccountState> EventSourcedEntityModule<String, E> entity(
            Class<E> type, String tagKey, BiFunction<String, Long, E> constructor, SnapshotPolicy policy
    ) {
        return EventSourcedEntityModule.declarative(String.class, type)
                .messagingModel((c, model) -> model.entityEvolver(
                        (E entity, EventMessage event, ProcessingContext context) -> evolve(entity, event, constructor)
                ).build())
                .entityFactory(c -> (id, message, context) -> constructor.apply(id, 0L))
                .criteriaResolver(c -> (id, context) -> EventCriteria.havingTags(Tag.of(tagKey, id)))
                .snapshotPolicy(policy)
                .build();
    }

    private static <E extends AccountState> E evolve(E entity,
                                                     EventMessage event,
                                                     BiFunction<String, Long, E> constructor) {
        EVOLVED.incrementAndGet();

        if (event.type().qualifiedName().fullName().equals(MoneyDeposited.class.getName())) {
            MoneyDeposited deposited = event.payloadAs(MoneyDeposited.class, JSON);

            return constructor.apply(entity.id(), entity.balance() + deposited.amount());
        }

        return entity;
    }

    /*
     * Tags an event Axon Framework 5 publishes the way Axon Server tags those Axon Framework 4 appends, so either side
     * sources the other's events: the aggregate type as key, and AGGREGATE_ID.
     */
    private static Set<Tag> tags(EventMessage event) {
        String aggregateType = event.metadata().get("aggregateType");

        if (aggregateType == null || !(event.payload() instanceof MoneyDeposited deposited)) {
            return Set.of();
        }

        return Set.of(Tag.of(aggregateType, deposited.accountId()), Tag.of("AGGREGATE_ID", deposited.accountId()));
    }

    private <E extends AccountState> E load(Class<E> type, String id) {
        StateManager stateManager = af5.getComponent(StateManager.class);
        UnitOfWorkFactory unitOfWorkFactory = af5.getComponent(UnitOfWorkFactory.class);

        EVOLVED.set(0);

        return unitOfWorkFactory.create()
                                .executeWithResult(context -> stateManager.repository(type, String.class)
                                                                          .load(id, context))
                                .orTimeout(30, TimeUnit.SECONDS)
                                .join()
                                .entity();
    }

    private static void depositWithAf4(String type, String id, long amount, int times) {
        for (int i = 0; i < times; i++) {
            assertThat(af4.send("deposit " + type + " " + id + " " + amount)).startsWith("OK ");
        }
    }

    /*
     * Axon Framework 4 stores a snapshot without waiting for Axon Server to acknowledge it, so wait until Axon Server
     * returns it.
     */
    private static void snapshotWithAf4(String type, String id) {
        snapshotWithAf4(af4, type, id);
    }

    private static void snapshotWithAf4(Af4Process process, String type, String id) {
        String latestBefore = process.send("latest-snapshot " + type + " " + id);

        process.send("snapshot " + type + " " + id);

        await().atMost(Duration.ofSeconds(10))
               .until(() -> !process.send("latest-snapshot " + type + " " + id).equals(latestBefore));
    }

    private static void depositWithAf5(String aggregateType, String id, long amount) {
        GenericEventMessage event = new GenericEventMessage(
                new MessageType(new QualifiedName(MoneyDeposited.class.getName()), "0.0.0"),
                new MoneyDeposited(id, amount),
                Map.of("aggregateType", aggregateType)
        );

        af5.getComponent(EventStore.class).publish(null, List.of(event)).orTimeout(30, TimeUnit.SECONDS).join();
    }

    private static SnapshotMatch findAggregateBasedSnapshot(Class<?> af5Type, String payloadType, String revision,
                                                            String id) {
        VersionedType current = af5.getComponent(MessageTypeResolver.class).resolveOrThrow(af5Type);

        return af5.getComponent(SnapshotStore.class)
                  .load(List.of(new SnapshotQuery(current.qualifiedName(), Set.of(current.version()))),
                        new SnapshotQuery(new QualifiedName(payloadType), Set.of(revision)),
                        id,
                        null)
                  .orTimeout(30, TimeUnit.SECONDS)
                  .join();
    }

    /*
     * Axon Framework 5 stores its snapshots asynchronously after sourcing.
     */
    private static void awaitOwnSnapshot(Class<? extends AccountState> af5Type, String id, long balance) {
        VersionedType current = af5.getComponent(MessageTypeResolver.class).resolveOrThrow(af5Type);
        SnapshotStore store = af5.getComponent(SnapshotStore.class);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            SnapshotMatch match = store.load(
                    List.of(new SnapshotQuery(current.qualifiedName(), Set.of(current.version()))), id, null
            ).orTimeout(5, TimeUnit.SECONDS).join();

            assertThat(match).isNotNull();
            assertThat(JSON.convert(match.snapshot().payload(), af5Type).balance()).isEqualTo(balance);
        });
    }
}

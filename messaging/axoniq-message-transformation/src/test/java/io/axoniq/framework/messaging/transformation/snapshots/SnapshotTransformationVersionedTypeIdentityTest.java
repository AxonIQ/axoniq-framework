/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.snapshots;

import org.axonframework.conversion.Converter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventsourcing.annotation.EventTag;
import org.axonframework.eventsourcing.eventstore.AnnotationBasedTagResolver;
import org.axonframework.eventsourcing.eventstore.GlobalIndexPositions;
import org.axonframework.eventsourcing.eventstore.SnapshotCapableEventStorageEngine;
import org.axonframework.eventsourcing.eventstore.SnapshotEventMessage;
import org.axonframework.eventsourcing.eventstore.SourcingCondition;
import org.axonframework.eventsourcing.eventstore.SourcingStrategy;
import org.axonframework.eventsourcing.eventstore.StorageEngineBackedEventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.eventsourcing.handler.InitializingEntityEvolver;
import org.axonframework.eventsourcing.handler.SnapshottingEntityLifecycleHandler;
import org.axonframework.eventsourcing.snapshot.api.Snapshot;
import org.axonframework.eventsourcing.snapshot.api.SnapshotPolicy;
import org.axonframework.eventsourcing.snapshot.api.SnapshotQuery;
import org.axonframework.eventsourcing.snapshot.inmemory.InMemorySnapshotStore;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkTestUtils;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.axonframework.messaging.eventhandling.SimpleEventBus;
import org.axonframework.messaging.eventstreaming.EventCriteria;
import org.axonframework.messaging.eventstreaming.Tag;
import org.junit.jupiter.api.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.*;

/**
 * Probes of identity matching in the snapshot chain. {@link VersionedType#of(String, String)} returns a record of its
 * own, and {@link MessageType} is another record implementing {@link VersionedType}, so the two are never equal for the
 * same name and version. Each case declares the chain with one of the two classes and checks whether a stored old
 * snapshot is transformed (balance 1007) or the entity is sourced in full (balance 17). Three deposits (5, 5, 7) are
 * published and a snapshot at position 2 reflects the first two.
 *
 * @author Mateusz Nowak
 */
class SnapshotTransformationVersionedTypeIdentityTest {

    record Deposited(@EventTag(key = "account") String id, long amount) {}

    record Account(String id, long balance) {}

    record AccountV1(String id, long cents) {}

    private static final String ACCOUNT_ID = "account-1";
    private static final long TRANSFORMED_BALANCE = 1007;
    private static final long FULL_REPLAY_BALANCE = 17;
    private static final Converter CONVERTER = new JacksonConverter();

    private static VersionedType simple(String version) {
        return VersionedType.of("account", version);
    }

    private static VersionedType messageType(String version) {
        return new MessageType("account", version);
    }

    private final InMemorySnapshotStore snapshotStore = new InMemorySnapshotStore();
    private final StorageEngineBackedEventStore eventStore = new StorageEngineBackedEventStore(
            new SnapshotCapableEventStorageEngine(new InMemoryEventStorageEngine(), snapshotStore),
            new SimpleEventBus(),
            new AnnotationBasedTagResolver()
    );

    @BeforeEach
    void publishEvents() {
        List<EventMessage> messages = new ArrayList<>();
        for (long amount : new long[]{5, 5, 7}) {
            Deposited event = new Deposited(ACCOUNT_ID, amount);
            messages.add(new GenericEventMessage(new MessageType(event.getClass()), event));
        }
        eventStore.publish(null, messages).orTimeout(5, TimeUnit.SECONDS).join();
    }

    @Nested
    class SnapshotTypeReportedByTheEngine {

        @Test
        void shouldReportTheSnapshotTypeAsTheSimpleRecordNotAMessageType() {
            // given a snapshot stored in the in-memory snapshot store
            storeSnapshot(simple("1.0.0"), new AccountV1(ACCOUNT_ID, 100_000));

            // when the snapshot is sourced through the snapshot-capable engine
            VersionedType reported = firstSnapshotType();

            // then
            System.out.println("PROBE snapshotType class=" + reported.getClass().getName()
                                       + " equalsSimple=" + reported.equals(simple("1.0.0"))
                                       + " equalsMessageType=" + reported.equals(messageType("1.0.0")));
            assertThat(reported).isEqualTo(simple("1.0.0"));
            assertThat(reported).isNotEqualTo(messageType("1.0.0"));
        }
    }

    @Nested
    class DeclaredWithVersionedTypeOf {

        @Test
        void shouldTransformWhenEveryIdentityIsVersionedTypeOf() {
            // given
            SnapshotTransformerChain chain = chainOf(mapV1To("2.0.0").from(simple("1.0.0")));
            storeSnapshot(simple("1.0.0"), new AccountV1(ACCOUNT_ID, 100_000));

            // when / then
            assertOutcome("a1 from(of) to(version), entity of", source(chain, simple("2.0.0")));
        }
    }

    @Nested
    class DeclaredWithMessageType {

        @Test
        void shouldTransformWhenFromIsAMessageType() {
            // given
            SnapshotTransformerChain chain = chainOf(mapV1To("2.0.0").from(messageType("1.0.0")));
            storeSnapshot(simple("1.0.0"), new AccountV1(ACCOUNT_ID, 100_000));

            // when / then
            assertOutcome("b1 from(MessageType) to(of)", source(chain, simple("2.0.0")));
        }

        @Test
        void shouldTransformWhenFromIsAMessageTypeAndEntityIsToo() {
            // given
            SnapshotTransformerChain chain = chainOf(mapV1To("2.0.0").from(messageType("1.0.0")));
            storeSnapshot(simple("1.0.0"), new AccountV1(ACCOUNT_ID, 100_000));

            // when / then
            assertOutcome("b2 from(MessageType) to(version), entity MessageType", source(chain, messageType("2.0.0")));
        }

        @Test
        void shouldRenameWhenOnlyTheTargetIsAMessageType() {
            // given an Account stored under 1.0.0, renamed to a MessageType 2.0.0
            SnapshotTransformerChain chain = chainOf(SnapshotTransformation.rename(simple("1.0.0"), messageType("2.0.0")));
            storeSnapshot(simple("1.0.0"), new Account(ACCOUNT_ID, 1000));

            // when / then
            assertOutcome("b3 rename(of, MessageType)", source(chain, simple("2.0.0")));
        }

        @Test
        void shouldRenameWhenSourceAndTargetAreMessageTypes() {
            // given an Account stored under version 1.0.0, renamed to 2.0.0 with the state carried over
            SnapshotTransformerChain chain = chainOf(
                    SnapshotTransformation.rename(messageType("1.0.0"), messageType("2.0.0")));
            storeSnapshot(simple("1.0.0"), new Account(ACCOUNT_ID, 1000));

            // when / then
            assertOutcome("b4 rename(MessageType, MessageType)", source(chain, simple("2.0.0")));
        }

        @Test
        void shouldRenameWhenSourceAndTargetAreVersionedTypeOf() {
            // given
            SnapshotTransformerChain chain = chainOf(SnapshotTransformation.rename(simple("1.0.0"), simple("2.0.0")));
            storeSnapshot(simple("1.0.0"), new Account(ACCOUNT_ID, 1000));

            // when / then
            assertOutcome("b5 rename(of, of)", source(chain, simple("2.0.0")));
        }

        @Test
        void shouldTransformAcrossTwoStepsWhenTheMiddleIdentityIsMixed() {
            // given 1.0.0 -> 2.0.0 declared with of(...), then a rename from a MessageType 2.0.0 to 3.0.0
            SnapshotTransformerChain chain = chainOf(
                    mapV1To("2.0.0").from(simple("1.0.0")),
                    SnapshotTransformation.rename(messageType("2.0.0"), simple("3.0.0"))
            );
            storeSnapshot(simple("1.0.0"), new AccountV1(ACCOUNT_ID, 100_000));

            // when / then
            assertOutcome("b6 two steps, of then rename(MessageType source)", source(chain, simple("3.0.0")));
        }
    }

    @Nested
    class EntityDeclaredWithMessageType {

        @Test
        void shouldTransformWhenOnlyTheEntityTypeIsAMessageType() {
            // given
            SnapshotTransformerChain chain = chainOf(mapV1To("2.0.0").from(simple("1.0.0")));
            storeSnapshot(simple("1.0.0"), new AccountV1(ACCOUNT_ID, 100_000));

            // when / then
            assertOutcome("c1 entity MessageType, chain of", source(chain, messageType("2.0.0")));
        }

        @Test
        void shouldTransformWhenEntityAndChainAreMessageTypes() {
            // given
            SnapshotTransformerChain chain = chainOf(mapV1To("2.0.0").from(messageType("1.0.0")));
            storeSnapshot(simple("1.0.0"), new AccountV1(ACCOUNT_ID, 100_000));

            // when / then
            assertOutcome("c2 entity MessageType, chain MessageType", source(chain, messageType("2.0.0")));
        }
    }

    private static void assertOutcome(String label, Account account) {
        String outcome = account.balance() == TRANSFORMED_BALANCE ? "transformed"
                : account.balance() == FULL_REPLAY_BALANCE ? "full-replay" : "other";
        System.out.println("PROBE " + label + ": balance=" + account.balance() + " -> " + outcome);
        assertThat(account.balance()).isEqualTo(TRANSFORMED_BALANCE);
    }

    private interface Declare {

        SnapshotTransformation from(VersionedType source);
    }

    private static Declare mapV1To(String target) {
        return source -> SnapshotTransformation.from(source)
                                               .to(target)
                                               .transform(AccountV1.class,
                                                          v1 -> new Account(v1.id(), v1.cents() / 100));
    }

    private static SnapshotTransformerChain chainOf(SnapshotTransformation... transformations) {
        SnapshotTransformerChain.Builder builder = SnapshotTransformerChain.builder();
        for (SnapshotTransformation transformation : transformations) {
            builder.register(transformation);
        }
        return builder.build();
    }

    private VersionedType firstSnapshotType() {
        SnapshotCapableEventStorageEngine engine =
                new SnapshotCapableEventStorageEngine(new InMemoryEventStorageEngine(), snapshotStore);
        SourcingStrategy.Snapshot strategy = new SourcingStrategy.Snapshot(
                List.of(new SnapshotQuery(simple("1.0.0").qualifiedName(), Set.of("1.0.0"))), null, ACCOUNT_ID, null);
        SourcingCondition condition = SourcingCondition.conditionFor(
                strategy, EventCriteria.havingTags(Tag.of("account", ACCOUNT_ID)));

        EventMessage first = engine.source(condition, null).first().asCompletableFuture()
                                   .orTimeout(5, TimeUnit.SECONDS).join().message();
        return ((SnapshotEventMessage) first).snapshotType();
    }

    private Account source(SnapshotTransformerChain chain, VersionedType entityType) {
        SnapshotTransformingEventStore store = new SnapshotTransformingEventStore(
                eventStore, chain, new org.axonframework.conversion.DelegatingGeneralConverter(CONVERTER));
        SnapshottingEntityLifecycleHandler<String, Account> handler = new SnapshottingEntityLifecycleHandler<>(
                store,
                (id, context) -> EventCriteria.havingTags(Tag.of("account", id)),
                new AnnotationBasedTagResolver(),
                new InitializingEntityEvolver<>(
                        (id, message, context) -> new Account(id, 0),
                        (entity, event, context) -> event.payload() instanceof Deposited deposited
                                ? new Account(entity.id(), entity.balance() + deposited.amount())
                                : entity
                ),
                SnapshotPolicy.afterEvents(100),
                entityType,
                CONVERTER,
                Account.class,
                snapshotStore
        );
        return UnitOfWorkTestUtils.aUnitOfWork()
                                  .executeWithResult(context -> handler.source(ACCOUNT_ID, context))
                                  .orTimeout(5, TimeUnit.SECONDS)
                                  .join();
    }

    private void storeSnapshot(VersionedType type, Object state) {
        snapshotStore.store(
                type.qualifiedName(),
                ACCOUNT_ID,
                new Snapshot(GlobalIndexPositions.of(2), type.version(), state, Instant.now(), Map.of()),
                null
        ).orTimeout(5, TimeUnit.SECONDS).join();
    }
}

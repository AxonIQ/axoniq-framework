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
import org.axonframework.eventsourcing.eventstore.StorageEngineBackedEventStore;
import org.axonframework.eventsourcing.eventstore.inmemory.InMemoryEventStorageEngine;
import org.axonframework.eventsourcing.handler.InitializingEntityEvolver;
import org.axonframework.eventsourcing.handler.SnapshottingEntityLifecycleHandler;
import org.axonframework.eventsourcing.snapshot.api.Snapshot;
import org.axonframework.eventsourcing.snapshot.api.SnapshotPolicy;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

/**
 * Probes of the fallback promised by {@link SnapshotTransformation}: "A snapshot that cannot be transformed costs a
 * full replay of the entity's events, and nothing else." Sources a real {@link SnapshottingEntityLifecycleHandler}
 * through a {@link SnapshotTransformingEventStore}. Three deposits (5, 5, 7) are published; a snapshot at position 2
 * reflects the first two, so a used snapshot gives {@code snapshotBalance + 7} and a full replay gives {@code 17}.
 *
 * @author Mateusz Nowak
 */
class SnapshotTransformingEventStoreFallbackTest {

    record Deposited(@EventTag(key = "account") String id, long amount) {}

    record Account(String id, long balance) {}

    record AccountV1(String id, long cents) {}

    private static final String ACCOUNT_ID = "account-1";
    private static final VersionedType ACCOUNT = VersionedType.of("account", "2.0.0");
    private static final VersionedType ACCOUNT_V1 = VersionedType.of("account", "1.0.0");
    private static final Converter CONVERTER = new JacksonConverter();
    private static final long FULL_REPLAY_BALANCE = 17;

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
    class WhenTheMapperThrows {

        @Test
        void shouldSourceInFullWhenTheMapperThrowsOnAnOldShape() {
            // given an old snapshot the mapper cannot handle, for example a field that was null in version 1
            SnapshotTransformerChain chain = chainOf(SnapshotTransformation.pathFrom(ACCOUNT_V1)
                    .to(ACCOUNT.version())
                    .transform(AccountV1.class, v1 -> {
                        throw new IllegalStateException("cents missing in an old snapshot");
                    })
                    .build());
            storeSnapshot(ACCOUNT_V1, new AccountV1(ACCOUNT_ID, 100_000));

            // when / then
            assertThatCode(() -> {
                Account account = source(chain, SnapshotPolicy.afterEvents(100));
                System.out.println("PROBE mapper-throws: balance=" + account.balance());
                assertThat(account.balance()).isEqualTo(FULL_REPLAY_BALANCE);
            }).doesNotThrowAnyException();
        }

        @Test
        void shouldKeepTheEntityLoadableWithoutAChainWhenAnOldSnapshotIsStored() {
            // given the same old snapshot, but no chain registered: the state on main
            storeSnapshot(ACCOUNT_V1, new AccountV1(ACCOUNT_ID, 100_000));

            // when
            Account account = sourceWithoutChain();

            // then
            System.out.println("PROBE no-chain: balance=" + account.balance());
            assertThat(account.balance()).isEqualTo(FULL_REPLAY_BALANCE);
        }
    }

    @Nested
    class WhenAnIdentityIsRefused {

        @Test
        void shouldSourceInFullWhenTheCurrentIdentityIsRefused() {
            // given snapshots of the current identity written before a state-corrupting bug was fixed
            SnapshotTransformerChain chain = chainOf(SnapshotTransformation.rebuild(ACCOUNT));
            storeSnapshot(ACCOUNT, new Account(ACCOUNT_ID, 1_000_000));

            // when
            Account account = source(chain, SnapshotPolicy.afterEvents(100));

            // then
            System.out.println("PROBE rebuild-current: balance=" + account.balance());
            assertThat(account.balance()).isEqualTo(FULL_REPLAY_BALANCE);
        }

        @Test
        void shouldSourceInFullWhenAnEarlierIdentityWithoutAPathIsRefused() {
            // given a refused earlier version that no path lifts from
            SnapshotTransformerChain chain = chainOf(SnapshotTransformation.rebuild(ACCOUNT_V1));
            storeSnapshot(ACCOUNT_V1, new AccountV1(ACCOUNT_ID, 100_000));

            // when
            Account account = source(chain, SnapshotPolicy.afterEvents(100));

            // then the result is the same as without the rebuild declaration, as nothing looks up 1.0.0
            System.out.println("PROBE rebuild-earlier: balance=" + account.balance());
            assertThat(account.balance()).isEqualTo(FULL_REPLAY_BALANCE);
        }
    }

    @Nested
    class WhenALiftedSnapshotIsUsed {

        @Test
        void shouldLiftTheOldSnapshotOnEveryLoadUntilTheEntityTakesItsOwn() {
            // given
            AtomicInteger mapperCalls = new AtomicInteger();
            SnapshotTransformerChain chain = chainOf(SnapshotTransformation.pathFrom(ACCOUNT_V1)
                    .to(ACCOUNT.version())
                    .transform(AccountV1.class, v1 -> {
                        mapperCalls.incrementAndGet();
                        return new Account(v1.id(), v1.cents() / 100);
                    })
                    .build());
            storeSnapshot(ACCOUNT_V1, new AccountV1(ACCOUNT_ID, 100_000));

            // when three loads under the default-like policy of a snapshot after many events
            for (int i = 0; i < 3; i++) {
                source(chain, SnapshotPolicy.afterEvents(100));
            }

            // then the old snapshot was lifted three times and nothing was stored under the current identity
            Snapshot current = snapshotStore.load(ACCOUNT.qualifiedName(), ACCOUNT_ID, null)
                                            .orTimeout(5, TimeUnit.SECONDS).join();
            System.out.println("PROBE lift-every-load: mapperCalls=" + mapperCalls.get()
                                       + " storedUnderCurrent=" + (current == null ? "none" : current.version()));
            assertThat(mapperCalls).hasValue(3);
        }
    }

    @Nested
    class WhenAnAggregateBasedIdentityCoincidesWithANamedOne {

        @Test
        void shouldRejectTheAmbiguousChainWhenItIsBuilt() {
            // given an aggregate-based path and a named path from the same name and version
            SnapshotTransformerChain.Builder builder = SnapshotTransformerChain.builder()
                    .register(SnapshotTransformation.pathFrom(ACCOUNT_V1)
                                      .to(ACCOUNT.version())
                                      .transform(AccountV1.class, v1 -> new Account(v1.id(), v1.cents() / 100))
                                      .build())
                    .register(SnapshotTransformation.pathFromAggregateBased(ACCOUNT_V1)
                                      .storedBy(CONVERTER)
                                      .to(ACCOUNT)
                                      .transform(AccountV1.class, v1 -> new Account(v1.id(), v1.cents() / 100))
                                      .build());

            // when
            Throwable atBuild = catchThrowable(builder::build);
            Throwable atLoad = atBuild != null ? null : catchThrowable(
                    () -> source(builder.build(), SnapshotPolicy.afterEvents(100)));

            // then
            System.out.println("PROBE ambiguity: atBuild=" + atBuild + " atLoad=" + atLoad);
            assertThat(atBuild).isNotNull();
        }
    }

    private static SnapshotTransformerChain chainOf(SnapshotTransformation... transformations) {
        SnapshotTransformerChain.Builder builder = SnapshotTransformerChain.builder();
        for (SnapshotTransformation transformation : transformations) {
            builder.register(transformation);
        }
        return builder.build();
    }

    private Account sourceWithoutChain() {
        return source(handlerOver(eventStoreWithoutChain(), SnapshotPolicy.afterEvents(100)));
    }

    private StorageEngineBackedEventStore eventStoreWithoutChain() {
        return eventStore;
    }

    private Account source(SnapshotTransformerChain chain, SnapshotPolicy policy) {
        return source(handlerOver(new SnapshotTransformingEventStore(eventStore, chain, CONVERTER), policy));
    }

    private SnapshottingEntityLifecycleHandler<String, Account> handlerOver(
            org.axonframework.eventsourcing.eventstore.EventStore store, SnapshotPolicy policy) {
        return new SnapshottingEntityLifecycleHandler<>(
                store,
                (id, context) -> EventCriteria.havingTags(Tag.of("account", id)),
                new AnnotationBasedTagResolver(),
                new InitializingEntityEvolver<>(
                        (id, message, context) -> new Account(id, 0),
                        (entity, event, context) -> event.payload() instanceof Deposited deposited
                                ? new Account(entity.id(), entity.balance() + deposited.amount())
                                : entity
                ),
                policy,
                ACCOUNT,
                CONVERTER,
                Account.class,
                snapshotStore
        );
    }

    private static Account source(SnapshottingEntityLifecycleHandler<String, Account> handler) {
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

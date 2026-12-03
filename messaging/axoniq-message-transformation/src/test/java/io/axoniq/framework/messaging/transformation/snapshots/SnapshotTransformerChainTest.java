/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.snapshots;

import io.axoniq.framework.messaging.transformation.ChainConfigurationException;
import org.axonframework.common.infra.ComponentDescriptor;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.DelegatingGeneralConverter;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventsourcing.snapshot.api.SnapshotQuery;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.core.unitofwork.StubProcessingContext;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.*;

import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Test class validating the {@link SnapshotTransformerChain}, and the {@link SnapshotTransformation transformations}
 * it is built from.
 *
 * @author John Hendrikx
 */
class SnapshotTransformerChainTest {

    record AccountV1(String id, long cents) {}

    record AccountV2(String id, long balance) {}

    record LegacyAccount(String accountId, long amount) {}

    private static final VersionedType ACCOUNT_V1 = VersionedType.of("account", "1.0.0");
    private static final VersionedType ACCOUNT_V2 = VersionedType.of("account", "2.0.0");
    private static final VersionedType LEDGER_V2 = VersionedType.of("ledger", "2.0.0");
    private static final VersionedType AGGREGATE_ACCOUNT = VersionedType.of("com.example.Account", "0.0.0");
    private static final VersionedType AGGREGATE_ACCOUNT_REVISION_1 = VersionedType.of("com.example.Account", "1");

    private static final Converter CONVERTER = new JacksonConverter();
    private static final GeneralConverter GENERAL_CONVERTER = new DelegatingGeneralConverter(CONVERTER);

    private static SnapshotTransformation accountV1ToV2() {
        return SnapshotTransformation.from(ACCOUNT_V1)
                                     .to("2.0.0")
                                     .transform(AccountV1.class, v1 -> new AccountV2(v1.id(), v1.cents() / 100));
    }

    private static SnapshotTransformation accountV2ToLedger() {
        return SnapshotTransformation.rename(ACCOUNT_V2, LEDGER_V2);
    }

    private static SnapshotTransformerChain.Builder accountToLedger() {
        return SnapshotTransformerChain.builder().register(accountV1ToV2()).register(accountV2ToLedger());
    }

    @Nested
    class Transformations {

        @Test
        void shouldJoinTransformationsWhereOneLeadsToTheSourceOfAnother() {
            // when
            SnapshotTransformerChain chain = accountToLedger().build();

            // then
            assertThat(chain.widen(LEDGER_V2).queries())
                    .containsExactly(query(ACCOUNT_V2), query(ACCOUNT_V1));
        }

        @Test
        void shouldRejectAStepToTheVersionAlreadyReached() {
            assertThatThrownBy(() -> SnapshotTransformation.from(ACCOUNT_V1).to("1.0.0"))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void shouldRejectARenameToTheIdentityAlreadyReached() {
            assertThatThrownBy(() -> SnapshotTransformation.rename(ACCOUNT_V1, ACCOUNT_V1))
                    .isInstanceOf(IllegalArgumentException.class);
        }

        @Test
        void shouldTreatAMessageTypeAsTheIdentityItDescribes() {
            // given
            SnapshotTransformation transformation = SnapshotTransformation.rename(new MessageType("account", "1.0.0"),
                                                                                  new MessageType("ledger", "1.0.0"));

            // when
            SnapshotTransformerChain chain = SnapshotTransformerChain.builder().register(transformation).build();

            // then
            assertThat(chain.widen(VersionedType.of("ledger", "1.0.0")).queries())
                    .containsExactly(query(ACCOUNT_V1));
        }
    }

    @Nested
    class Widening {

        @Test
        void shouldOrderQueriesNearestFirst() {
            // given
            SnapshotTransformerChain chain = accountToLedger().build();

            // when
            SnapshotTransformerChain.WidenedLookup lookup = chain.widen(LEDGER_V2);

            // then
            assertThat(lookup.queries()).containsExactly(query(ACCOUNT_V2), query(ACCOUNT_V1));
            assertThat(lookup.aggregateBasedQuery()).isNull();
        }

        @Test
        void shouldFindNothingForATypeNoTransformationLeadsTo() {
            // given
            SnapshotTransformerChain chain = accountToLedger().build();

            // when
            SnapshotTransformerChain.WidenedLookup lookup = chain.widen(VersionedType.of("customer", "1.0.0"));

            // then
            assertThat(lookup.queries()).isEmpty();
            assertThat(lookup.aggregateBasedQuery()).isNull();
        }

        @Test
        void shouldOfferEveryAggregateBasedRevisionLeadingToTheTypeAsOneQuery() {
            // given
            SnapshotTransformerChain chain = accountToLedger()
                    .register(aggregateBasedPath(AGGREGATE_ACCOUNT, CONVERTER))
                    .register(SnapshotTransformation.fromAggregateBased(AGGREGATE_ACCOUNT_REVISION_1)
                                                    .storedBy(CONVERTER)
                                                    .to(ACCOUNT_V2)
                                                    .transform(LegacyAccount.class,
                                                               a -> new AccountV2(a.accountId(), a.amount())))
                    .build();

            // when
            SnapshotTransformerChain.WidenedLookup lookup = chain.widen(LEDGER_V2);

            // then
            assertThat(lookup.queries()).containsExactly(query(ACCOUNT_V2), query(ACCOUNT_V1));
            assertThat(lookup.aggregateBasedQuery()).isEqualTo(new SnapshotQuery(
                    AGGREGATE_ACCOUNT.qualifiedName(),
                    Set.of(AGGREGATE_ACCOUNT.version(), AGGREGATE_ACCOUNT_REVISION_1.version())
            ));
        }
    }

    @Nested
    class Transforming {

        @Test
        void shouldApplyEveryStepFromTheFoundIdentityToTheTarget() {
            // given
            SnapshotTransformerChain chain = accountToLedger().build();

            // when
            Object transformed = chain.transform(
                    ACCOUNT_V1, false, json("{\"id\":\"a\",\"cents\":1250}"), LEDGER_V2, GENERAL_CONVERTER, null
            );

            // then
            assertThat(transformed).isEqualTo(new AccountV2("a", 12));
        }

        @Test
        void shouldTransformFromAnIdentityHalfwayAlongATransformation() {
            // given
            SnapshotTransformerChain chain = accountToLedger().build();
            AccountV2 state = new AccountV2("a", 12);

            // when
            Object transformed = chain.transform(ACCOUNT_V2, false, state, LEDGER_V2, GENERAL_CONVERTER, null);

            // then
            assertThat(transformed).isSameAs(state);
        }

        @Test
        void shouldReadAnAggregateBasedSnapshotWithTheConverterItIsStoredWith() {
            // given
            RecordingConverter storedWith = new RecordingConverter();
            SnapshotTransformerChain chain = accountToLedger()
                    .register(aggregateBasedPath(AGGREGATE_ACCOUNT, storedWith))
                    .build();

            // when
            Object transformed = chain.transform(
                    AGGREGATE_ACCOUNT, true, json("{\"accountId\":\"a\",\"amount\":12}"), LEDGER_V2,
                    GENERAL_CONVERTER, null
            );

            // then
            assertThat(transformed).isEqualTo(new AccountV2("a", 12));
            assertThat(storedWith.conversions).isEqualTo(1);
        }

        @Test
        void shouldNotTreatAnAggregateBasedIdentityAsARegularOne() {
            // given
            SnapshotTransformerChain chain = accountToLedger()
                    .register(aggregateBasedPath(AGGREGATE_ACCOUNT, CONVERTER))
                    .build();

            // when
            Object transformed = chain.transform(
                    AGGREGATE_ACCOUNT, false, json("{\"accountId\":\"a\",\"amount\":12}"), LEDGER_V2,
                    GENERAL_CONVERTER, null
            );

            // then
            assertThat(transformed).isNull();
        }

        @Test
        void shouldDropTheSnapshotWhenAMapperReturnsNull() {
            // given
            SnapshotTransformation dropping = SnapshotTransformation.from(ACCOUNT_V1)
                                                                     .to("2.0.0")
                                                                     .transform(AccountV1.class, v1 -> null);
            SnapshotTransformerChain chain = SnapshotTransformerChain.builder().register(dropping).build();

            // when
            Object transformed = chain.transform(
                    ACCOUNT_V1, false, new AccountV1("a", 1), ACCOUNT_V2, GENERAL_CONVERTER, null
            );

            // then
            assertThat(transformed).isNull();
        }

        @Test
        void shouldTransformNothingWhenNoTransformationLeadsToTheTarget() {
            // given
            SnapshotTransformerChain chain = accountToLedger().build();

            // when
            Object transformed = chain.transform(
                    ACCOUNT_V1, false, new AccountV1("a", 1), VersionedType.of("other", "1"), GENERAL_CONVERTER, null
            );

            // then
            assertThat(transformed).isNull();
        }

        @Test
        void shouldPassTheProcessingContextToTheMapper() {
            // given
            AtomicReference<@Nullable ProcessingContext> seen = new AtomicReference<>();
            SnapshotTransformation transformation = SnapshotTransformation.from(ACCOUNT_V1)
                    .to("2.0.0")
                    .transform(AccountV1.class, (AccountV1 v1, @Nullable ProcessingContext context) -> {
                        seen.set(context);
                        return new AccountV2(v1.id(), v1.cents());
                    });
            SnapshotTransformerChain chain = SnapshotTransformerChain.builder().register(transformation).build();
            ProcessingContext context = new StubProcessingContext();

            // when
            chain.transform(ACCOUNT_V1, false, new AccountV1("a", 1), ACCOUNT_V2, GENERAL_CONVERTER, context);

            // then
            assertThat(seen.get()).isSameAs(context);
        }
    }

    @Nested
    class Configuration {

        @Test
        void shouldRejectTwoTransformationsFromTheSameIdentity() {
            // given
            SnapshotTransformerChain.Builder builder = accountToLedger();
            SnapshotTransformation competing =
                    SnapshotTransformation.rename(ACCOUNT_V1, VersionedType.of("other", "1.0.0"));

            // when / then
            assertThatThrownBy(() -> builder.register(competing)).isInstanceOf(ChainConfigurationException.class);
        }

        @Test
        void shouldAllowRegisteringTheSameTransformationTwice() {
            // given
            SnapshotTransformation transformation = accountV1ToV2();

            // when
            SnapshotTransformerChain chain = SnapshotTransformerChain.builder()
                                                             .register(transformation)
                                                             .register(transformation)
                                                             .build();

            // then
            assertThat(chain.widen(ACCOUNT_V2).queries()).containsExactly(query(ACCOUNT_V1));
        }

        @Test
        void shouldRejectACycle() {
            // given
            SnapshotTransformerChain.Builder builder = SnapshotTransformerChain.builder()
                    .register(SnapshotTransformation.rename(ACCOUNT_V1, LEDGER_V2))
                    .register(SnapshotTransformation.rename(LEDGER_V2, ACCOUNT_V1));

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(ChainConfigurationException.class);
        }

        @Test
        void shouldRejectAnAggregateBasedIdentityCoincidingWithARegularOneWhenBuilt() {
            // given an aggregate-based snapshot identity that is also an identity a regular transformation reads
            SnapshotTransformerChain.Builder builder = accountToLedger()
                    .register(SnapshotTransformation.fromAggregateBased(ACCOUNT_V1)
                                                    .storedBy(CONVERTER)
                                                    .to(ACCOUNT_V2)
                                                    .transform(LegacyAccount.class,
                                                               a -> new AccountV2(a.accountId(), a.amount())));

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(ChainConfigurationException.class)
                                              .hasMessageContaining("ambiguous");
        }

        @Test
        void shouldRejectAggregateBasedSnapshotsOfSeveralPayloadTypesLeadingToOneType() {
            // given
            SnapshotTransformerChain.Builder builder = accountToLedger()
                    .register(aggregateBasedPath(AGGREGATE_ACCOUNT, CONVERTER))
                    .register(SnapshotTransformation.fromAggregateBased(
                                                            VersionedType.of("com.example.Ledger", "0.0.0"))
                                                    .storedBy(CONVERTER)
                                                    .to(ACCOUNT_V2)
                                                    .transform(LegacyAccount.class,
                                                               a -> new AccountV2(a.accountId(), a.amount())));

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(ChainConfigurationException.class);
        }
    }

    private static SnapshotTransformation aggregateBasedPath(VersionedType aggregateBasedSource, Converter storedWith) {
        return SnapshotTransformation.fromAggregateBased(aggregateBasedSource)
                                     .storedBy(storedWith)
                                     .to(ACCOUNT_V1)
                                     .transform(LegacyAccount.class,
                                                a -> new AccountV1(a.accountId(), a.amount() * 100));
    }

    private static SnapshotQuery query(VersionedType type) {
        return new SnapshotQuery(type.qualifiedName(), Set.of(type.version()));
    }

    private static byte[] json(String json) {
        return json.getBytes(StandardCharsets.UTF_8);
    }

    /*
     * A Jackson converter counting its conversions, to tell it apart from the default converter.
     */
    private static final class RecordingConverter implements Converter {

        private final Converter delegate = new JacksonConverter();
        private int conversions;

        @Override
        public <T> @Nullable T convert(@Nullable Object input, Type targetType) {
            conversions++;
            return delegate.convert(input, targetType);
        }

        @Override
        public void describeTo(ComponentDescriptor descriptor) {
        }
    }
}

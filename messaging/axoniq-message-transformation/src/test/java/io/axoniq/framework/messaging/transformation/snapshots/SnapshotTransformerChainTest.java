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
import org.axonframework.common.TypeReference;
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

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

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

    record Balance(String id, long cents) {}

    record Holder(String id) {}

    private static final VersionedType ACCOUNT_V1 = VersionedType.of("account", "1.0.0");
    private static final VersionedType ACCOUNT_V2 = VersionedType.of("account", "2.0.0");
    private static final VersionedType LEDGER_V2 = VersionedType.of("ledger", "2.0.0");
    private static final VersionedType AGGREGATE_ACCOUNT = VersionedType.of("com.example.Account", "0.0.0");
    private static final VersionedType AGGREGATE_ACCOUNT_REVISION_1 = VersionedType.of("com.example.Account", "1");
    private static final VersionedType BALANCE_V1 = VersionedType.of("balance", "1.0.0");
    private static final VersionedType BALANCE_V2 = VersionedType.of("balance", "2.0.0");
    private static final VersionedType HOLDER_V1 = VersionedType.of("holder", "1.0.0");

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

    /**
     * Both {@code transform(...)} overloads: {@code transform(Class<T>, ...)} for non-generic input types and
     * {@code transform(TypeReference<T>, ...)} for generic input types such as {@code Map<String, Integer>}.
     */
    @Nested
    class InputTypes {

        private final TypeReference<Map<String, Integer>> mapType = new TypeReference<>() {
        };

        private SnapshotTransformerChain chainOf(SnapshotTransformation transformation) {
            return SnapshotTransformerChain.builder().register(transformation).build();
        }

        @Nested
        class ClassOverload {

            @Test
            void shouldSkipTheConverterWhenTheStateIsAlreadyOfTheDeclaredInputClass() {
                // given
                RecordingConverter converter = new RecordingConverter();
                SnapshotTransformerChain chain = chainOf(accountV1ToV2());

                // when
                Object transformed = chain.transform(ACCOUNT_V1, false, new AccountV1("a", 1250), ACCOUNT_V2,
                                                     new DelegatingGeneralConverter(converter), null);

                // then
                assertThat(transformed).isEqualTo(new AccountV2("a", 12));
                assertThat(converter.conversions).isZero();
            }

            @Test
            void shouldConvertTheStateToTheDeclaredInputClassWhenItIsOfADifferentType() {
                // given
                RecordingConverter converter = new RecordingConverter();
                SnapshotTransformerChain chain = chainOf(accountV1ToV2());

                // when
                Object transformed = chain.transform(ACCOUNT_V1, false, json("{\"id\":\"a\",\"cents\":1250}"),
                                                     ACCOUNT_V2, new DelegatingGeneralConverter(converter), null);

                // then
                assertThat(transformed).isEqualTo(new AccountV2("a", 12));
                assertThat(converter.conversions).isEqualTo(1);
                assertThat(converter.lastTargetType).isEqualTo(AccountV1.class);
            }
        }

        @Nested
        class TypeReferenceOverload {

            @Test
            void shouldSkipTheConverterWhenTheStateIsAlreadyAMap() {
                // given
                RecordingConverter converter = new RecordingConverter();
                SnapshotTransformerChain chain = chainOf(
                        SnapshotTransformation.from(ACCOUNT_V1)
                                              .to("2.0.0")
                                              .transform(mapType, (Map<String, Integer> map, @Nullable ProcessingContext ctx) ->
                                                      new AccountV2("a", map.get("cents") / 100))
                );

                // when
                Object transformed = chain.transform(ACCOUNT_V1, false, Map.of("cents", 1250), ACCOUNT_V2,
                                                     new DelegatingGeneralConverter(converter), null);

                // then
                assertThat(transformed).isEqualTo(new AccountV2("a", 12));
                assertThat(converter.conversions).isZero();
            }

            @Test
            void shouldConvertTheStateWithTheParameterizedTypeWhenItIsOfADifferentType() {
                // given
                RecordingConverter converter = new RecordingConverter();
                SnapshotTransformerChain chain = chainOf(
                        SnapshotTransformation.from(ACCOUNT_V1)
                                              .to("2.0.0")
                                              .transform(mapType, (Map<String, Integer> map, @Nullable ProcessingContext ctx) ->
                                                      new AccountV2("a", map.get("cents") / 100))
                );

                // when
                Object transformed = chain.transform(ACCOUNT_V1, false, json("{\"cents\":1250}"), ACCOUNT_V2,
                                                     new DelegatingGeneralConverter(converter), null);

                // then
                assertThat(transformed).isEqualTo(new AccountV2("a", 12));
                assertThat(converter.conversions).isEqualTo(1);
                assertThat(converter.lastTargetType)
                        .as("the parameterized Map<String, Integer> type must reach the converter, not the raw class")
                        .isInstanceOf(ParameterizedType.class)
                        .isEqualTo(mapType.getType());
            }

            @Test
            void shouldProvideTheProcessingContextToTheMapper() {
                // given
                AtomicReference<@Nullable ProcessingContext> seenContext = new AtomicReference<>();
                ProcessingContext context = new StubProcessingContext();
                SnapshotTransformerChain chain = chainOf(
                        SnapshotTransformation.from(ACCOUNT_V1)
                                              .to("2.0.0")
                                              .transform(new TypeReference<List<Integer>>() {
                                              }, (List<Integer> list, @Nullable ProcessingContext ctx) -> {
                                                  seenContext.set(ctx);
                                                  return list.getFirst();
                                              })
                );

                // when
                Object transformed = chain.transform(ACCOUNT_V1, false, json("[7,8]"), ACCOUNT_V2,
                                                     GENERAL_CONVERTER, context);

                // then
                assertThat(transformed).isEqualTo(7);
                assertThat(seenContext.get()).isSameAs(context);
            }
        }

        @Nested
        class ContextFreeOverload {

            @Test
            void shouldMapWithAClassInputTypeAndStillInvokeTheConverter() {
                // given
                RecordingConverter converter = new RecordingConverter();
                SnapshotTransformerChain chain = chainOf(accountV1ToV2());

                // when
                Object transformed = chain.transform(ACCOUNT_V1, false, json("{\"id\":\"a\",\"cents\":1250}"),
                                                     ACCOUNT_V2, new DelegatingGeneralConverter(converter), null);

                // then
                assertThat(transformed).isEqualTo(new AccountV2("a", 12));
                assertThat(converter.lastTargetType).isEqualTo(AccountV1.class);
            }

            @Test
            void shouldPreserveTheParameterizedTypeWithATypeReferenceInputType() {
                // given
                RecordingConverter converter = new RecordingConverter();
                SnapshotTransformerChain chain = chainOf(
                        SnapshotTransformation.from(ACCOUNT_V1)
                                              .to("2.0.0")
                                              .transform(mapType, map -> new AccountV2("a", map.get("cents") / 100))
                );

                // when
                Object transformed = chain.transform(ACCOUNT_V1, false, json("{\"cents\":1250}"), ACCOUNT_V2,
                                                     new DelegatingGeneralConverter(converter), null);

                // then
                assertThat(transformed).isEqualTo(new AccountV2("a", 12));
                assertThat(converter.lastTargetType).isInstanceOf(ParameterizedType.class)
                                                    .isEqualTo(mapType.getType());
            }
        }

        @Nested
        class NullArguments {

            private final SnapshotTransformation.MapStep step = SnapshotTransformation.from(ACCOUNT_V1).to("2.0.0");

            @Test
            void shouldRejectANullClassInputType() {
                assertThatThrownBy(() -> step.transform((Class<AccountV1>) null, v1 -> v1))
                        .isInstanceOf(NullPointerException.class)
                        .hasMessageContaining("inputType");
            }

            @Test
            void shouldRejectANullTypeReferenceInputType() {
                assertThatThrownBy(() -> step.transform((TypeReference<AccountV1>) null, v1 -> v1))
                        .isInstanceOf(NullPointerException.class)
                        .hasMessageContaining("inputType");
            }

            @Test
            void shouldRejectANullTypeReferenceMapper() {
                assertThatThrownBy(() -> step.transform(mapType, (Function<Map<String, Integer>, Object>) null))
                        .isInstanceOf(NullPointerException.class)
                        .hasMessageContaining("mapper");
            }
        }

        @Nested
        class MalformedState {

            @Test
            void shouldRaiseAnIllegalStateExceptionWhenTheConverterResolvesTheStateToNull() {
                // given
                Converter nullReturning = new Converter() {
                    @Override
                    public <T> @Nullable T convert(@Nullable Object input, Type targetType) {
                        return null;
                    }

                    @Override
                    public void describeTo(ComponentDescriptor descriptor) {
                    }
                };
                SnapshotTransformerChain chain = chainOf(accountV1ToV2());

                // when / then
                assertThatThrownBy(() -> chain.transform(ACCOUNT_V1, false, json("{}"), ACCOUNT_V2,
                                                         new DelegatingGeneralConverter(nullReturning), null))
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("resolved the stored state to null")
                        .hasMessageContaining(AccountV1.class.getTypeName())
                        .hasMessageContaining(ACCOUNT_V1.toString());
            }
        }
    }

    @Nested
    class Splitting {

        private static SnapshotTransformerChain splitAccount() {
            return SnapshotTransformerChain.builder()
                    .register(SnapshotTransformation.from(ACCOUNT_V1)
                                                    .to(BALANCE_V1)
                                                    .transform(AccountV1.class, a -> new Balance(a.id(), a.cents())))
                    .register(SnapshotTransformation.from(BALANCE_V1)
                                                    .to("2.0.0")
                                                    .transform(Balance.class, b -> new Balance(b.id(), b.cents() * 2)))
                    .register(SnapshotTransformation.from(ACCOUNT_V1)
                                                    .to(HOLDER_V1)
                                                    .transform(AccountV1.class, a -> new Holder(a.id())))
                    .build();
        }

        @Test
        void shouldLookUpTheSplitIdentityForEveryEntityItIsSplitInto() {
            // given
            SnapshotTransformerChain chain = splitAccount();

            // when / then
            assertThat(chain.widen(BALANCE_V2).queries()).containsExactly(query(BALANCE_V1), query(ACCOUNT_V1));
            assertThat(chain.widen(HOLDER_V1).queries()).containsExactly(query(ACCOUNT_V1));
        }

        @Test
        void shouldTransformASplitSnapshotAlongThePathToTheRequestedType() {
            // given
            SnapshotTransformerChain chain = splitAccount();
            AccountV1 account = new AccountV1("a", 1250);

            // when
            Object balance = chain.transform(ACCOUNT_V1, false, account, BALANCE_V2, GENERAL_CONVERTER, null);
            Object holder = chain.transform(ACCOUNT_V1, false, account, HOLDER_V1, GENERAL_CONVERTER, null);

            // then
            assertThat(balance).isEqualTo(new Balance("a", 2500));
            assertThat(holder).isEqualTo(new Holder("a"));
        }

        @Test
        void shouldTransformASplitAggregateBasedSnapshotIntoEveryEntityItIsSplitInto() {
            // given
            SnapshotTransformerChain chain = SnapshotTransformerChain.builder()
                    .register(SnapshotTransformation.fromAggregateBased(AGGREGATE_ACCOUNT)
                                                    .storedBy(CONVERTER)
                                                    .to(BALANCE_V1)
                                                    .transform(LegacyAccount.class,
                                                               a -> new Balance(a.accountId(), a.amount())))
                    .register(SnapshotTransformation.fromAggregateBased(AGGREGATE_ACCOUNT)
                                                    .storedBy(CONVERTER)
                                                    .to(HOLDER_V1)
                                                    .transform(LegacyAccount.class, a -> new Holder(a.accountId())))
                    .build();
            byte[] stored = json("{\"accountId\":\"a\",\"amount\":12}");

            // when
            Object balance = chain.transform(AGGREGATE_ACCOUNT, true, stored, BALANCE_V1, GENERAL_CONVERTER, null);
            Object holder = chain.transform(AGGREGATE_ACCOUNT, true, stored, HOLDER_V1, GENERAL_CONVERTER, null);

            // then
            assertThat(chain.widen(BALANCE_V1).aggregateBasedQuery()).isNotNull();
            assertThat(chain.widen(HOLDER_V1).aggregateBasedQuery()).isNotNull();
            assertThat(balance).isEqualTo(new Balance("a", 12));
            assertThat(holder).isEqualTo(new Holder("a"));
        }
    }

    @Nested
    class Configuration {

        @Test
        void shouldRejectTwoPathsFromOneIdentityToAnother() {
            // given
            SnapshotTransformerChain.Builder builder = SnapshotTransformerChain.builder()
                    .register(SnapshotTransformation.rename(ACCOUNT_V1, BALANCE_V1))
                    .register(SnapshotTransformation.rename(ACCOUNT_V1, HOLDER_V1))
                    .register(SnapshotTransformation.rename(BALANCE_V1, LEDGER_V2))
                    .register(SnapshotTransformation.rename(HOLDER_V1, LEDGER_V2));

            // when / then
            assertThatThrownBy(builder::build).isInstanceOf(ChainConfigurationException.class)
                                              .hasMessageContaining("more than one path");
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
        private @Nullable Type lastTargetType;

        @Override
        public <T> @Nullable T convert(@Nullable Object input, Type targetType) {
            conversions++;
            lastTargetType = targetType;
            return delegate.convert(input, targetType);
        }

        @Override
        public void describeTo(ComponentDescriptor descriptor) {
        }
    }
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.snapshots;

import io.axoniq.framework.messaging.transformation.DeclaredInputType;
import org.axonframework.common.TypeReference;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.jspecify.annotations.Nullable;

import java.util.List;
import java.util.function.BiFunction;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;

/**
 * Describes how a stored snapshot of one {@link VersionedType} is transformed into another, so an entity can be sourced
 * from a snapshot taken under a name or version it is no longer declared with.
 * <p>
 * A transformation leads from the identity snapshots are stored under to a new identity. It is declared with:
 * <ul>
 *     <li>{@link #from(VersionedType)}, to start at a snapshot stored under a name and version;</li>
 *     <li>{@link #fromAggregateBased(VersionedType)}, to start at an aggregate-based snapshot, such as one taken by
 *     Axon Framework 4;</li>
 *     <li>{@code storedBy(Converter)}, optionally, directly after the start, to declare the {@link Converter} the
 *     stored snapshots were written with. It is only needed when they were not written with the application's
 *     {@link GeneralConverter}, and is required after {@link #fromAggregateBased(VersionedType)};</li>
 *     <li>{@code to(...)} followed by {@code transform(...)}, to map the state into the shape of the new identity;</li>
 *     <li>{@link #rename(VersionedType, VersionedType)}, to change the identity only, carrying the state over
 *     untouched.</li>
 * </ul>
 * Transformations are registered with a {@link SnapshotTransformerChain}, which joins them where one leads to the
 * identity another starts from, so a snapshot can be transformed across several of them. Several transformations may
 * also start from the same identity, such as when the state of one entity is split over several entities; as
 * snapshots are looked up by the entity's identifier, those entities use the identifier of the one they split from:
 * <pre>{@code
 * SnapshotTransformation toVersion2 = SnapshotTransformation
 *         .from(VersionedType.of("account", "1.0.0"))
 *         .to("2.0.0")
 *         .transform(AccountV1.class, v1 -> new AccountV2(v1.id(), v1.balance()));
 * SnapshotTransformation toLedger = SnapshotTransformation.rename(VersionedType.of("account", "2.0.0"),
 *                                                                VersionedType.of("ledger", "2.0.0"));
 * }</pre>
 * <p>
 * The format a snapshot is stored in belongs to the transformation that reads it. By default, the source of a
 * transformation is read with the application's {@link GeneralConverter}; {@link EntryStep#storedBy(Converter)}
 * declares another one. A transformation only reads stored data when a snapshot is found at its source: when it
 * continues one found at an earlier identity, it receives the object the previous transformation produced.
 * <p>
 * An aggregate-based snapshot, such as one taken by Axon Framework 4, enters through
 * {@link #fromAggregateBased(VersionedType)}. Such a snapshot is stored under the identifier of its aggregate
 * rather than under a name, and is identified by its payload type and revision, where a snapshot without a revision
 * has version {@code 0.0.0}. An aggregate-based transformation always declares the format the snapshot is stored in.
 * <p>
 * A snapshot that cannot be transformed costs a full replay of the entity's events, and nothing else.
 *
 * @author John Hendrikx
 * @since 5.4.3
 */
public sealed interface SnapshotTransformation permits SnapshotTransformation.Declaration {

    /**
     * Begins a transformation from the given {@code source}.
     *
     * @param source the stored identity the transformation starts from, cannot be {@code null}
     * @return the entry step, never {@code null}
     * @throws NullPointerException if {@code source} is {@code null}
     */
    static EntryStep from(VersionedType source) {
        return new EntryStep(requireNonNull(source, "source may not be null"));
    }

    /**
     * Begins a transformation from an aggregate-based snapshot, such as one taken by Axon Framework 4.
     * <p>
     * The {@code source}'s {@link VersionedType#qualifiedName() name} is the payload type of the Axon Framework 4
     * snapshot, and its {@link VersionedType#version() version} is the revision of that payload type, or
     * {@code 0.0.0} for a snapshot without a revision. The format the snapshot is stored in must be declared next.
     * <p>
     * Whether such a snapshot is found depends on the configured snapshot store: a store that does not look up
     * aggregate-based snapshots, which is the default of
     * {@link org.axonframework.eventsourcing.snapshot.store.SnapshotStore#load(java.util.List,
     * org.axonframework.eventsourcing.snapshot.api.SnapshotQuery, Object,
     * org.axonframework.messaging.core.unitofwork.ProcessingContext) SnapshotStore.load}, ignores it, and the entity
     * is sourced in full instead.
     *
     * @param source the payload type and revision of the aggregate-based snapshot, cannot be {@code null}
     * @return the aggregate-based entry step, never {@code null}
     * @throws NullPointerException if {@code source} is {@code null}
     */
    static AggregateBasedEntryStep fromAggregateBased(VersionedType source) {
        return new AggregateBasedEntryStep(requireNonNull(source, "source may not be null"));
    }

    /**
     * Declares a rename of snapshots stored as {@code source} to {@code target}, carrying the state over untouched.
     *
     * @param source the stored identity to rename, cannot be {@code null}
     * @param target the identity to rename to, cannot be {@code null}
     * @return the declared transformation, never {@code null}
     * @throws NullPointerException     if any argument is {@code null}
     * @throws IllegalArgumentException if {@code target} is the same identity as {@code source}
     */
    static Declaration rename(VersionedType source, VersionedType target) {
        requireNonNull(source, "source may not be null");

        return new Declaration(new RenameSnapshotTransformation(source, renameTarget(source, target)));
    }

    /**
     * The start of a transformation, where the format its source is stored in may be declared.
     */
    final class EntryStep {

        private final VersionedType source;

        private EntryStep(VersionedType source) {
            this.source = source;
        }

        /**
         * Declares the {@link Converter} the source of this transformation is stored with, when it is not the
         * application's {@link GeneralConverter}.
         * <p>
         * The transformation then has to map the stored state, which is what reads it, and may change name and
         * version together.
         *
         * @param converter the converter the source of this transformation is stored with, cannot be {@code null}
         * @return the stored format step, never {@code null}
         * @throws NullPointerException if {@code converter} is {@code null}
         */
        public StoredFormatStep storedBy(Converter converter) {
            return new StoredFormatStep(source, false, requireNonNull(converter, "converter may not be null"));
        }

        /**
         * Continues by mapping to a new {@code targetVersion} of the same name.
         *
         * @param targetVersion the version to produce, cannot be {@code null}
         * @return the mapping step, never {@code null}
         * @throws NullPointerException     if {@code targetVersion} is {@code null}
         * @throws IllegalArgumentException if {@code targetVersion} is the source's own version
         */
        public MapStep to(String targetVersion) {
            return new MapStep(source, false, null, withVersion(source, targetVersion));
        }

        /**
         * Continues by mapping to an arbitrary identity, changing name and version together, such as when the state of
         * one entity is split over several entities.
         *
         * @param target the identity to produce, cannot be {@code null}
         * @return the mapping step, never {@code null}
         * @throws NullPointerException     if {@code target} is {@code null}
         * @throws IllegalArgumentException if {@code target} is the source itself
         * @since 5.5.0
         */
        public MapStep to(VersionedType target) {
            return new MapStep(source, false, null, renameTarget(source, target));
        }
    }

    /**
     * The start of a transformation from an aggregate-based snapshot, where the format it is stored in must be
     * declared.
     */
    final class AggregateBasedEntryStep {

        private final VersionedType source;

        private AggregateBasedEntryStep(VersionedType source) {
            this.source = source;
        }

        /**
         * Declares the {@link Converter} the aggregate-based snapshot is stored with, such as one reading the format
         * of the serializer the snapshot was written with.
         *
         * @param converter the converter the snapshot is stored with, cannot be {@code null}
         * @return the stored format step, never {@code null}
         * @throws NullPointerException if {@code converter} is {@code null}
         */
        public StoredFormatStep storedBy(Converter converter) {
            return new StoredFormatStep(source, true, requireNonNull(converter, "converter may not be null"));
        }
    }

    /**
     * The start of a transformation whose stored format has been declared. The transformation maps the stored state,
     * and may change name and version together.
     * <p>
     * It always leads to a new identity, so every identity is stored in exactly one format: the source in the declared
     * one, and the identity it is transformed to in the application's current one.
     */
    final class StoredFormatStep {

        private final VersionedType source;
        private final boolean aggregateBased;
        private final Converter converter;

        private StoredFormatStep(VersionedType source, boolean aggregateBased, Converter converter) {
            this.source = source;
            this.aggregateBased = aggregateBased;
            this.converter = converter;
        }

        /**
         * Continues by mapping to an arbitrary identity, changing name and version together.
         *
         * @param target the identity to produce, cannot be {@code null}
         * @return the mapping step, never {@code null}
         * @throws NullPointerException     if {@code target} is {@code null}
         * @throws IllegalArgumentException if {@code target} is the source itself
         */
        public MapStep to(VersionedType target) {
            return new MapStep(source, aggregateBased, converter, renameTarget(source, target));
        }

        /**
         * Continues by mapping to a new {@code targetVersion} of the same name.
         *
         * @param targetVersion the version to produce, cannot be {@code null}
         * @return the mapping step, never {@code null}
         * @throws NullPointerException     if {@code targetVersion} is {@code null}
         * @throws IllegalArgumentException if {@code targetVersion} is the source's own version
         */
        public MapStep to(String targetVersion) {
            return new MapStep(source, aggregateBased, converter, withVersion(source, targetVersion));
        }
    }

    /**
     * Supplies the mapping of a transformation.
     */
    final class MapStep {

        private final VersionedType source;
        private final boolean aggregateBased;
        private final @Nullable Converter converter;
        private final VersionedType target;

        private MapStep(VersionedType source,
                        boolean aggregateBased,
                        @Nullable Converter converter,
                        VersionedType target) {
            this.source = source;
            this.aggregateBased = aggregateBased;
            this.converter = converter;
            this.target = target;
        }

        /**
         * Supplies the function transforming the state into its new shape, for a non-generic input type. Use
         * {@link #transform(TypeReference, BiFunction)} when the input type carries type parameters.
         * <p>
         * The mapper sees the entity state alone; the position, timestamp and metadata of the snapshot are preserved.
         * It may drop the snapshot by returning {@code null}, in which case the entity is sourced in full. If it
         * throws, the failure is logged as a warning and the entity is sourced in full as well.
         *
         * @param <T>       the shape of the state before the transformation
         * @param <U>       the shape produced
         * @param inputType the type the state is converted to before mapping, cannot be {@code null}
         * @param mapper    the mapping function, cannot be {@code null}
         * @return the declared transformation, never {@code null}
         * @throws NullPointerException if any argument is {@code null}
         */
        public <T, U> Declaration transform(Class<T> inputType,
                                            BiFunction<T, @Nullable ProcessingContext, @Nullable U> mapper) {
            return transform(TypeReference.fromClass(requireNonNull(inputType, "inputType may not be null")), mapper);
        }

        /**
         * Context-free variant of {@link #transform(Class, BiFunction)}, for a mapper that needs no
         * {@link ProcessingContext}.
         *
         * @param <T>       the shape of the state before the transformation
         * @param <U>       the shape produced
         * @param inputType the type the state is converted to before mapping, cannot be {@code null}
         * @param mapper    the mapping function, cannot be {@code null}
         * @return the declared transformation, never {@code null}
         * @throws NullPointerException if any argument is {@code null}
         * @see #transform(Class, BiFunction)
         */
        public <T, U> Declaration transform(Class<T> inputType,
                                            Function<T, @Nullable U> mapper) {
            requireNonNull(inputType, "inputType may not be null");
            requireNonNull(mapper, "mapper may not be null");

            return transform(inputType, (T state, @Nullable ProcessingContext context) -> mapper.apply(state));
        }

        /**
         * Generic-type overload of {@link #transform(Class, BiFunction)}. Use this when {@code inputType} carries type
         * parameters (e.g. {@code Map<String, Object>}, {@code List<Foo>}), so the state is converted to the full
         * generic type before mapping.
         * <p>
         * The mapper sees the entity state alone; the position, timestamp and metadata of the snapshot are preserved.
         * It may drop the snapshot by returning {@code null}, in which case the entity is sourced in full. If it
         * throws, the failure is logged as a warning and the entity is sourced in full as well.
         *
         * @param <T>       the shape of the state before the transformation
         * @param <U>       the shape produced
         * @param inputType the {@link TypeReference} the state is converted to before mapping, cannot be {@code null}
         * @param mapper    the mapping function, cannot be {@code null}
         * @return the declared transformation, never {@code null}
         * @throws NullPointerException if any argument is {@code null}
         */
        public <T, U> Declaration transform(TypeReference<T> inputType,
                                            BiFunction<T, @Nullable ProcessingContext, @Nullable U> mapper) {
            return new Declaration(new MappingSnapshotTransformation<>(
                    source, aggregateBased, converter, target,
                    DeclaredInputType.of(requireNonNull(inputType, "inputType may not be null")),
                    requireNonNull(mapper, "mapper may not be null")
            ));
        }

        /**
         * Context-free variant of {@link #transform(TypeReference, BiFunction)}. Use this when {@code inputType}
         * carries type parameters (e.g. {@code Map<String, Object>}, {@code List<Foo>}) and the mapper has no use for
         * the {@link ProcessingContext}.
         *
         * @param <T>       the shape of the state before the transformation
         * @param <U>       the shape produced
         * @param inputType the {@link TypeReference} the state is converted to before mapping, cannot be {@code null}
         * @param mapper    the mapping function, cannot be {@code null}
         * @return the declared transformation, never {@code null}
         * @throws NullPointerException if any argument is {@code null}
         */
        public <T, U> Declaration transform(TypeReference<T> inputType, Function<T, @Nullable U> mapper) {
            requireNonNull(inputType, "inputType may not be null");
            requireNonNull(mapper, "mapper may not be null");

            return transform(inputType, (T state, @Nullable ProcessingContext context) -> mapper.apply(state));
        }
    }

    /**
     * A declared snapshot transformation, to be registered with a {@link SnapshotTransformerChain}.
     */
    final class Declaration implements SnapshotTransformation {

        private final List<SnapshotTransformationStep> steps;

        private Declaration(SnapshotTransformationStep step) {
            this.steps = List.of(step);
        }

        /*
         * Returns the steps this declaration consists of, in the order a snapshot passes through them.
         */
        List<SnapshotTransformationStep> steps() {
            return steps;
        }

        @Override
        public String toString() {
            return steps.size() == 1 ? steps.getFirst().toString() : steps.toString();
        }
    }

    private static VersionedType withVersion(VersionedType source, String version) {
        VersionedType target = VersionedType.of(source.qualifiedName(),
                                                requireNonNull(version, "version may not be null"));

        if (target.equals(source)) {
            throw new IllegalArgumentException(
                    "A transformation must change the version, but it already is: " + source
            );
        }

        return target;
    }

    private static VersionedType renameTarget(VersionedType source, VersionedType target) {
        requireNonNull(target, "target may not be null");

        if (target.equals(source)) {
            throw new IllegalArgumentException(
                    "A transformation must change the identity, but it already is: " + source
            );
        }

        return target;
    }
}

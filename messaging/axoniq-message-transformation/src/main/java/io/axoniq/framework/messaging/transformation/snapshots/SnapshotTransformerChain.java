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
import org.axonframework.common.infra.DescribableComponent;
import org.axonframework.conversion.Converter;
import org.axonframework.conversion.GeneralConverter;
import org.axonframework.eventsourcing.snapshot.api.SnapshotQuery;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.jspecify.annotations.Nullable;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static java.util.Objects.requireNonNull;

/**
 * The registered {@link SnapshotTransformation snapshot transformations} of an application, used to find and transform
 * snapshots stored under a name or version an entity is no longer declared with.
 * <p>
 * When an entity is sourced, the chain widens the snapshot lookup: it resolves backward from the entity's current type
 * to every identity a snapshot may still be stored at, so they can all be looked up at once. A snapshot found at one of
 * them is then transformed forward into the current type, through every registered transformation on the way.
 * <p>
 * Registering this chain as a component enables snapshot transformation:
 * <pre>{@code
 * configurer.componentRegistry(registry -> registry.registerComponent(
 *         SnapshotTransformerChain.class,
 *         config -> SnapshotTransformerChain.builder()
 *                                           .register(toVersion2)
 *                                           .register(toLedger)
 *                                           .build()
 * ));
 * }</pre>
 *
 * @author John Hendrikx
 * @since 5.4.3
 */
public final class SnapshotTransformerChain implements DescribableComponent {

    private final List<SnapshotTransformation> transformations;
    private final Map<VersionedType, SnapshotTransformationStep> stepsBySource;
    private final Map<VersionedType, SnapshotTransformationStep> aggregateBasedStepsBySource;
    private final Map<VersionedType, List<SnapshotTransformationStep>> stepsByTarget;
    private final Map<VersionedType, WidenedLookup> widenedLookups = new ConcurrentHashMap<>();

    private SnapshotTransformerChain(Builder builder) {
        this.transformations = List.copyOf(builder.transformations);
        this.stepsBySource = Map.copyOf(builder.stepsBySource);
        this.aggregateBasedStepsBySource = Map.copyOf(builder.aggregateBasedStepsBySource);

        Map<VersionedType, List<SnapshotTransformationStep>> byTarget = new HashMap<>();

        for (SnapshotTransformationStep step : builder.steps) {
            byTarget.computeIfAbsent(step.target(), k -> new ArrayList<>()).add(step);
        }

        this.stepsByTarget = byTarget;
    }

    /**
     * Creates a builder to register transformations with.
     *
     * @return a new builder, never {@code null}
     */
    public static Builder builder() {
        return new Builder();
    }

    /*
     * Returns the queries to look a snapshot of the given current type up under, in addition to the current type
     * itself, and the aggregate-based snapshot to look up when none of them has one. Queries are ordered by their
     * distance from the current type along the declared transformations, nearest first.
     */
    WidenedLookup widen(VersionedType currentType) {
        return widenedLookups.computeIfAbsent(currentType, this::resolveBackward);
    }

    /*
     * Transforms the state of a snapshot found at the given type forward into the given type. Returns null when no
     * declared transformation leads from one to the other, or when a mapper on the way drops the snapshot. The state is
     * read with the general converter unless the transformation it enters at declares the converter it is stored with.
     */
    @Nullable Object transform(VersionedType fromType,
                               boolean aggregateBased,
                               Object state,
                               VersionedType toType,
                               GeneralConverter generalConverter,
                               @Nullable ProcessingContext context) {
        Map<VersionedType, SnapshotTransformationStep> bySource =
                aggregateBased ? aggregateBasedStepsBySource : stepsBySource;
        SnapshotTransformationStep step = bySource.get(fromType);
        Object transformed = state;
        Converter converter = step instanceof MappingSnapshotTransformation<?, ?> mapping && mapping.converter() != null
                ? mapping.converter()
                : generalConverter;

        while (step != null) {
            transformed = switch (step) {
                case MappingSnapshotTransformation<?, ?> mapping -> mapping.apply(transformed, converter, context);
                case RenameSnapshotTransformation rename -> rename.apply(transformed);
            };

            if (transformed == null) {
                return null;
            }

            VersionedType stepTarget = step.target();

            if (stepTarget.equals(toType)) {
                return transformed;
            }

            step = stepsBySource.get(stepTarget);
            converter = generalConverter;
        }

        return null;
    }

    private WidenedLookup resolveBackward(VersionedType currentType) {
        Set<VersionedType> visited = new HashSet<>(Set.of(currentType));
        Deque<VersionedType> queue = new ArrayDeque<>(List.of(currentType));
        List<SnapshotQuery> queries = new ArrayList<>();
        Map<QualifiedName, Set<String>> aggregateBasedVersionsByName = new LinkedHashMap<>();

        while (!queue.isEmpty()) {
            for (SnapshotTransformationStep step : stepsByTarget.getOrDefault(queue.removeFirst(), List.of())) {
                VersionedType source = step.source();

                if (isAggregateBased(step)) {
                    aggregateBasedVersionsByName.computeIfAbsent(source.qualifiedName(), k -> new LinkedHashSet<>())
                                                .add(source.version());
                }
                else if (visited.add(source)) {
                    queries.add(new SnapshotQuery(source.qualifiedName(), Set.of(source.version())));
                    queue.addLast(source);
                }
            }
        }

        if (aggregateBasedVersionsByName.size() > 1) {
            throw new ChainConfigurationException(
                    "Snapshots of " + currentType + " can be transformed from aggregate-based snapshots of several "
                            + "payload types, but only one can be looked up: " + aggregateBasedVersionsByName.keySet()
            );
        }

        /*
         * A store reports an aggregate-based snapshot under its payload type and revision. When those coincide with an
         * identity a snapshot of this type may be stored at, a snapshot found under it cannot be told apart.
         */

        for (Map.Entry<QualifiedName, Set<String>> entry : aggregateBasedVersionsByName.entrySet()) {
            for (String version : entry.getValue()) {
                VersionedType aggregateBasedIdentity = VersionedType.of(entry.getKey(), version);

                if (visited.contains(aggregateBasedIdentity)) {
                    throw new ChainConfigurationException(
                            "The aggregate-based snapshot identity " + aggregateBasedIdentity + " coincides with a "
                                    + "snapshot identity of " + currentType + ", so a snapshot found under it is "
                                    + "ambiguous"
                    );
                }
            }
        }

        return new WidenedLookup(List.copyOf(queries), aggregateBasedQueryOf(aggregateBasedVersionsByName));
    }

    /*
     * Returns the query for the aggregate-based snapshot of the given payload type and its acceptable revisions, or
     * null when there is none. The given map holds at most one payload type.
     */
    private static @Nullable SnapshotQuery aggregateBasedQueryOf(Map<QualifiedName, Set<String>> versionsByName) {
        return versionsByName.entrySet()
                             .stream()
                             .findFirst()
                             .map(entry -> new SnapshotQuery(entry.getKey(), entry.getValue()))
                             .orElse(null);
    }

    private static boolean isAggregateBased(SnapshotTransformationStep step) {
        return step instanceof MappingSnapshotTransformation<?, ?> mapping && mapping.aggregateBased();
    }

    @Override
    public void describeTo(ComponentDescriptor descriptor) {
        descriptor.describeProperty("transformations", transformations);
    }

    @Override
    public String toString() {
        return "SnapshotTransformerChain" + transformations;
    }

    /*
     * The result of resolving backward from a current type: the further queries to look a snapshot up under, and
     * the aggregate-based snapshot to look up, if any.
     */
    record WidenedLookup(List<SnapshotQuery> queries, @Nullable SnapshotQuery aggregateBasedQuery) {
    }

    /**
     * Builder registering the {@link SnapshotTransformation transformations} of a {@link SnapshotTransformerChain}.
     */
    public static final class Builder {

        private final List<SnapshotTransformation> transformations = new ArrayList<>();
        private final Set<SnapshotTransformationStep> steps = Collections.newSetFromMap(new LinkedHashMap<>());
        private final Map<VersionedType, SnapshotTransformationStep> stepsBySource = new HashMap<>();
        private final Map<VersionedType, SnapshotTransformationStep> aggregateBasedStepsBySource = new HashMap<>();

        private Builder() {
        }

        /**
         * Registers the given {@code transformation}. Registering the same transformation more than once has no
         * further effect.
         *
         * @param transformation the transformation to register, cannot be {@code null}
         * @return this builder, for chaining
         * @throws NullPointerException        if {@code transformation} is {@code null}
         * @throws ChainConfigurationException if the transformation transforms snapshots from an identity another
         *                                     registered transformation already transforms from
         */
        public Builder register(SnapshotTransformation transformation) {
            requireNonNull(transformation, "transformation may not be null");
            transformations.add(transformation);

            switch (transformation) {
                case SnapshotTransformation.Declaration declaration ->
                        declaration.steps().forEach(this::registerStep);
            }

            return this;
        }

        /**
         * Builds the chain.
         *
         * @return the chain, never {@code null}
         * @throws ChainConfigurationException if the registered transformations form a cycle, if any identity can be
         *                                     transformed from Axon Framework 4 snapshots of more than one payload
         *                                     type, or if the payload type and revision of such a snapshot coincide
         *                                     with an identity a snapshot of the same type may be stored at
         */
        public SnapshotTransformerChain build() {
            rejectCycles();

            SnapshotTransformerChain chain = new SnapshotTransformerChain(this);

            /*
             * Resolving the lookup of every target validates the transformations now, rather than on the first load of
             * an affected entity. The resolved lookups are cached as well.
             */

            for (SnapshotTransformationStep step : steps) {
                chain.widen(step.target());
            }

            return chain;
        }

        private void registerStep(SnapshotTransformationStep step) {
            if (!steps.add(step)) {
                return;
            }

            Map<VersionedType, SnapshotTransformationStep> bySource =
                    isAggregateBased(step) ? aggregateBasedStepsBySource : stepsBySource;
            SnapshotTransformationStep existing = bySource.putIfAbsent(step.source(), step);

            if (existing != null) {
                throw new ChainConfigurationException(
                        "Snapshots stored as " + step.source() + " can only be transformed by one transformation, "
                                + "but are transformed by both [" + existing + "] and [" + step + "]"
                );
            }
        }

        private void rejectCycles() {
            for (VersionedType start : stepsBySource.keySet()) {
                Set<VersionedType> seen = new HashSet<>(Set.of(start));

                for (SnapshotTransformationStep step = stepsBySource.get(start);
                     step != null;
                     step = stepsBySource.get(step.target())) {
                    if (!seen.add(step.target())) {
                        throw new ChainConfigurationException(
                                "The registered snapshot transformations form a cycle through " + step.target()
                        );
                    }
                }
            }
        }
    }
}

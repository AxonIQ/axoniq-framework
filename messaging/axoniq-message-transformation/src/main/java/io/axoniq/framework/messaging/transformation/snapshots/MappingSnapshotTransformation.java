/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.snapshots;

import io.axoniq.framework.messaging.transformation.DeclaredInputType;
import org.axonframework.conversion.Converter;
import org.axonframework.messaging.core.VersionedType;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.jspecify.annotations.Nullable;

import java.util.function.BiFunction;

/**
 * A step of a {@link SnapshotTransformation} mapping the state of a snapshot stored at its {@link #source()} into the
 * shape of its {@link #target()}.
 * <p>
 * It may declare the {@link #converter()} its source is stored with, and may start from an
 * {@link #aggregateBased() aggregate-based} snapshot.
 *
 * @param source         the identity this step transforms a snapshot from
 * @param aggregateBased whether the source is an aggregate-based snapshot
 * @param converter      the converter the source is stored with, or {@code null} for the application's current one
 * @param target         the identity this step transforms a snapshot to
 * @param inputType      the declared input type, preserving any generic parameters, the state is converted to before
 *                       mapping
 * @param mapper         the mapping function, returning {@code null} to drop the snapshot
 * @param <T>            the shape of the state before mapping
 * @param <U>            the shape produced
 * @author John Hendrikx
 * @since 5.4.3
 */
record MappingSnapshotTransformation<T, U>(
        VersionedType source,
        boolean aggregateBased,
        @Nullable Converter converter,
        VersionedType target,
        DeclaredInputType<T> inputType,
        BiFunction<T, @Nullable ProcessingContext, @Nullable U> mapper
) implements SnapshotTransformationStep {

    /*
     * Maps the given state, converting it to the input type first when it is not already an instance of its raw
     * class. Returns null when the mapper drops the snapshot. Throws an IllegalStateException when the converter
     * resolves the state to null, which the snapshot store treats as a snapshot that cannot be transformed.
     */
    @Nullable
    Object apply(Object state,
                 Converter converter,
                 @Nullable ProcessingContext context) {
        T input = inputType.resolve(
                state,
                type -> converter.convert(state, type),
                () -> "Converter resolved the stored state to null for declared input type %s. Snapshot stored as: %s."
                        .formatted(inputType.type().getTypeName(), source)
        );

        return mapper.apply(input, context);
    }

    @Override
    public String toString() {
        return "MappingSnapshotTransformation{from=" + source
                + ", to=" + target
                + ", inputType=" + inputType.type().getTypeName()
                + ", aggregateBased=" + aggregateBased
                + '}';
    }
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation;

import org.axonframework.common.TypeReference;
import org.axonframework.common.annotation.Internal;
import org.jspecify.annotations.Nullable;

import java.lang.reflect.Type;
import java.util.function.Function;
import java.util.function.Supplier;

import static java.util.Objects.requireNonNull;

/**
 * The input type a transformation declares for its mapper, resolving a stored value to that type.
 * <p>
 * It is shared by event and snapshot transformations so both declare a {@link Class} or {@link TypeReference} input
 * type, and both convert a stored value to it the same way: a value that already is an instance of the
 * {@link #rawClass() raw class} is used as is, any other is converted to the full {@link #type() declared type}, so
 * generic parameters are preserved.
 *
 * @param <T>      the declared input type
 * @param type     the declared type, preserving any generic parameters
 * @param rawClass the raw class of {@code type}
 * @author Laura Devriendt
 * @since 5.3.0
 */
@Internal
public record DeclaredInputType<T>(
        Type type,
        Class<T> rawClass
) {

    /**
     * Creates a declared input type from the given {@link TypeReference}.
     *
     * @param <T>       the declared input type
     * @param inputType the reference to the declared type
     * @return a {@code DeclaredInputType} for {@code inputType}
     * @throws NullPointerException if {@code inputType} is {@code null}
     */
    public static <T> DeclaredInputType<T> of(TypeReference<T> inputType) {
        requireNonNull(inputType, "inputType may not be null");
        return new DeclaredInputType<>(inputType.getType(), inputType.getTypeAsClass());
    }

    /**
     * Returns the given {@code value} typed as {@code T}, converting it with the given {@code converter} when it is not
     * already an instance of the {@link #rawClass() raw class}.
     *
     * @param value             the stored value to resolve
     * @param converter         converts the value to the declared {@link #type() type}
     * @param nullResultMessage describes the failure when the converter resolves the value to {@code null}
     * @return the value typed as {@code T}
     * @throws IllegalStateException if the converter resolves the value to {@code null}
     */
    public T resolve(Object value, Function<Type, @Nullable T> converter, Supplier<String> nullResultMessage) {
        if (rawClass.isInstance(value)) {
            return rawClass.cast(value);
        }
        T converted = converter.apply(type);
        if (converted == null) {
            throw new IllegalStateException(nullResultMessage.get());
        }
        return converted;
    }
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.deadline;

import org.axonframework.common.util.AxonFramework4;
import org.axonframework.common.util.AxonFramework4.Flavor;
import org.axonframework.messaging.ScopeDescriptor;
import org.axonframework.modelling.command.AggregateScopeDescriptor;
import org.axonframework.modelling.saga.SagaScopeDescriptor;
import org.junit.jupiter.params.provider.*;

import java.util.Arrays;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Creates the deadline messages and scope descriptors of Axon Framework 4.13.2 through {@link AxonFramework4}, for the
 * tests validating that Axon Framework 4 and Axon Framework 5 read each other's stored deadlines.
 *
 * @author Jakob Hatzl
 */
public final class AxonFramework4Deadlines {

    private AxonFramework4Deadlines() {
    }

    /**
     * Creates an Axon Framework 4 {@code GenericDeadlineMessage}.
     *
     * @param axonFramework4 the access to Axon Framework 4's classes
     * @param deadlineName   the name of the deadline
     * @param payload        the payload, from the test class path
     * @param metadata       the metadata, which may hold values of any type
     * @return the deadline message
     */
    public static Object deadlineMessage(AxonFramework4 axonFramework4,
                                         String deadlineName,
                                         Object payload,
                                         Map<String, ?> metadata) {
        return axonFramework4.create("org.axonframework.deadline.GenericDeadlineMessage",
                                     deadlineName, payload, metadata);
    }

    /**
     * Creates an Axon Framework 4 {@code SagaScopeDescriptor}.
     *
     * @param axonFramework4 the access to Axon Framework 4's classes
     * @param type           the type of the Saga
     * @param identifier     the identifier of the Saga
     * @return the scope descriptor
     */
    public static Object sagaScope(AxonFramework4 axonFramework4, String type, Object identifier) {
        return axonFramework4.create("org.axonframework.modelling.saga.SagaScopeDescriptor", type, identifier);
    }

    /**
     * Creates an Axon Framework 4 {@code AggregateScopeDescriptor}.
     *
     * @param axonFramework4 the access to Axon Framework 4's classes
     * @param type           the type of the aggregate
     * @param identifier     the identifier of the aggregate
     * @return the scope descriptor
     */
    public static Object aggregateScope(AxonFramework4 axonFramework4, String type, Object identifier) {
        return axonFramework4.create("org.axonframework.modelling.command.AggregateScopeDescriptor", type, identifier);
    }

    /**
     * Returns each {@link Flavor} with each {@link CompatScope}.
     *
     * @return the combinations, as arguments of a parameterized test
     */
    public static Stream<Arguments> flavorsAndScopes() {
        return Arrays.stream(Flavor.values())
                     .flatMap(flavor -> Arrays.stream(CompatScope.values())
                                              .map(scope -> Arguments.of(flavor, scope)));
    }

    /**
     * The scopes a deadline can be scheduled for, in both versions.
     */
    public enum CompatScope {

        /**
         * A Saga scope.
         */
        SAGA {
            @Override
            public ScopeDescriptor axonFramework5() {
                return new SagaScopeDescriptor("MySaga", "sagaId");
            }

            @Override
            public Object axonFramework4(AxonFramework4 axonFramework4) {
                return sagaScope(axonFramework4, "MySaga", "sagaId");
            }
        },
        /**
         * An aggregate scope.
         */
        AGGREGATE {
            @Override
            public ScopeDescriptor axonFramework5() {
                return new AggregateScopeDescriptor("MyAggregate", "aggregateId");
            }

            @Override
            public Object axonFramework4(AxonFramework4 axonFramework4) {
                return aggregateScope(axonFramework4, "MyAggregate", "aggregateId");
            }
        };

        /**
         * Creates the Axon Framework 5 scope descriptor of this scope.
         *
         * @return the scope descriptor
         */
        public abstract ScopeDescriptor axonFramework5();

        /**
         * Creates the Axon Framework 4 scope descriptor of this scope.
         *
         * @param axonFramework4 the access to Axon Framework 4's classes
         * @return the scope descriptor
         */
        public abstract Object axonFramework4(AxonFramework4 axonFramework4);

        /**
         * Asserts that the given Axon Framework 4 scope descriptor equals this scope.
         *
         * @param axonFramework4 the access to Axon Framework 4's classes
         * @param af4Scope       the Axon Framework 4 scope descriptor to check
         */
        public void assertAxonFramework4Scope(AxonFramework4 axonFramework4, Object af4Scope) {
            assertThat(af4Scope.getClass().getName()).isEqualTo(axonFramework5().getClass().getName());
            assertThat(af4Scope).isEqualTo(axonFramework4(axonFramework4));
        }
    }
}

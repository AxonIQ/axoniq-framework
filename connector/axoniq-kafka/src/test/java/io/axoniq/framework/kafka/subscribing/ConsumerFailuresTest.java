/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.FencedInstanceIdException;
import org.apache.kafka.common.errors.GroupAuthorizationException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidGroupIdException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SecurityDisabledException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.UnsupportedVersionException;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class ConsumerFailuresTest {

    private static final String UNRESOLVABLE_SERVERS =
            "No resolvable bootstrap urls given in bootstrap.servers";

    @Nested
    class IsPermanent {

        static Stream<Throwable> permanentFailures() {
            return Stream.of(
                    new ConfigException("Invalid value not-a-number for configuration session.timeout.ms"),
                    new InvalidConfigurationException("invalid"),
                    new SaslAuthenticationException("wrong password"),
                    new GroupAuthorizationException("not authorized"),
                    new UnsupportedVersionException("unsupported"),
                    new InvalidTopicException("invalid topic"),
                    new InvalidGroupIdException("invalid group"),
                    new SecurityDisabledException("security disabled")
            );
        }

        @ParameterizedTest
        @MethodSource("permanentFailures")
        void failuresThatRetryingCannotResolveArePermanent(Throwable failure) {
            // when / then
            assertThat(ConsumerFailures.isPermanent(failure)).isTrue();
        }

        @Test
        void aPermanentCauseMakesTheFailurePermanent() {
            // given - the KafkaConsumer constructor wraps what fails in a KafkaException
            Throwable failure = new KafkaException("Failed to construct kafka consumer",
                                                   new ConfigException("Invalid value"));

            // when / then
            assertThat(ConsumerFailures.isPermanent(failure)).isTrue();
        }

        static Stream<Throwable> transientFailures() {
            return Stream.of(
                    new TimeoutException("timed out"),
                    new DisconnectException("disconnected"),
                    new KafkaException("broker unavailable"),
                    new IllegalStateException("something else")
            );
        }

        @ParameterizedTest
        @MethodSource("transientFailures")
        void otherFailuresAreNotPermanent(Throwable failure) {
            // when / then
            assertThat(ConsumerFailures.isPermanent(failure)).isFalse();
        }

        @Test
        void bootstrapServersThatDoNotResolveAreNotPermanent() {
            // given - DNS may not know the servers yet, while the cluster starts alongside the application
            Throwable failure = new ConfigException(UNRESOLVABLE_SERVERS);

            // when / then
            assertThat(ConsumerFailures.isPermanent(failure)).isFalse();
        }

        @Test
        void bootstrapServersThatDoNotResolveAreNotPermanentWhenWrapped() {
            // given
            Throwable failure = new KafkaException("Failed to construct kafka consumer",
                                                   new ConfigException(UNRESOLVABLE_SERVERS));

            // when / then
            assertThat(ConsumerFailures.isPermanent(failure)).isFalse();
        }
    }

    @Nested
    class IsFenced {

        @Test
        void aFencedInstanceIdentifierIsFenced() {
            // when / then
            assertThat(ConsumerFailures.isFenced(new FencedInstanceIdException("fenced"))).isTrue();
        }

        @Test
        void aFencedInstanceIdentifierAmongTheCausesIsFenced() {
            // given
            Throwable failure = new KafkaException("commit failed", new FencedInstanceIdException("fenced"));

            // when / then
            assertThat(ConsumerFailures.isFenced(failure)).isTrue();
        }

        @Test
        void otherFailuresAreNotFenced() {
            // when / then
            assertThat(ConsumerFailures.isFenced(new ProducerFencedException("producer fenced"))).isFalse();
            assertThat(ConsumerFailures.isFenced(new KafkaException("other", new TimeoutException("t")))).isFalse();
        }
    }
}

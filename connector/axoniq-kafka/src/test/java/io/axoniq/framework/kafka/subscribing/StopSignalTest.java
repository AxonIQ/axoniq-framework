/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;

class StopSignalTest {

    private static final Duration LONG = Duration.ofMinutes(5);

    private final StopSignal testSubject = new StopSignal();

    @Nested
    class Remaining {

        @Test
        void isTheCapUntilTheStopIsRequested() {
            // when / then
            assertThat(testSubject.remaining(Duration.ofSeconds(7))).isEqualTo(Duration.ofSeconds(7));
        }

        @Test
        void isTheTimeUntilTheDeadlineOnceTheStopIsRequested() {
            // given
            testSubject.request(Duration.ofMinutes(1));

            // when
            Duration remaining = testSubject.remaining(Duration.ofHours(1));

            // then
            assertThat(remaining).isLessThanOrEqualTo(Duration.ofMinutes(1))
                                 .isGreaterThan(Duration.ofSeconds(50));
        }

        @Test
        void isAtMostTheCap() {
            // given
            testSubject.request(Duration.ofHours(1));

            // when / then
            assertThat(testSubject.remaining(Duration.ofSeconds(7))).isEqualTo(Duration.ofSeconds(7));
        }

        @Test
        void isZeroOncePastTheDeadline() {
            // given
            testSubject.request(Duration.ZERO);

            // when / then
            assertThat(testSubject.remaining(Duration.ofSeconds(7))).isZero();
        }

        @Test
        void onlyTheFirstRequestSetsTheDeadline() {
            // given
            testSubject.request(Duration.ZERO);

            // when
            testSubject.request(Duration.ofHours(1));

            // then
            assertThat(testSubject.remaining(Duration.ofSeconds(7))).isZero();
        }
    }

    @Nested
    class RemainingBeyondDeadline {

        @Test
        void isTheExtensionUntilTheStopIsRequested() {
            // when / then
            assertThat(testSubject.remainingBeyondDeadline(Duration.ofSeconds(5))).isEqualTo(Duration.ofSeconds(5));
        }

        @Test
        void isTheTimeUntilTheExtendedDeadlineOnceTheStopIsRequested() {
            // given
            testSubject.request(Duration.ZERO);

            // when
            Duration remaining = testSubject.remainingBeyondDeadline(Duration.ofMinutes(1));

            // then
            assertThat(remaining).isLessThanOrEqualTo(Duration.ofMinutes(1))
                                 .isGreaterThan(Duration.ofSeconds(50));
        }

        @Test
        void isAtMostTheExtension() {
            // given
            testSubject.request(Duration.ofHours(1));

            // when / then
            assertThat(testSubject.remainingBeyondDeadline(Duration.ofSeconds(5))).isEqualTo(Duration.ofSeconds(5));
        }
    }

    @Nested
    class Await {

        @Test
        void returnsTrueForACompletedFuture() {
            // when / then
            assertThat(testSubject.await(CompletableFuture.completedFuture("done"), LONG)).isTrue();
        }

        @Test
        void returnsTrueForAFutureThatCompletedExceptionally() {
            // when / then
            assertThat(testSubject.await(CompletableFuture.failedFuture(new IllegalStateException("failed")), LONG))
                    .isTrue();
        }

        @Test
        void returnsTrueOnceTheFutureCompletesWhileWaiting() {
            // given
            CompletableFuture<String> future = new CompletableFuture<>();
            CompletableFuture<Boolean> awaited = CompletableFuture.supplyAsync(() -> testSubject.await(future, LONG));

            // when
            future.complete("done");

            // then
            assertThat(awaited).succeedsWithin(Duration.ofSeconds(5)).isEqualTo(true);
        }

        @Test
        void returnsFalseWhenTheTimeoutExpires() {
            // when / then
            assertThat(testSubject.await(new CompletableFuture<>(), Duration.ofMillis(20))).isFalse();
        }

        @Test
        void returnsFalseRightAwayOncePastTheStopDeadline() {
            // given
            testSubject.request(Duration.ZERO);

            // when / then
            assertThat(testSubject.await(new CompletableFuture<>(), LONG)).isFalse();
        }

        @Test
        void aWaitThatBeganBeforeTheStopRequestEndsAtTheStopDeadline() {
            // given
            CompletableFuture<Boolean> awaited =
                    CompletableFuture.supplyAsync(() -> testSubject.await(new CompletableFuture<>(), LONG));

            // when
            testSubject.request(Duration.ZERO);

            // then
            assertThat(awaited).succeedsWithin(Duration.ofSeconds(5)).isEqualTo(false);
        }

        @Test
        void returnsFalseAndKeepsTheInterruptWhenInterrupted() {
            // given
            Thread.currentThread().interrupt();

            // when
            boolean completed = testSubject.await(new CompletableFuture<>(), LONG);

            // then - Thread.interrupted() clears the flag again for the next tests
            assertThat(completed).isFalse();
            assertThat(Thread.interrupted()).isTrue();
        }
    }
}

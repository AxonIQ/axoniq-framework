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

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test class validating that the {@link ShutdownBudget} matches the time limits that the public documentation of the
 * subscribable Kafka event source states.
 *
 * @author Allard Buijze
 */
class ShutdownBudgetTest {

    @Test
    void stoppingTakesAtMostTheRevocationTimeoutPlusFifteenSeconds() {
        // given
        Duration revocationTimeout = Duration.ofSeconds(7);

        // when
        Duration stopTimeout = ShutdownBudget.stopTimeout(revocationTimeout);

        // then
        assertThat(stopTimeout).isEqualTo(revocationTimeout.plusSeconds(15));
    }

    @Test
    void defaultDeadLetterMaxBlockIsTenSecondsAndFitsTheCommitTimeout() {
        // when / then
        assertThat(ShutdownBudget.DEAD_LETTER_MAX_BLOCK).isEqualTo(Duration.ofSeconds(10));
        assertThat(ShutdownBudget.DEAD_LETTER_MAX_BLOCK).isLessThanOrEqualTo(ShutdownBudget.COMMIT_TIMEOUT);
    }

    @Test
    void deadLetterAcknowledgementIsAwaitedForTwentySeconds() {
        // when / then
        assertThat(ShutdownBudget.DEAD_LETTER_ACK_TIMEOUT).isEqualTo(Duration.ofSeconds(20));
    }
}

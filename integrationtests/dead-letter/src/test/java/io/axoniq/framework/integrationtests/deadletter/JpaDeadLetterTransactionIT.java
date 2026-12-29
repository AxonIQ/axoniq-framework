/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.deadletter;

import io.axoniq.framework.messaging.eventhandling.deadletter.jpa.JpaSequencedDeadLetterQueue;

import java.util.stream.Stream;

/**
 * Runs the {@link AbstractDeadLetterTransactionIT} with the {@link JpaSequencedDeadLetterQueue}, which Spring Boot
 * chooses by default.
 *
 * @author Stefan Mirkovic
 */
class JpaDeadLetterTransactionIT extends AbstractDeadLetterTransactionIT {

    @Override
    protected Stream<Outcome> brokenOutcomes() {
        return Stream.of(Outcome.REFUSED,
                         Outcome.REFUSED_WHEN_FLUSHED,
                         Outcome.REFUSED_AND_HIDDEN,
                         Outcome.ROLLBACK_ONLY);
    }

    @Override
    protected long deadLettersOf(String sequenceIdentifier) {
        return count("select count(*) from dead_letter_entry where sequence_identifier = ?", sequenceIdentifier);
    }
}

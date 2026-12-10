/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.af4snapshots.af4;

import org.axonframework.modelling.command.AggregateLifecycle;
import org.axonframework.modelling.command.TargetAggregateIdentifier;

import java.util.concurrent.atomic.AtomicInteger;

/**
 * The commands of the Axon Framework 4 accounts, and a count of the events applied while sourcing them.
 * <p>
 * Each aggregate type has commands of its own, as a command is handled by a single aggregate type.
 *
 * @author John Hendrikx
 */
public final class Accounts {

    private static final AtomicInteger SOURCED = new AtomicInteger();

    private Accounts() {
    }

    /**
     * Records that an event was applied, counting it only while the aggregate is being sourced.
     */
    static void applied() {
        if (!AggregateLifecycle.isLive()) {
            SOURCED.incrementAndGet();
        }
    }

    /**
     * Returns the number of events applied while sourcing since the last call, and resets it.
     *
     * @return the number of events applied while sourcing
     */
    static int takeSourced() {
        return SOURCED.getAndSet(0);
    }

    public record OpenBankAccount(@TargetAggregateIdentifier String accountId) {
    }

    public record DepositIntoBankAccount(@TargetAggregateIdentifier String accountId, long amount) {
    }

    public record OpenSavingsAccount(@TargetAggregateIdentifier String accountId) {
    }

    public record DepositIntoSavingsAccount(@TargetAggregateIdentifier String accountId, long amount) {
    }

    public record OpenLoanAccount(@TargetAggregateIdentifier String accountId) {
    }

    public record DepositIntoLoanAccount(@TargetAggregateIdentifier String accountId, long amount) {
    }
}

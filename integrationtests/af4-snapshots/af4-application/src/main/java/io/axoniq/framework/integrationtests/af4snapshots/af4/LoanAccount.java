/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.af4snapshots.af4;

import io.axoniq.framework.integrationtests.af4snapshots.events.AccountOpened;
import io.axoniq.framework.integrationtests.af4snapshots.events.MoneyDeposited;
import org.axonframework.commandhandling.CommandHandler;
import org.axonframework.eventsourcing.EventSourcingHandler;
import org.axonframework.modelling.command.AggregateIdentifier;
import org.axonframework.serialization.Revision;

import static org.axonframework.modelling.command.AggregateLifecycle.apply;

/**
 * An Axon Framework 4 aggregate with revision {@code 2}, which the Axon Framework 5 side does not declare it can read.
 *
 * @author John Hendrikx
 */
@Revision("2")
public class LoanAccount {

    @AggregateIdentifier
    private String id;
    private long balance;

    LoanAccount() {
    }

    @CommandHandler
    public LoanAccount(Accounts.OpenLoanAccount command) {
        apply(new AccountOpened(command.accountId()));
    }

    @CommandHandler
    public long handle(Accounts.DepositIntoLoanAccount command) {
        apply(new MoneyDeposited(command.accountId(), command.amount()));

        return balance;
    }

    @EventSourcingHandler
    void on(AccountOpened event) {
        id = event.accountId();
        Accounts.applied();
    }

    @EventSourcingHandler
    void on(MoneyDeposited event) {
        balance += event.amount();
        Accounts.applied();
    }
}

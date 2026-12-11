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

import static org.axonframework.modelling.command.AggregateLifecycle.apply;

/**
 * An Axon Framework 4 aggregate without a revision, so its snapshots carry none either.
 *
 * @author John Hendrikx
 */
public class BankAccount {

    @AggregateIdentifier
    private String id;
    private long balance;

    BankAccount() {
    }

    @CommandHandler
    public BankAccount(Accounts.OpenBankAccount command) {
        apply(new AccountOpened(command.accountId()));
    }

    @CommandHandler
    public long handle(Accounts.DepositIntoBankAccount command) {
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

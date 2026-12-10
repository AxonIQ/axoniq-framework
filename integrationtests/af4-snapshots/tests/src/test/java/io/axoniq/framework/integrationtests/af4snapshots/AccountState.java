/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.af4snapshots;

/**
 * The state of an Axon Framework 5 account entity, sourced from the same events as an Axon Framework 4 aggregate.
 *
 * @author John Hendrikx
 */
sealed interface AccountState permits Af5BankAccount, Af5SavingsAccount, Af5LoanAccount {

    /**
     * Returns the identifier of the account.
     *
     * @return the identifier
     */
    String id();

    /**
     * Returns the balance of the account.
     *
     * @return the balance
     */
    long balance();
}

/**
 * The Axon Framework 5 counterpart of the Axon Framework 4 {@code BankAccount} aggregate.
 *
 * @param id      the identifier of the account
 * @param balance the balance of the account
 */
record Af5BankAccount(String id, long balance) implements AccountState {
}

/**
 * The Axon Framework 5 counterpart of the Axon Framework 4 {@code SavingsAccount} aggregate.
 *
 * @param id      the identifier of the account
 * @param balance the balance of the account
 */
record Af5SavingsAccount(String id, long balance) implements AccountState {
}

/**
 * The Axon Framework 5 counterpart of the Axon Framework 4 {@code LoanAccount} aggregate.
 *
 * @param id      the identifier of the account
 * @param balance the balance of the account
 */
record Af5LoanAccount(String id, long balance) implements AccountState {
}

/**
 * The fields of an Axon Framework 4 account aggregate, as its XStream snapshot holds them.
 */
final class LegacyAccount {

    String id;
    long balance;
}

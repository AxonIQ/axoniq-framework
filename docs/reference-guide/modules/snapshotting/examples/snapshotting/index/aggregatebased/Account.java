/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package snapshotting.index.aggregatebased;

/**
 * The Axon Framework 5 entity state, which is also the class of the Axon Framework 4 {@code BankAccount} aggregate.
 */
public class Account {

    public String id;
    public long balance;
}

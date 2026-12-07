/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.af4snapshots.events;

/**
 * Money was deposited into an account.
 *
 * @param accountId the identifier of the account
 * @param amount    the amount deposited
 * @author John Hendrikx
 */
public record MoneyDeposited(String accountId, long amount) {
}

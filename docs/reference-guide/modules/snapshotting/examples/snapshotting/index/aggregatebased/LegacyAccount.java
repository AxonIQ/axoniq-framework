/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package snapshotting.index.aggregatebased;

/**
 * The state of an Axon Framework 4 aggregate as it was serialized into its snapshots, in a shape that differs from
 * the entity that replaces it.
 */
public class LegacyAccount {

    public String id;
    public long balanceInCents;
}

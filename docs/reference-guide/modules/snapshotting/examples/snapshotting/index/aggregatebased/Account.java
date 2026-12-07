/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package snapshotting.index.aggregatebased;

/**
 * The Axon Framework 5 entity state the Axon Framework 4 snapshots are transformed into.
 */
public record Account(String id, long balance) {
}

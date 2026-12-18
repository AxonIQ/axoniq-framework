/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package snapshotting.index.snapshottransformation;

/**
 * State types shared by the snapshot transformation samples: the stored and current shapes of an account, and an
 * Axon Framework 4 order aggregate together with the smaller entities it is split into.
 */
final class SnapshotTransformationDomain {

    private SnapshotTransformationDomain() {
    }
}

record AccountV1(String id, long balanceInCents) {
}

record AccountV2(String id, long balance) {
}

record LegacyOrder(String orderId, String lines, String address) {
}

record OrderLines(String orderId, String lines) {
}

record Shipment(String orderId, String address) {
}

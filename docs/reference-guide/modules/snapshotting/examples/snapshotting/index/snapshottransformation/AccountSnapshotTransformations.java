/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package snapshotting.index.snapshottransformation;

// tag::account-chain[]

import io.axoniq.framework.messaging.transformation.snapshots.SnapshotTransformation;
import io.axoniq.framework.messaging.transformation.snapshots.SnapshotTransformerChain;
import org.axonframework.messaging.core.VersionedType;

public final class AccountSnapshotTransformations {

    public static SnapshotTransformerChain chain() {
        SnapshotTransformation.Declaration account1To2Transformer =
                SnapshotTransformation.from(VersionedType.of("account", "1.0.0"))
                                      .to("2.0.0")
                                      .transform(
                                              AccountV1.class,
                                              v1 -> new AccountV2(v1.id(), v1.balanceInCents() / 100)
                                      );
        SnapshotTransformation.Declaration accountToLedgeRename =
                SnapshotTransformation.rename(VersionedType.of("account", "2.0.0"),
                                              VersionedType.of("ledger", "2.0.0"));
        return SnapshotTransformerChain.builder()
                                       .register(account1To2Transformer)
                                       .register(accountToLedgeRename)
                                       .build();
    }
}
// end::account-chain[]

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package snapshotting.index.aggregatebased;

// tag::aggregate-based-chain[]
import com.thoughtworks.xstream.XStream;
import io.axoniq.framework.messaging.transformation.snapshots.SnapshotTransformation;
import io.axoniq.framework.messaging.transformation.snapshots.SnapshotTransformerChain;
import org.axonframework.conversion.xstream.XStreamConverter;
import org.axonframework.messaging.core.VersionedType;

public final class AggregateBasedSnapshotTransformations {

    public static SnapshotTransformerChain chain() {
        XStream xStream = new XStream();
        xStream.allowTypes(new Class<?>[]{LegacyAccount.class});
        xStream.alias("com.example.bank.BankAccount", LegacyAccount.class);

        SnapshotTransformation bankAccountToAccount =
                SnapshotTransformation.fromAggregateBased(VersionedType.of("com.example.bank.BankAccount", "0.0.0"))
                                      .storedBy(new XStreamConverter(xStream))
                                      .to(VersionedType.of("com.example.bank.Account", "1.0.0"))
                                      .transform(
                                              LegacyAccount.class,
                                              legacy -> new Account(legacy.id, legacy.balance)
                                      );

        return SnapshotTransformerChain.builder()
                                       .register(bankAccountToAccount)
                                       .build();
    }
}
// end::aggregate-based-chain[]

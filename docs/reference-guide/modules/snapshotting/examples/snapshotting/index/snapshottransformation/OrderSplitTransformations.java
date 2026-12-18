/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package snapshotting.index.snapshottransformation;

import io.axoniq.framework.messaging.transformation.snapshots.SnapshotTransformation;
import io.axoniq.framework.messaging.transformation.snapshots.SnapshotTransformerChain;
import org.axonframework.conversion.Converter;
import org.axonframework.messaging.core.VersionedType;

public final class OrderSplitTransformations {

    // tag::order-split[]
    public static SnapshotTransformerChain chain(Converter xStreamConverter) {
        VersionedType order = VersionedType.of("com.example.order.Order", "0.0.0");

        SnapshotTransformation.Declaration orderToOrderLinesTransformer =
                SnapshotTransformation.fromAggregateBased(order)
                                      .storedBy(xStreamConverter)
                                      .to(VersionedType.of("orderLines", "1.0.0"))
                                      .transform(
                                              LegacyOrder.class,
                                              legacy -> new OrderLines(legacy.orderId(), legacy.lines())
                                      );
        SnapshotTransformation.Declaration orderToShipmentTransformer =
                SnapshotTransformation.fromAggregateBased(order)
                                      .storedBy(xStreamConverter)
                                      .to(VersionedType.of("shipment", "1.0.0"))
                                      .transform(
                                              LegacyOrder.class,
                                              legacy -> new Shipment(legacy.orderId(), legacy.address())
                                      );
        return SnapshotTransformerChain.builder()
                                       .register(orderToOrderLinesTransformer)
                                       .register(orderToShipmentTransformer)
                                       .build();
    }
    // end::order-split[]
}

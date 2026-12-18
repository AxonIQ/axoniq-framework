/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package snapshotting.index.snapshottransformation;

import io.axoniq.framework.messaging.transformation.snapshots.SnapshotTransformerChain;
import org.axonframework.eventsourcing.configuration.EventSourcingConfigurer;

public class ComponentRegistration {

    public void register(EventSourcingConfigurer configurer) {
        // tag::register-declarative[]
        configurer.componentRegistry(
                registry -> registry.registerComponent(
                        SnapshotTransformerChain.class,
                        config -> AccountSnapshotTransformations.chain()
                )
        );
        // end::register-declarative[]
    }
}

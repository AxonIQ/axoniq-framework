/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.transformation.snapshots;

import org.axonframework.messaging.core.VersionedType;

/**
 * One step a {@link SnapshotTransformation.Declaration} consists of, transforming a snapshot stored at its
 * {@link #source()} to its {@link #target()}.
 *
 * @author John Hendrikx
 * @since 5.4.3
 */
sealed interface SnapshotTransformationStep permits RenameSnapshotTransformation, MappingSnapshotTransformation {

    /**
     * Returns the identity this step transforms a snapshot from.
     *
     * @return the source identity, never {@code null}
     */
    VersionedType source();

    /**
     * Returns the identity this step transforms a snapshot to.
     *
     * @return the target identity, never {@code null}
     */
    VersionedType target();
}

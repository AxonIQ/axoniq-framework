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
 * A step of a {@link SnapshotTransformation} renaming a snapshot stored at its {@link #source()} to its
 * {@link #target()}, carrying the state over untouched.
 * <p>
 * A rename never reads stored data, so it never declares a converter and never starts from an aggregate-based
 * snapshot.
 *
 * @param source the identity this step transforms a snapshot from
 * @param target the identity this step transforms a snapshot to
 * @author John Hendrikx
 * @since 5.4.3
 */
record RenameSnapshotTransformation(VersionedType source, VersionedType target)
        implements SnapshotTransformationStep {

    /*
     * Renames the given state, which leaves the state itself untouched; only the identity it is stored under changes.
     */
    Object apply(Object state) {
        return state;
    }

    @Override
    public String toString() {
        return "RenameSnapshotTransformation{from=" + source + ", to=" + target + '}';
    }
}

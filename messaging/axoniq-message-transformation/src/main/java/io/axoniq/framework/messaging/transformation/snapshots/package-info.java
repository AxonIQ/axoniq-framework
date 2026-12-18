/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

/**
 * Transformation of stored snapshots, transforming a snapshot taken under a name or version its payload is no longer
 * declared with into the current one, including aggregate-based snapshots such as those taken by Axon Framework 4.
 */
@NullMarked
package io.axoniq.framework.messaging.transformation.snapshots;

import org.jspecify.annotations.NullMarked;

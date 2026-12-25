/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

/**
 * Components that every part of the Kafka connector relies on: creating Kafka clients, choosing the topics to consume,
 * describing where a consumed record came from, and handling retention gaps.
 */
@NullMarked
package io.axoniq.framework.kafka.common;

import org.jspecify.annotations.NullMarked;

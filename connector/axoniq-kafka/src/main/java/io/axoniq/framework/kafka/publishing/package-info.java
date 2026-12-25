/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

/**
 * Publishing events to Kafka topics. A {@link io.axoniq.framework.kafka.publishing.KafkaEventSink} publishes only the
 * events given to it, typically by an event handler that reacts to an internal event.
 */
@NullMarked
package io.axoniq.framework.kafka.publishing;

import org.jspecify.annotations.NullMarked;

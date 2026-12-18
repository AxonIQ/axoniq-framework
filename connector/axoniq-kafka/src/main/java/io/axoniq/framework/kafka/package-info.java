/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

/**
 * Connects Axoniq Framework to Apache Kafka.
 * <p>
 * The {@code publishing} package publishes events to topics, {@code streaming} reads topics with pooled streaming
 * event processors, {@code subscribing} consumes topics in a consumer group with subscribing event processors, and
 * {@code configuration} registers sinks and sources as named components. The {@code codec} package defines how events
 * map to records, and {@code common} holds what all of them share.
 */
@NullMarked
package io.axoniq.framework.kafka;

import org.jspecify.annotations.NullMarked;

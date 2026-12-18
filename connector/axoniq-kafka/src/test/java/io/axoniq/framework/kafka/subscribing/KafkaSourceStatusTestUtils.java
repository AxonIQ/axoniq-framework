/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import java.util.List;

/**
 * Creates the {@link KafkaSourceStatus} values that only a {@link KafkaSubscribableEventSource} creates otherwise, for
 * tests outside the subscribing package.
 *
 * @author Allard Buijze
 */
public final class KafkaSourceStatusTestUtils {

    private KafkaSourceStatusTestUtils() {
    }

    /**
     * Returns the status of a source that stopped because of the given {@code cause}.
     */
    public static KafkaSourceStatus failed(Throwable cause) {
        return new KafkaSourceStatus.Failed(cause);
    }

    /**
     * Returns the status of a running source that does not progress on the given {@code stoppedPartitions}.
     */
    public static KafkaSourceStatus running(List<StoppedPartition> stoppedPartitions) {
        return new KafkaSourceStatus.Running(stoppedPartitions);
    }
}

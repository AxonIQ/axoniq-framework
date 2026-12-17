/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.common;

import org.axonframework.common.AxonConfigurationException;

import java.util.Arrays;
import java.util.Objects;
import java.util.Set;
import java.util.regex.Pattern;

import static org.axonframework.common.BuilderUtils.assertNonBlank;
import static org.axonframework.common.BuilderUtils.assertThat;

/**
 * The topics a Kafka event source consumes: either a fixed set of {@link Topics topics}, created with
 * {@link #topics(String...)}, or every topic whose name matches a {@link TopicPattern pattern}, created with
 * {@link #pattern(Pattern)}.
 * <p>
 * With a pattern, topics created later are picked up as well, once the source next refreshes its view of the
 * cluster.
 * <pre>{@code
 * TopicSubscription parcels = TopicSubscription.topics("parcels");
 * TopicSubscription allShipping = TopicSubscription.pattern(Pattern.compile("shipping\\..*"));
 * }</pre>
 *
 * @author Allard Buijze
 * @since 5.5.0
 */
public sealed interface TopicSubscription permits TopicSubscription.Topics, TopicSubscription.TopicPattern {

    /**
     * Returns a subscription to the given {@code topics}.
     *
     * @param topics the names of the topics to consume, at least one
     * @return a subscription to the given {@code topics}
     * @throws AxonConfigurationException if no topics are given, or a topic name is blank
     */
    static TopicSubscription topics(String... topics) {
        return new Topics(Set.copyOf(Arrays.asList(topics)));
    }

    /**
     * Returns a subscription to every topic whose name matches the given {@code pattern}.
     *
     * @param pattern the pattern that the names of the topics to consume match
     * @return a subscription to every topic whose name matches the given {@code pattern}
     */
    static TopicSubscription pattern(Pattern pattern) {
        return new TopicPattern(pattern);
    }

    /**
     * Tells whether this subscription includes the topic with the given {@code topic} name.
     *
     * @param topic the name of a topic
     * @return {@code true} if this subscription includes the topic, {@code false} otherwise
     */
    boolean includes(String topic);

    /**
     * A subscription to a fixed set of topics.
     *
     * @param names the names of the topics
     */
    record Topics(Set<String> names) implements TopicSubscription {

        /**
         * Compact constructor validating that at least one topic is given, and that no topic name is blank, such as
         * the empty name a trailing comma in a comma-separated list of topics yields.
         *
         * @param names the names of the topics
         * @throws AxonConfigurationException if no topics are given, or a topic name is blank
         */
        public Topics {
            names = Set.copyOf(Objects.requireNonNull(names, "The topic names must not be null."));
            assertThat(names, topics -> !topics.isEmpty(), "At least one topic is required.");
            for (String name : names) {
                assertNonBlank(name, "Topic names must not be blank, but got " + names + ".");
            }
        }

        @Override
        public boolean includes(String topic) {
            return names.contains(Objects.requireNonNull(topic, "The topic must not be null."));
        }
    }

    /**
     * A subscription to every topic whose name matches a pattern.
     *
     * @param pattern the pattern the topic names match
     */
    record TopicPattern(Pattern pattern) implements TopicSubscription {

        /**
         * Compact constructor validating that the pattern is not {@code null}.
         *
         * @param pattern the pattern the topic names match
         */
        public TopicPattern {
            Objects.requireNonNull(pattern, "The pattern must not be null.");
        }

        @Override
        public boolean includes(String topic) {
            return pattern.matcher(Objects.requireNonNull(topic, "The topic must not be null.")).matches();
        }
    }
}

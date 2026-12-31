/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.common.annotation.Internal;
import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;

import java.util.Objects;

/**
 * The range of segment keys a {@link Segment} owns, so a store finds the workflow instances of a segment with one range
 * query on an indexed column.
 * <p>
 * The segment key of a workflow id is its hash with the bits reversed, read as an unsigned number. Reversed, the ids a
 * segment {@link Segment#matches(Object) matches} form one contiguous range, and a split or a merge never changes a
 * key. Internal, because it is part of how a {@link WorkflowIndex} stores and selects its rows.
 *
 * @param lowestKey  the lowest segment key the segment owns
 * @param highestKey the highest segment key the segment owns
 * @author Stefan Dragisic
 * @since 5.5.0
 */
@Internal
public record SegmentKeyRange(long lowestKey, long highestKey) {

    private static final long HIGHEST_KEY = 0xFFFF_FFFFL;

    /**
     * Returns the segment key of the given workflow id.
     *
     * @param workflowId the identifier of the workflow instance
     * @return the segment key, between 0 and 2<sup>32</sup> - 1
     */
    public static long keyOf(String workflowId) {
        Objects.requireNonNull(workflowId, "The workflow id must not be null.");
        return Integer.toUnsignedLong(Integer.reverse(workflowId.hashCode()));
    }

    /**
     * Returns the range of segment keys the given segment owns.
     *
     * @param segment the segment to return the range of
     * @return the range holding the key of every workflow id the segment matches, and of no other
     */
    public static SegmentKeyRange of(Segment segment) {
        Objects.requireNonNull(segment, "The Segment must not be null.");
        long lowestKey = Integer.toUnsignedLong(Integer.reverse(segment.getSegmentId()));
        return new SegmentKeyRange(lowestKey, lowestKey + (HIGHEST_KEY >>> Integer.bitCount(segment.getMask())));
    }

    /**
     * Returns whether the given segment key lies in this range.
     *
     * @param segmentKey the segment key to test
     * @return {@code true} when the key lies between {@link #lowestKey()} and {@link #highestKey()}, both included
     */
    public boolean contains(long segmentKey) {
        return lowestKey <= segmentKey && segmentKey <= highestKey;
    }
}

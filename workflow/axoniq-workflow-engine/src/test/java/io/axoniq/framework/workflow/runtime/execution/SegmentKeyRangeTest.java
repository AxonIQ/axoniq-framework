/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */
package io.axoniq.framework.workflow.runtime.execution;

import org.axonframework.messaging.eventhandling.processing.streaming.segmenting.Segment;
import org.junit.jupiter.api.*;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies that a {@link SegmentKeyRange} selects exactly the workflow ids its {@link Segment} owns.
 *
 * @author Stefan Dragisic
 */
class SegmentKeyRangeTest {

    private static List<String> workflowIds() {
        // A fixed seed, so a failure names ids that fail again.
        var random = new Random(42);
        return Stream.generate(() -> "workflow-" + random.nextLong()).limit(2_000).toList();
    }

    @Nested
    class KeysOfASegment {

        @Test
        void theRootSegmentOwnsEveryKey() {
            // given
            var range = SegmentKeyRange.of(Segment.ROOT_SEGMENT);

            // when / then
            assertThat(range).isEqualTo(new SegmentKeyRange(0L, 0xFFFF_FFFFL));
            assertThat(workflowIds()).allSatisfy(
                    workflowId -> assertThat(range.contains(SegmentKeyRange.keyOf(workflowId))).isTrue()
            );
        }

        @Test
        void aRangeHoldsExactlyTheWorkflowIdsItsSegmentOwns() {
            // given -- 1, 2, 4, 8, 16, 32 and 64 segments
            var workflowIds = workflowIds();

            for (int splits = 0; splits <= 6; splits++) {
                for (Segment segment : Segment.splitBalanced(Segment.ROOT_SEGMENT, (1 << splits) - 1)) {
                    // when
                    var range = SegmentKeyRange.of(segment);

                    // then
                    assertThat(workflowIds).allSatisfy(
                            workflowId -> assertThat(range.contains(SegmentKeyRange.keyOf(workflowId)))
                                    .as("workflow id %s in %s", workflowId, segment)
                                    .isEqualTo(WorkflowSegmentOwnership.ownedBy(segment, workflowId))
                    );
                }
            }
        }

        @Test
        void theRangesOfAllSegmentsCoverEveryKeyOnce() {
            // given
            var segments = Segment.splitBalanced(Segment.ROOT_SEGMENT, 15);

            // when
            var ranges = segments.stream().map(SegmentKeyRange::of).toList();

            // then
            assertThat(workflowIds()).allSatisfy(workflowId -> assertThat(
                    ranges.stream().filter(range -> range.contains(SegmentKeyRange.keyOf(workflowId)))
            ).hasSize(1));
        }
    }

    @Nested
    class SplitAndMerge {

        @Test
        void aSplitHalvesTheRange() {
            // given
            var segment = Segment.splitBalanced(Segment.ROOT_SEGMENT, 3).get(2);
            var range = SegmentKeyRange.of(segment);

            // when
            var halves = Stream.of(segment.split()).map(SegmentKeyRange::of).toList();

            // then
            assertThat(halves.get(0).lowestKey()).isEqualTo(range.lowestKey());
            assertThat(halves.get(1).lowestKey()).isEqualTo(halves.get(0).highestKey() + 1);
            assertThat(halves.get(1).highestKey()).isEqualTo(range.highestKey());
        }

        @Test
        void aMergeJoinsTwoNeighbouringRanges() {
            // given
            var halves = Segment.splitBalanced(Segment.ROOT_SEGMENT, 3).get(1).split();

            // when
            var merged = SegmentKeyRange.of(halves[0].mergedWith(halves[1]));

            // then
            assertThat(merged).isEqualTo(new SegmentKeyRange(SegmentKeyRange.of(halves[0]).lowestKey(),
                                                             SegmentKeyRange.of(halves[1]).highestKey()));
        }

        @Test
        void theKeyOfAWorkflowIdDoesNotDependOnTheSegments() {
            // given
            var workflowId = "order-4711";

            // when
            var key = SegmentKeyRange.keyOf(workflowId);

            // then -- the same key selects the workflow under any number of segments
            for (int splits = 0; splits <= 6; splits++) {
                var owners = Segment.splitBalanced(Segment.ROOT_SEGMENT, (1 << splits) - 1)
                                    .stream()
                                    .filter(segment -> SegmentKeyRange.of(segment).contains(key))
                                    .toList();
                assertThat(owners).singleElement()
                                  .satisfies(owner -> assertThat(owner.matches(workflowId)).isTrue());
            }
        }
    }

    @Nested
    class UnbalancedSegmentTrees {

        private static final int[] EDGE_HASHES = {0, -1, 1, Integer.MIN_VALUE, Integer.MAX_VALUE};

        @Test
        void everyKeyIsOwnedByExactlyOneLiveSegmentWhileAutoscalingSplitsAndMerges() {
            // given -- split the largest segment or merge the smallest one, as autoscaling does, with a fixed seed
            var random = new Random(7);
            List<Segment> live = new ArrayList<>(List.of(Segment.ROOT_SEGMENT));
            var workflowIds = workflowIds();

            for (int step = 0; step < 500; step++) {
                // when
                if (live.size() < 2 || (live.size() < 64 && random.nextBoolean())) {
                    var largest = live.stream().min(Comparator.comparingInt(s -> Integer.bitCount(s.getMask())))
                                      .orElseThrow();
                    live.remove(largest);
                    live.addAll(List.of(largest.split()));
                } else {
                    var smallest = live.stream().max(Comparator.comparingInt(s -> Integer.bitCount(s.getMask())))
                                       .orElseThrow();
                    var partner = live.stream().filter(smallest::isMergeableWith).findFirst();
                    if (partner.isPresent()) {
                        live.remove(smallest);
                        live.remove(partner.get());
                        live.add(smallest.mergedWith(partner.get()));
                    }
                }

                // then
                var ranges = live.stream().map(SegmentKeyRange::of).toList();
                assertThat(ranges.stream().mapToLong(range -> range.highestKey() - range.lowestKey() + 1).sum())
                        .as("ranges cover the key space once at step %d: %s", step, live)
                        .isEqualTo(0x1_0000_0000L);
                for (String workflowId : workflowIds) {
                    long key = SegmentKeyRange.keyOf(workflowId);
                    assertThat(live.stream().filter(segment -> segment.matches(workflowId)))
                            .as("owners of %s at step %d", workflowId, step).hasSize(1);
                    assertThat(live.stream().filter(segment -> SegmentKeyRange.of(segment).contains(key)))
                            .as("ranges holding %s at step %d", workflowId, step)
                            .containsExactlyElementsOf(live.stream().filter(s -> s.matches(workflowId)).toList());
                }
                for (int hash : EDGE_HASHES) {
                    long key = Integer.toUnsignedLong(Integer.reverse(hash));
                    assertThat(live.stream().filter(segment -> SegmentKeyRange.of(segment).contains(key)))
                            .as("ranges holding hash %d at step %d", hash, step)
                            .containsExactlyElementsOf(live.stream().filter(s -> s.matches(hash)).toList());
                }
            }
        }
    }
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.kafka.subscribing;

import io.axoniq.framework.kafka.subscribing.PartitionState.Batch;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;

import java.util.Optional;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Test class validating the {@link PartitionState}: the offset it marks for commit, which never passes a record that
 * was not processed or skipped, and its batch, retry and stop transitions.
 *
 * @author Allard Buijze
 */
class PartitionStateTest {

    private static final TopicPartition PARTITION = new TopicPartition("orders", 0);
    private static final RuntimeException FAILURE = new IllegalStateException("handler failed");
    private static final Optional<Integer> NO_EPOCH = Optional.empty();

    private PartitionState testSubject;

    @BeforeEach
    void setUp() {
        testSubject = new PartitionState(PARTITION);
    }

    private OptionalLong pendingOffset() {
        return testSubject.takePendingCommit()
                          .map(offset -> OptionalLong.of(offset.offset()))
                          .orElse(OptionalLong.empty());
    }

    @Nested
    class CommittableOffset {

        @Test
        void hasNothingToCommitInitially() {
            // when / then
            assertThat(testSubject.takePendingCommit()).isEmpty();
        }

        @Test
        void commitsTheOffsetAfterTheProcessedRecordsOnce() {
            // given
            testSubject.processedBefore(5, NO_EPOCH);

            // when / then
            assertThat(pendingOffset()).hasValue(5);
            assertThat(testSubject.takePendingCommit()).isEmpty();
        }

        @Test
        void commitsTheOffsetWithTheLeaderEpochOfTheRecordBeforeIt() {
            // given
            testSubject.processedBefore(5, Optional.of(3));

            // when
            Optional<OffsetAndMetadata> commit = testSubject.takePendingCommit();

            // then
            assertThat(commit).hasValueSatisfying(offset -> {
                assertThat(offset.offset()).isEqualTo(5);
                assertThat(offset.leaderEpoch()).hasValue(3);
            });
        }

        @Test
        void commitsTheStartPositionWithoutLeaderEpoch() {
            // given
            testSubject.startsAt(42);

            // when
            Optional<OffsetAndMetadata> commit = testSubject.takePendingCommit();

            // then
            assertThat(commit).hasValueSatisfying(offset -> assertThat(offset.leaderEpoch()).isEmpty());
        }

        @Test
        void commitsOnlyTheLatestProgressSinceTheLastCommit() {
            // given
            testSubject.processedBefore(3, NO_EPOCH);
            testSubject.processedBefore(7, NO_EPOCH);

            // when / then
            assertThat(pendingOffset()).hasValue(7);
        }

        @Test
        void commitsTheOffsetAfterASkippedRecord() {
            // given
            testSubject.retrying(4, false, FAILURE, NO_EPOCH);
            testSubject.takePendingCommit();

            // when
            testSubject.movedTo(5, NO_EPOCH);

            // then
            assertThat(pendingOffset()).hasValue(5);
        }

        @Test
        void commitsTheOffsetOfTheRetriedRecordNotPastIt() {
            // given
            testSubject.processedBefore(3, NO_EPOCH);

            // when - records 3 and 4 were processed, record 5 failed
            testSubject.retrying(5, true, FAILURE, NO_EPOCH);

            // then
            assertThat(pendingOffset()).hasValue(5);
        }

        @Test
        void commitsTheOffsetOfTheRejectedRecordNotPastIt() {
            // when
            testSubject.rejectedAt(8, FAILURE, NO_EPOCH);

            // then
            assertThat(pendingOffset()).hasValue(8);
        }

        @Test
        void commitsNothingForARetentionGap() {
            // when
            testSubject.retentionGapAt(8, FAILURE);

            // then
            assertThat(testSubject.takePendingCommit()).isEmpty();
        }

        @Test
        void commitsTheStartPositionOfAPartitionWithoutCommittedOffset() {
            // when
            testSubject.startsAt(42);

            // then
            assertThat(pendingOffset()).hasValue(42);
        }

        @Test
        void discardedCommitIsNotCommitted() {
            // given
            testSubject.startsAt(42);

            // when
            testSubject.discardPendingCommit();

            // then
            assertThat(testSubject.takePendingCommit()).isEmpty();
        }
    }

    @Nested
    class Batches {

        @Test
        void startedBatchIsInFlight() {
            // when
            Batch batch = testSubject.startBatch();

            // then
            assertThat(testSubject.inFlight()).isSameAs(batch);
            assertThat(testSubject.isInFlight(batch)).isTrue();
            assertThat(batch.partition()).isEqualTo(PARTITION);
            assertThat(batch.state()).isSameAs(testSubject);
        }

        @Test
        void completedBatchIsNoLongerInFlight() {
            // given
            Batch batch = testSubject.startBatch();

            // when
            testSubject.completed();

            // then
            assertThat(testSubject.inFlight()).isNull();
            assertThat(testSubject.isInFlight(batch)).isFalse();
        }

        @Test
        void earlierBatchThatCompletesAfterALaterOneWasDispatchedIsNotInFlight() {
            // given
            Batch earlier = testSubject.startBatch();
            testSubject.completed();
            Batch later = testSubject.startBatch();

            // when / then
            assertThat(testSubject.isInFlight(earlier)).isFalse();
            assertThat(testSubject.isInFlight(later)).isTrue();
        }

        @Test
        void revokedPartitionCancelsItsBatchInFlight() {
            // given
            Batch batch = testSubject.startBatch();

            // when
            testSubject.cancelInFlight();

            // then
            assertThat(batch.cancelled()).isTrue();
        }

        @Test
        void cancellingWithoutBatchInFlightDoesNothing() {
            // when / then
            testSubject.cancelInFlight();
            assertThat(testSubject.inFlight()).isNull();
        }
    }

    @Nested
    class Retries {

        @Test
        void countsTheAttemptsOfTheSameRecord() {
            // when
            int first = testSubject.retrying(5, false, FAILURE, NO_EPOCH);
            int second = testSubject.retrying(5, false, FAILURE, NO_EPOCH);

            // then
            assertThat(first).isEqualTo(1);
            assertThat(second).isEqualTo(2);
            StoppedPartition stopped = testSubject.stopped();
            assertThat(stopped).isNotNull();
            assertThat(stopped.partition()).isEqualTo(PARTITION);
            assertThat(stopped.offset()).isEqualTo(5);
            assertThat(stopped.reason()).isEqualTo(StoppedPartition.Reason.RETRYING);
            assertThat(stopped.cause()).isSameAs(FAILURE);
            assertThat(stopped.attempts()).isEqualTo(2);
        }

        @Test
        void startsAfreshForARecordAfterProgress() {
            // given
            testSubject.retrying(5, false, FAILURE, NO_EPOCH);
            testSubject.retrying(5, false, FAILURE, NO_EPOCH);

            // when
            int attempt = testSubject.retrying(7, true, FAILURE, NO_EPOCH);

            // then
            assertThat(attempt).isEqualTo(1);
        }

        @Test
        void movingPastTheRetriedRecordClearsTheStatusAndAttempts() {
            // given
            testSubject.retrying(5, false, FAILURE, NO_EPOCH);
            testSubject.retrying(5, false, FAILURE, NO_EPOCH);

            // when
            testSubject.movedTo(6, NO_EPOCH);

            // then
            assertThat(testSubject.stopped()).isNull();
            assertThat(testSubject.retrying(9, false, FAILURE, NO_EPOCH)).isEqualTo(1);
        }

        @Test
        void retryIsDueOnceAtItsTime() {
            // given
            testSubject.retryAt(1_000);

            // when / then
            assertThat(testSubject.retryDue(999)).isFalse();
            assertThat(testSubject.retryDue(1_000)).isTrue();
            assertThat(testSubject.retryDue(2_000)).isFalse();
        }

        @Test
        void noRetryIsDueWhenNoneIsScheduled() {
            // when / then
            assertThat(testSubject.retryDue(Long.MAX_VALUE)).isFalse();
        }

        @Test
        void rejectedRecordCancelsTheScheduledRetry() {
            // given
            testSubject.retrying(5, false, FAILURE, NO_EPOCH);
            testSubject.retryAt(1_000);

            // when
            testSubject.rejectedAt(5, FAILURE, NO_EPOCH);

            // then
            assertThat(testSubject.retryDue(2_000)).isFalse();
            StoppedPartition stopped = testSubject.stopped();
            assertThat(stopped).isNotNull();
            assertThat(stopped.reason()).isEqualTo(StoppedPartition.Reason.UNDECODABLE_RECORD);
            assertThat(stopped.attempts()).isZero();
        }
    }

    @Nested
    class RetentionGaps {

        @Test
        void retentionGapStopsThePartitionAndCancelsTheScheduledRetry() {
            // given
            testSubject.retrying(5, false, FAILURE, NO_EPOCH);
            testSubject.retryAt(1_000);

            // when
            testSubject.retentionGapAt(3, FAILURE);

            // then
            assertThat(testSubject.retryDue(2_000)).isFalse();
            StoppedPartition stopped = testSubject.stopped();
            assertThat(stopped).isNotNull();
            assertThat(stopped.offset()).isEqualTo(3);
            assertThat(stopped.reason()).isEqualTo(StoppedPartition.Reason.RETENTION_GAP);
        }

        @Test
        void resetToEarliestClearsTheStatus() {
            // given
            testSubject.retentionGapAt(3, FAILURE);

            // when
            testSubject.resetToEarliest();

            // then
            assertThat(testSubject.stopped()).isNull();
        }
    }

    @Nested
    class Claims {

        @Test
        void knowsTheRecordsClaimedBefore() {
            // when
            testSubject.claimed(1);

            // then
            assertThat(testSubject.isClaimed(0)).isTrue();
            assertThat(testSubject.isClaimed(1)).isTrue();
            assertThat(testSubject.isClaimed(2)).isFalse();
        }

        @Test
        void aRetriedRecordRemainsClaimed() {
            // given
            testSubject.claimed(5);

            // when
            testSubject.retrying(5, false, FAILURE, NO_EPOCH);

            // then
            assertThat(testSubject.isClaimed(5)).isTrue();
        }
    }

    @Nested
    class Reset {

        @Test
        void forgetsEverythingButTheClaims() {
            // given
            testSubject.startBatch();
            testSubject.claimed(5);
            testSubject.retrying(5, false, FAILURE, NO_EPOCH);
            testSubject.retrying(5, false, FAILURE, NO_EPOCH);
            testSubject.retryAt(1_000);

            // when
            testSubject.reset();

            // then
            assertThat(testSubject.inFlight()).isNull();
            assertThat(testSubject.takePendingCommit()).isEmpty();
            assertThat(testSubject.stopped()).isNull();
            assertThat(testSubject.retryDue(2_000)).isFalse();
            assertThat(testSubject.retrying(5, false, FAILURE, NO_EPOCH)).isEqualTo(1);
            assertThat(testSubject.isClaimed(5)).isTrue();
        }
    }
}

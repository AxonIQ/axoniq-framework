/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.axonserver.connector.query;

import com.google.protobuf.ByteString;
import io.axoniq.axonserver.connector.ResultStream;
import io.axoniq.axonserver.grpc.SerializedObject;
import io.axoniq.axonserver.grpc.query.QueryUpdate;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.queryhandling.QueryResponseMessage;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class AbstractQueryResponseMessageStreamTest {

    private static final int ENTRIES_BEFORE_POLL = 1;
    private static final int ENTRIES_AFTER_POLL = 9;

    @Test
    void shouldDeliverEntriesThatArriveAfterAPollBeforeReportingTheError() {
        RuntimeException failure = new RuntimeException("update buffer overflow");
        MessageStream<QueryResponseMessage> testSubject =
                new QueryUpdateMessageStream(new ProducerOvertakingPollStream(failure), null);

        int received = drain(testSubject);

        assertThat(received).isEqualTo(ENTRIES_BEFORE_POLL + ENTRIES_AFTER_POLL);
        assertThat(testSubject.isCompleted()).isTrue();
        assertThat(testSubject.error()).contains(failure);
    }

    @Test
    void shouldDeliverEntriesThatArriveAfterAPollBeforeCompleting() {
        MessageStream<QueryResponseMessage> testSubject =
                new QueryUpdateMessageStream(new ProducerOvertakingPollStream(null), null);

        int received = drain(testSubject);

        assertThat(received).isEqualTo(ENTRIES_BEFORE_POLL + ENTRIES_AFTER_POLL);
        assertThat(testSubject.isCompleted()).isTrue();
        assertThat(testSubject.error()).isEmpty();
    }

    private static int drain(MessageStream<QueryResponseMessage> stream) {
        int received = 0;

        /*
         * The producer signals the consumer when it terminates the stream, so a consumer that found nothing available
         * reads again. Reading a few times stands in for that signal.
         */

        for (int attempt = 0; attempt < 3; attempt++) {
            while (stream.hasNextAvailable()) {
                stream.next();
                received++;
            }
        }

        return received;
    }

    private static QueryUpdate update(int index) {
        return QueryUpdate.newBuilder()
                          .setMessageIdentifier("update-" + index)
                          .setPayload(SerializedObject.newBuilder()
                                                      .setType("java.lang.String")
                                                      .setData(ByteString.copyFromUtf8("Update" + index))
                                                      .build())
                          .build();
    }

    /*
     * A result stream that behaves like the one backing a subscription query: the error is recorded before the end
     * of the stream is marked, and the stream only reports being closed once everything before that mark was handed
     * out. The producer acts directly after the first poll that finds the buffer empty, which is the moment between
     * that poll and a consumer's next look at the stream.
     */
    private static final class ProducerOvertakingPollStream implements ResultStream<QueryUpdate> {

        private final ConcurrentLinkedQueue<QueryUpdate> buffer = new ConcurrentLinkedQueue<>();
        private final AtomicReference<@Nullable Throwable> error = new AtomicReference<>();
        private final @Nullable Throwable terminalError;
        private volatile boolean terminated;
        private boolean producerActed;

        private ProducerOvertakingPollStream(@Nullable Throwable terminalError) {
            this.terminalError = terminalError;

            for (int i = 0; i < ENTRIES_BEFORE_POLL; i++) {
                buffer.add(update(i));
            }
        }

        @Override
        public QueryUpdate nextIfAvailable() {
            QueryUpdate polled = buffer.poll();

            if (polled == null && !producerActed) {
                producerActed = true;

                for (int i = 0; i < ENTRIES_AFTER_POLL; i++) {
                    buffer.add(update(ENTRIES_BEFORE_POLL + i));
                }

                error.set(terminalError);
                terminated = true;
            }

            return polled;
        }

        @Override
        public boolean isClosed() {
            return terminated && buffer.isEmpty();
        }

        @Override
        public Optional<Throwable> getError() {
            return Optional.ofNullable(error.get());
        }

        @Override
        public QueryUpdate peek() {
            return buffer.peek();
        }

        @Override
        public QueryUpdate next() {
            return nextIfAvailable();
        }

        @Override
        public QueryUpdate nextIfAvailable(long timeout, TimeUnit unit) {
            return nextIfAvailable();
        }

        @Override
        public void onAvailable(Runnable callback) {
        }

        @Override
        public void close() {
        }
    }
}

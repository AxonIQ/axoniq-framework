/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.axonserver.connector.event.axon;

import io.axoniq.axonserver.grpc.ErrorMessage;
import io.axoniq.axonserver.grpc.InstructionAck;
import io.axoniq.axonserver.grpc.control.ClientIdentification;
import io.axoniq.axonserver.grpc.control.PlatformInboundInstruction;
import io.axoniq.axonserver.grpc.control.PlatformInfo;
import io.axoniq.axonserver.grpc.control.PlatformOutboundInstruction;
import io.axoniq.axonserver.grpc.control.PlatformServiceGrpc;
import io.axoniq.axonserver.grpc.event.CancelScheduledEventRequest;
import io.axoniq.axonserver.grpc.event.EventSchedulerGrpc;
import io.axoniq.axonserver.grpc.event.RescheduleEventRequest;
import io.axoniq.axonserver.grpc.event.ScheduleEventRequest;
import io.axoniq.axonserver.grpc.event.ScheduleToken;
import io.axoniq.framework.axonserver.connector.api.AxonServerConfiguration;
import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * An in-process stand-in for Axon Server, with a connection manager connected to it. It records the scheduling calls
 * it receives, and answers them as Axon Server's event scheduler would.
 * <p>
 * Tests share one stand-in per test class: closing a connection waits for Axon Server's graceful disconnect.
 *
 * @author Jakob Hatzl
 */
public final class AxonServerStandIn {

    private static final Metadata.Key<String> CONTEXT_HEADER =
            Metadata.Key.of("AxonIQ-Context", Metadata.ASCII_STRING_MARSHALLER);

    private final Server server;
    private final RecordingEventScheduler recorder;
    private final AxonServerConnectionManager connectionManager;

    private AxonServerStandIn(Server server,
                              RecordingEventScheduler recorder,
                              AxonServerConnectionManager connectionManager) {
        this.server = server;
        this.recorder = recorder;
        this.connectionManager = connectionManager;
    }

    /**
     * Starts a stand-in on a free port, and a connection manager for it.
     *
     * @return the started stand-in
     * @throws IOException if the stand-in cannot be started
     */
    public static AxonServerStandIn start() throws IOException {
        RecordingEventScheduler recorder = new RecordingEventScheduler();
        Server server = ServerBuilder.forPort(0)
                                     .addService(new StubPlatformService())
                                     .addService(ServerInterceptors.intercept(recorder, recorder.contextRecorder()))
                                     .build()
                                     .start();
        AxonServerConfiguration configuration = AxonServerConfiguration.builder()
                                                                       .servers("localhost:" + server.getPort())
                                                                       .build();
        AxonServerConnectionManager connectionManager =
                AxonServerConnectionManager.builder().axonServerConfiguration(configuration).build();
        return new AxonServerStandIn(server, recorder, connectionManager);
    }

    /**
     * Returns the address of the stand-in, to connect to it as to Axon Server.
     *
     * @return the address of the stand-in, as {@code host:port}
     */
    public String address() {
        return "localhost:" + server.getPort();
    }

    /**
     * Returns the recorder of the scheduling calls the stand-in received.
     *
     * @return the recorder of the scheduling calls
     */
    RecordingEventScheduler recorder() {
        return recorder;
    }

    /**
     * Returns the connection manager connected to the stand-in.
     *
     * @return the connection manager connected to the stand-in
     */
    AxonServerConnectionManager connectionManager() {
        return connectionManager;
    }

    /**
     * Stops the stand-in, then the connection manager.
     *
     * @throws InterruptedException if interrupted while the stand-in stops
     */
    public void close() throws InterruptedException {
        // Server first: the connections then close at once instead of waiting for their termination timeout.
        server.shutdownNow().awaitTermination();
        connectionManager.shutdown();
    }

    /**
     * An Axon Server event scheduler service that records each call, and the context it was made for.
     */
    static final class RecordingEventScheduler extends EventSchedulerGrpc.EventSchedulerImplBase {

        final List<ScheduleEventRequest> scheduled = new CopyOnWriteArrayList<>();
        final List<RescheduleEventRequest> rescheduled = new CopyOnWriteArrayList<>();
        final List<CancelScheduledEventRequest> cancelled = new CopyOnWriteArrayList<>();
        final List<String> tokens = new CopyOnWriteArrayList<>();
        final List<String> knownTokens = new CopyOnWriteArrayList<>();
        final List<String> contexts = new CopyOnWriteArrayList<>();
        final AtomicBoolean respond = new AtomicBoolean(true);

        void reset() {
            scheduled.clear();
            rescheduled.clear();
            cancelled.clear();
            tokens.clear();
            knownTokens.clear();
            contexts.clear();
            respond.set(true);
        }

        ServerInterceptor contextRecorder() {
            return new ServerInterceptor() {
                @Override
                public <Q, R> ServerCall.Listener<Q> interceptCall(ServerCall<Q, R> call,
                                                                   Metadata headers,
                                                                   ServerCallHandler<Q, R> next) {
                    contexts.add(headers.get(CONTEXT_HEADER));
                    return next.startCall(call, headers);
                }
            };
        }

        @Override
        public void scheduleEvent(ScheduleEventRequest request, StreamObserver<ScheduleToken> responseObserver) {
            scheduled.add(request);
            if (respond.get()) {
                String token = UUID.randomUUID().toString();
                tokens.add(token);
                knownTokens.add(token);
                responseObserver.onNext(ScheduleToken.newBuilder().setToken(token).build());
                responseObserver.onCompleted();
            }
        }

        @Override
        public void rescheduleEvent(RescheduleEventRequest request,
                                    StreamObserver<ScheduleToken> responseObserver) {
            rescheduled.add(request);
            String token = request.getToken().isEmpty() ? UUID.randomUUID().toString() : request.getToken();
            tokens.add(token);
            responseObserver.onNext(ScheduleToken.newBuilder().setToken(token).build());
            responseObserver.onCompleted();
        }

        @Override
        public void cancelScheduledEvent(CancelScheduledEventRequest request,
                                         StreamObserver<InstructionAck> responseObserver) {
            if (knownTokens.remove(request.getToken())) {
                cancelled.add(request);
                responseObserver.onNext(InstructionAck.newBuilder().setSuccess(true).build());
            } else {
                ErrorMessage error = ErrorMessage.newBuilder()
                                                 .setMessage("Schedule not found")
                                                 .setErrorCode("AXONIQ-2610")
                                                 .build();
                responseObserver.onNext(InstructionAck.newBuilder().setSuccess(false).setError(error).build());
            }
            responseObserver.onCompleted();
        }
    }

    /**
     * The minimal platform service a connection to Axon Server needs.
     */
    private static final class StubPlatformService extends PlatformServiceGrpc.PlatformServiceImplBase {

        @Override
        public void getPlatformServer(ClientIdentification request, StreamObserver<PlatformInfo> responseObserver) {
            responseObserver.onNext(PlatformInfo.newBuilder().setSameConnection(true).build());
            responseObserver.onCompleted();
        }

        @Override
        public StreamObserver<PlatformInboundInstruction> openStream(
                StreamObserver<PlatformOutboundInstruction> responseObserver
        ) {
            return new StreamObserver<>() {
                @Override
                public void onNext(PlatformInboundInstruction instruction) {
                    // Not needed
                }

                @Override
                public void onError(Throwable throwable) {
                    // Not needed
                }

                @Override
                public void onCompleted() {
                    // Lets the client disconnect without waiting for its timeout.
                    responseObserver.onCompleted();
                }
            };
        }
    }
}

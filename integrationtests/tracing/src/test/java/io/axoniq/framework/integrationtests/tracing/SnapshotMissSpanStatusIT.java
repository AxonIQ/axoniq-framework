/*
 * Copyright (c) 2010-2026. Axon Framework
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.axoniq.framework.integrationtests.tracing;

import io.axoniq.framework.axonserver.connector.configuration.AxonServerConfigurationEnhancer;
import io.axoniq.framework.axonserver.connector.configuration.ManagedChannelCustomizer;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.instrumentation.grpc.v1_6.GrpcTelemetry;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.eventsourcing.annotation.EventSourcedEntity;
import org.axonframework.eventsourcing.annotation.EventSourcingHandler;
import org.axonframework.eventsourcing.annotation.EventTag;
import org.axonframework.eventsourcing.annotation.Snapshotting;
import org.axonframework.eventsourcing.annotation.reflection.EntityCreator;
import org.axonframework.eventsourcing.configuration.EventSourcedEntityModule;
import org.axonframework.eventsourcing.configuration.EventSourcingConfigurer;
import org.axonframework.eventsourcing.snapshot.inmemory.InMemorySnapshotStore;
import org.axonframework.eventsourcing.snapshot.store.SnapshotStore;
import org.axonframework.messaging.commandhandling.annotation.CommandHandler;
import org.axonframework.messaging.commandhandling.gateway.CommandGateway;
import org.axonframework.messaging.eventhandling.gateway.EventAppender;
import org.axonframework.messaging.tracing.SpanFactory;
import org.axonframework.modelling.annotation.TargetEntityId;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Probes the OpenTelemetry span status of loading an event-sourced entity with snapshotting, through the configuration
 * users get: {@link EventSourcingConfigurer}, Micrometer tracing bridged to OpenTelemetry, and either Axon Server at
 * its defaults or the in-memory event store with an {@link InMemorySnapshotStore}.
 * <p>
 * Every load here ends well. The Axon spans never end with status {@link StatusCode#ERROR}, but with Axon Server the
 * gRPC call that finds no snapshot does, as seen by the OpenTelemetry gRPC instrumentation that the OpenTelemetry
 * Java agent applies.
 */
class SnapshotMissSpanStatusIT {

    private static final Logger logger = LoggerFactory.getLogger(SnapshotMissSpanStatusIT.class);

    private static final String GET_LAST = "io.axoniq.axonserver.grpc.event.dcb.DcbSnapshotStore/GetLast";

    private final InMemorySpanExporter grpcSpanExporter = InMemorySpanExporter.create();
    private final GrpcTelemetry grpcTelemetry = GrpcTelemetry.create(
            OpenTelemetrySdk.builder()
                            .setTracerProvider(SdkTracerProvider.builder()
                                                                .addSpanProcessor(SimpleSpanProcessor.create(
                                                                        grpcSpanExporter))
                                                                .build())
                            .build());

    private AxonConfiguration configuration;
    private CommandGateway commandGateway;
    private InMemorySpanExporter spanExporter;
    private String id;

    @BeforeEach
    void setUp() {
        id = "account-" + UUID.randomUUID();
    }

    @AfterEach
    void tearDown() {
        if (configuration != null) {
            configuration.shutdown();
        }
    }

    @Test
    void axonServerAnswersGetLastWithNotFoundOnEveryLoadWithoutSnapshot() {
        // given Axon Server at its defaults: the event storage engine is the snapshot store too
        startOnAxonServer(Account.class);

        // when
        Step open = step("axon server, snapshotting entity, create", new OpenAccount(id));
        Step firstLoad = step("axon server, snapshotting entity, first load, no snapshot", new Deposit(id, 10));
        Step snapshotLoad = step("axon server, snapshotting entity, load from snapshot", new Deposit(id, 5));

        // then no Axon span is an error, but the gRPC call that finds no snapshot is
        assertThat(firstLoad.axonSpans()).extracting(SpanData::getName)
                                         .anyMatch(name -> name.startsWith("Repository.load"));
        assertThat(errorSpans(open.axonSpans())).isEmpty();
        assertThat(errorSpans(firstLoad.axonSpans())).isEmpty();
        assertThat(errorSpans(snapshotLoad.axonSpans())).isEmpty();
        assertThat(errorSpans(open.grpcSpans())).containsExactly(GET_LAST);
        assertThat(errorSpans(firstLoad.grpcSpans())).containsExactly(GET_LAST);
        assertThat(errorSpans(snapshotLoad.grpcSpans())).isEmpty();
    }

    @Test
    void axonServerEntityWithoutSnapshottingAsksNoSnapshot() {
        // given Axon Server at its defaults and an entity without @Snapshotting
        startOnAxonServer(PlainAccount.class);

        // when
        Step open = step("axon server, plain entity, create", new OpenPlainAccount(id));
        Step load = step("axon server, plain entity, load", new DepositPlain(id, 10));

        // then
        assertThat(open.grpcSpans()).extracting(SpanData::getName).noneMatch(name -> name.contains("SnapshotStore"));
        assertThat(load.grpcSpans()).extracting(SpanData::getName).noneMatch(name -> name.contains("SnapshotStore"));
        assertThat(errorSpans(load.axonSpans())).isEmpty();
        assertThat(errorSpans(load.grpcSpans())).isEmpty();
    }

    @Test
    void inMemoryLoadsWithAndWithoutSnapshotEndWithoutErrorSpans() {
        // given the in-memory event store with an in-memory snapshot store
        MicrometerTracingTestSetup tracing = MicrometerTracingTestSetup.create();
        spanExporter = tracing.spanExporter();
        start(EventSourcingConfigurer.create().componentRegistry(cr -> cr
                .disableEnhancer(AxonServerConfigurationEnhancer.class)
                .registerComponent(SpanFactory.class, c -> tracing.spanFactory())
                .registerComponent(SnapshotStore.class, c -> new InMemorySnapshotStore())), Account.class);

        // when
        step("in memory, create", new OpenAccount(id));
        Step firstLoad = step("in memory, first load, no snapshot", new Deposit(id, 10));
        Step snapshotLoad = step("in memory, load from snapshot", new Deposit(id, 5));

        // then
        assertThat(firstLoad.axonSpans()).extracting(SpanData::getName)
                                         .anyMatch(name -> name.startsWith("SnapshotStore.load"));
        assertThat(errorSpans(firstLoad.axonSpans())).isEmpty();
        assertThat(errorSpans(snapshotLoad.axonSpans())).isEmpty();
    }

    private void startOnAxonServer(Class<?> entityType) {
        TracingAxonServerTestInfrastructure infrastructure = new TracingAxonServerTestInfrastructure();
        infrastructure.start();
        spanExporter = infrastructure.spanExporter();
        start(EventSourcingConfigurer.create().componentRegistry(cr -> {
            infrastructure.configureInfrastructure(cr);
            cr.registerComponent(ManagedChannelCustomizer.class,
                                 c -> builder -> builder.intercept(grpcTelemetry.createClientInterceptor()));
        }), entityType);
    }

    private Step step(String label, Object command) {
        spanExporter.reset();
        grpcSpanExporter.reset();
        send(command);
        Step step = new Step(spanExporter.getFinishedSpanItems(), grpcSpanExporter.getFinishedSpanItems());
        logger.warn("[probe] {}:\n  Axon spans:\n{}\n  gRPC client spans with status ERROR:\n{}",
                    label, describe(step.axonSpans()),
                    describe(step.grpcSpans().stream()
                                 .filter(span -> span.getStatus().getStatusCode() == StatusCode.ERROR)
                                 .toList()));
        return step;
    }

    private <E> void start(EventSourcingConfigurer configurer, Class<E> entityType) {
        configuration = configurer.registerEntity(EventSourcedEntityModule.autodetected(String.class, entityType))
                                  .start();
        commandGateway = configuration.getComponent(CommandGateway.class);
    }

    private void send(Object command) {
        commandGateway.send(command).getResultMessage().orTimeout(30, TimeUnit.SECONDS).join();
    }

    private static List<String> errorSpans(List<SpanData> spans) {
        return spans.stream()
                    .filter(span -> span.getStatus().getStatusCode() == StatusCode.ERROR)
                    .map(SpanData::getName)
                    .toList();
    }

    private static String describe(List<SpanData> spans) {
        return spans.stream()
                    .map(span -> "  " + span.getName() + " status=" + span.getStatus().getStatusCode()
                            + " parent=" + span.getParentSpanId()
                            + " id=" + span.getSpanId()
                            + (span.getAttributes().asMap().entrySet().stream()
                                   .filter(e -> e.getKey().getKey().equals("rpc.grpc.status_code")
                                           || e.getKey().getKey().equals("rpc.response.status_code"))
                                   .map(e -> " " + e.getKey().getKey() + "=" + e.getValue())
                                   .collect(Collectors.joining()))
                            + span.getEvents().stream()
                                  .map(event -> " event=" + event.getName() + event.getAttributes())
                                  .collect(Collectors.joining()))
                    .collect(Collectors.joining("\n"));
    }

    record OpenAccount(@TargetEntityId String id) {

    }

    record Deposit(@TargetEntityId String id, int amount) {

    }

    record AccountOpened(@EventTag(key = "Account") String id) {

    }

    record Deposited(@EventTag(key = "Account") String id, int amount) {

    }

    @EventSourcedEntity(tagKey = "Account")
    @Snapshotting(afterEvents = 1)
    static class Account {

        int balance;

        @EntityCreator
        Account() {
        }

        @CommandHandler
        static void handle(OpenAccount command, EventAppender appender) {
            appender.append(new AccountOpened(command.id()));
        }

        @CommandHandler
        void handle(Deposit command, EventAppender appender) {
            appender.append(new Deposited(command.id(), command.amount()));
        }

        @EventSourcingHandler
        void on(AccountOpened event) {
        }

        @EventSourcingHandler
        void on(Deposited event) {
            balance += event.amount();
        }
    }

    record Step(List<SpanData> axonSpans, List<SpanData> grpcSpans) {

    }

    record OpenPlainAccount(@TargetEntityId String id) {

    }

    record DepositPlain(@TargetEntityId String id, int amount) {

    }

    record PlainAccountOpened(@EventTag(key = "PlainAccount") String id) {

    }

    record PlainDeposited(@EventTag(key = "PlainAccount") String id, int amount) {

    }

    @EventSourcedEntity(tagKey = "PlainAccount")
    static class PlainAccount {

        int balance;

        @EntityCreator
        PlainAccount() {
        }

        @CommandHandler
        static void handle(OpenPlainAccount command, EventAppender appender) {
            appender.append(new PlainAccountOpened(command.id()));
        }

        @CommandHandler
        void handle(DepositPlain command, EventAppender appender) {
            appender.append(new PlainDeposited(command.id(), command.amount()));
        }

        @EventSourcingHandler
        void on(PlainAccountOpened event) {
        }

        @EventSourcingHandler
        void on(PlainDeposited event) {
            balance += event.amount();
        }
    }
}

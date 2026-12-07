/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.messaging.eventhandling.deadletter;

import io.axoniq.framework.messaging.deadletter.Decisions;
import io.axoniq.framework.messaging.deadletter.InMemorySequencedDeadLetterQueue;
import io.axoniq.framework.messaging.deadletter.ThrowableCause;
import org.axonframework.common.FutureUtils;
import org.axonframework.messaging.core.EmptyApplicationContext;
import org.axonframework.messaging.core.Message;
import org.axonframework.messaging.core.MessageStream;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.unitofwork.SimpleUnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.AsyncInMemoryStreamableEventSource;
import org.axonframework.messaging.eventhandling.EventHandler;
import org.axonframework.messaging.eventhandling.EventHandlingComponent;
import org.axonframework.messaging.eventhandling.annotation.AnnotatedEventHandlingComponent;
import org.axonframework.messaging.eventhandling.conversion.DelegatingEventConverter;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.annotation.ClasspathHandlerDefinition;
import org.axonframework.messaging.core.annotation.ClasspathParameterResolverFactory;
import org.axonframework.conversion.PassThroughConverter;
import org.axonframework.messaging.eventhandling.SimpleEventHandlingComponent;
import org.axonframework.messaging.eventhandling.configuration.EventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessor;
import org.axonframework.messaging.eventhandling.processing.streaming.pooled.PooledStreamingEventProcessorConfiguration;
import org.axonframework.messaging.eventhandling.processing.streaming.token.store.inmemory.InMemoryTokenStore;
import org.junit.jupiter.api.*;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.axonframework.messaging.eventhandling.EventTestUtils.asEventMessage;

/**
 * A handler that fails by throwing versus a handler that fails by returning a failed {@link MessageStream}, both
 * behind a {@link DeadLetteringEventHandlingComponent} on a pooled processor with the in-memory queue. Prints lines
 * starting with {@code AF5PROBE}.
 */
class SynchronouslyThrowingHandlerDeadLetteringIT {

    private static final long OBSERVE_MILLIS = 12_000;

    private final AtomicInteger invocations = new AtomicInteger();

    private record Poison(String id) {

    }

    private void run(String label, EventHandler handler) throws Exception {
        SimpleEventHandlingComponent simple = SimpleEventHandlingComponent.create(
                "component", (event, context) -> Optional.of("seq")
        );
        simple.subscribe(new QualifiedName(Poison.class), handler);
        run(label, simple);
    }

    private void run(String label, EventHandlingComponent delegate) throws Exception {
        System.out.println("AF5PROBE jars " + jar(SimpleEventHandlingComponent.class) + " | "
                                   + jar(DeadLetteringEventHandlingComponent.class));
        InMemorySequencedDeadLetterQueue<org.axonframework.messaging.eventhandling.EventMessage> queue =
                InMemorySequencedDeadLetterQueue.defaultQueue();
        SimpleUnitOfWorkFactory factory = new SimpleUnitOfWorkFactory(EmptyApplicationContext.INSTANCE);
        DeadLetteringEventHandlingComponent component = new DeadLetteringEventHandlingComponent(
                delegate, queue, (letter, cause) -> Decisions.enqueue(ThrowableCause.truncated(cause)), factory, true
        );
        AsyncInMemoryStreamableEventSource eventSource = new AsyncInMemoryStreamableEventSource(false, false);
        InMemoryTokenStore tokenStore = new InMemoryTokenStore();
        ScheduledExecutorService coordinator = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor();
        PooledStreamingEventProcessor processor = new PooledStreamingEventProcessor(
                "probe", List.of(component),
                new PooledStreamingEventProcessorConfiguration(new EventProcessorConfiguration("probe", null))
                        .eventSource(eventSource)
                        .unitOfWorkFactory(factory)
                        .tokenStore(tokenStore)
                        .coordinatorExecutor(coordinator)
                        .workerExecutor(worker)
                        .initialSegmentCount(1)
                        .claimExtensionThreshold(1000)
        );
        FutureUtils.joinAndUnwrap(processor.start());
        eventSource.publishMessage(asEventMessage(new Poison("p1")));
        Thread.sleep(OBSERVE_MILLIS);
        long deadLetters = queue.size(null).orTimeout(30, TimeUnit.SECONDS).join();
        boolean running = processor.isRunning();
        boolean error = processor.isError();
        processor.shutdown().get(15, TimeUnit.SECONDS);
        coordinator.shutdownNow();
        worker.shutdownNow();
        System.out.println("AF5PROBE " + label + " observedMs=" + OBSERVE_MILLIS + " handlerInvocations="
                                   + invocations.get() + " deadLetters=" + deadLetters
                                   + " processorRunning=" + running + " processorError=" + error);
        assertThat(deadLetters).as("dead letters").isEqualTo(1);
        assertThat(invocations.get()).as("handler invocations").isEqualTo(1);
    }

    private static String jar(Class<?> type) {
        try {
            java.io.File file = new java.io.File(type.getProtectionDomain().getCodeSource().getLocation().toURI());
            String built = "";
            if (file.isFile()) {
                try (java.util.jar.JarFile jar = new java.util.jar.JarFile(file)) {
                    built = " manifestBuild=" + jar.getManifest().getMainAttributes().getValue("Build-Jdk-Spec")
                            + "/" + jar.getManifest().getMainAttributes().getValue("Implementation-Version");
                    built += " entryTime=" + jar.getEntry("META-INF/MANIFEST.MF").getLastModifiedTime();
                }
            }
            return file.getName() + built;
        } catch (Exception e) {
            return type.getSimpleName() + " (" + e + ")";
        }
    }

    @Test
    void handlerThatThrowsSynchronouslyIsDeadLettered() throws Exception {
        run("SYNC_THROW", (event, context) -> {
            invocations.incrementAndGet();
            throw new IllegalStateException("handler throws");
        });
    }

    @Test
    void handlerThatReturnsAFailedStreamIsDeadLettered() throws Exception {
        run("FAILED_STREAM", (event, context) -> {
            invocations.incrementAndGet();
            return MessageStream.<Message>failed(new IllegalStateException("handler fails")).ignoreEntries();
        });
    }

    /** The annotation based style most applications use. */
    @Test
    void annotatedHandlerThatThrowsIsDeadLettered() throws Exception {
        Object annotated = new Object() {
            @org.axonframework.messaging.eventhandling.annotation.EventHandler
            void on(Poison poison) {
                invocations.incrementAndGet();
                throw new IllegalStateException("annotated handler throws");
            }
        };
        run("ANNOTATED_THROW", new AnnotatedEventHandlingComponent<>(
                annotated,
                ClasspathParameterResolverFactory.forClass(annotated.getClass()),
                ClasspathHandlerDefinition.forClass(annotated.getClass()),
                new AnnotationMessageTypeResolver(),
                new DelegatingEventConverter(PassThroughConverter.INSTANCE)
        ));
    }
}

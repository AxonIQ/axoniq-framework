/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.modelling.saga.metamodel;

import org.axonframework.common.StringUtils;
import org.axonframework.messaging.core.ClassBasedMessageTypeResolver;
import org.axonframework.messaging.core.HierarchicalMessageTypeResolver;
import org.axonframework.messaging.core.MessageTypeNotResolvedException;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.QualifiedName;
import org.axonframework.messaging.core.annotation.AnnotatedHandlerInspector;
import org.axonframework.messaging.core.annotation.AnnotationMessageTypeResolver;
import org.axonframework.messaging.core.annotation.ClasspathHandlerDefinition;
import org.axonframework.messaging.core.annotation.ClasspathParameterResolverFactory;
import org.axonframework.messaging.core.annotation.HandlerAttributes;
import org.axonframework.messaging.core.annotation.HandlerDefinition;
import org.axonframework.messaging.core.annotation.MessageHandlingMember;
import org.axonframework.messaging.core.annotation.ParameterResolverFactory;
import org.axonframework.messaging.core.annotation.SealedPayloadSplitter;
import org.axonframework.messaging.core.interception.annotation.MessageHandlerInterceptorMemberChain;
import org.axonframework.messaging.core.unitofwork.ProcessingContext;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.annotation.EventHandlingMember;
import org.axonframework.modelling.saga.AssociationValue;
import org.axonframework.modelling.saga.SagaMethodMessageHandlingMember;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Default implementation of a {@link SagaMetaModelFactory}.
 */
public class AnnotationSagaMetaModelFactory implements SagaMetaModelFactory {

    private final Map<Class<?>, SagaModel<?>> registry = new ConcurrentHashMap<>();
    private final Map<Class<?>, MessageHandlerInterceptorMemberChain<?>> interceptorRegistry = new ConcurrentHashMap<>();

    private final ParameterResolverFactory parameterResolverFactory;
    private final HandlerDefinition handlerDefinition;
    private final MessageTypeResolver messageTypeResolver;

    /**
     * Initializes a {@link AnnotationSagaMetaModelFactory} with {@link ClasspathParameterResolverFactory} and
     * {@link ClasspathHandlerDefinition}.
     */
    public AnnotationSagaMetaModelFactory() {
        this(ClasspathParameterResolverFactory.forClassLoader(Thread.currentThread().getContextClassLoader()));
    }

    /**
     * Initializes a {@link AnnotationSagaMetaModelFactory} with given {@code parameterResolverFactory} and
     * {@link ClasspathHandlerDefinition}.
     *
     * @param parameterResolverFactory factory for event handler parameter resolvers
     */
    public AnnotationSagaMetaModelFactory(ParameterResolverFactory parameterResolverFactory) {
        this(parameterResolverFactory,
             ClasspathHandlerDefinition.forClassLoader(Thread.currentThread().getContextClassLoader()));
    }

    /**
     * Initializes a {@link AnnotationSagaMetaModelFactory} with given {@code parameterResolverFactory}, given
     * {@code handlerDefinition} and an {@link AnnotationMessageTypeResolver}.
     *
     * @param parameterResolverFactory factory for event handler parameter resolvers
     * @param handlerDefinition        the handler definition used to create concrete handlers
     */
    public AnnotationSagaMetaModelFactory(ParameterResolverFactory parameterResolverFactory,
                                          HandlerDefinition handlerDefinition) {
        this(parameterResolverFactory, handlerDefinition, new AnnotationMessageTypeResolver());
    }

    /**
     * Initializes a {@link AnnotationSagaMetaModelFactory} with given {@code parameterResolverFactory}, given
     * {@code handlerDefinition} and given {@code messageTypeResolver}.
     * <p>
     * A Saga receives an event under the name the {@code messageTypeResolver} gives the payload class of the handler,
     * under the package and simple name of that class, and under its {@link Class#getName() class name}. A handler that
     * declares an event name itself only receives events under that name.
     *
     * @param parameterResolverFactory factory for event handler parameter resolvers
     * @param handlerDefinition        the handler definition used to create concrete handlers
     * @param messageTypeResolver      the resolver of the event name for the payload class of a handler
     * @since 5.5.0
     */
    public AnnotationSagaMetaModelFactory(ParameterResolverFactory parameterResolverFactory,
                                          HandlerDefinition handlerDefinition,
                                          MessageTypeResolver messageTypeResolver) {
        this.parameterResolverFactory = parameterResolverFactory;
        this.handlerDefinition = handlerDefinition;
        this.messageTypeResolver =
                Objects.requireNonNull(messageTypeResolver, "The messageTypeResolver may not be null.");
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> SagaModel<T> modelOf(Class<T> sagaType) {
        return (SagaModel<T>) registry.computeIfAbsent(sagaType, this::doCreateModel);
    }

    @SuppressWarnings("unchecked")
    @Override
    public <T> MessageHandlerInterceptorMemberChain<T> chainedInterceptor(Class<T> sagaType) {
        return (MessageHandlerInterceptorMemberChain<T>) interceptorRegistry.computeIfAbsent(
                sagaType, this::doCreateChain
        );
    }

    private <T> SagaModel<T> doCreateModel(Class<T> sagaType) {
        AnnotatedHandlerInspector<T> handlerInspector =
                AnnotatedHandlerInspector.inspectType(sagaType,
                                                      messageTypeResolver,
                                                      parameterResolverFactory,
                                                      handlerDefinition);

        // A subtype the resolver does not know is still received under its class names, see eventNamesOf.
        MessageTypeResolver subtypeResolver =
                new HierarchicalMessageTypeResolver(messageTypeResolver, new ClassBasedMessageTypeResolver());
        return new InspectedSagaModel<>(
                handlerInspector.getHandlers(sagaType).stream()
                                .<MessageHandlingMember<? super T>>flatMap(handler -> SealedPayloadSplitter.split(
                                        handler, subtypeResolver,
                                        HandlerAttributes.EVENT_NAME, HandlerAttributes.EVENT_LOCAL_NAME
                                ).stream())
                                .toList()
        );
    }

    private <T> MessageHandlerInterceptorMemberChain<T> doCreateChain(Class<T> sagaType) {
        AnnotatedHandlerInspector<T> handlerInspector =
                AnnotatedHandlerInspector.inspectType(sagaType,
                                                      messageTypeResolver,
                                                      parameterResolverFactory,
                                                      handlerDefinition);
        return handlerInspector.chainedInterceptor(sagaType);
    }

    private class InspectedSagaModel<T> implements SagaModel<T> {

        private final List<MessageHandlingMember<? super T>> handlers;
        private final Set<QualifiedName> supportedEvents;
        private final Map<QualifiedName, Class<?>> payloadTypes = new HashMap<>();

        public InspectedSagaModel(
                List<MessageHandlingMember<? super T>> handlers
        ) {
            this.handlers = handlers;
            handlers.forEach(handler -> payloadTypes.putIfAbsent(new QualifiedName(handler.payloadType()),
                                                                 handler.payloadType()));
            Set<QualifiedName> events = new HashSet<>();
            handlers.stream()
                    .filter(handler -> handler.canHandleMessageType(EventMessage.class))
                    .forEach(handler -> eventNamesOf(handler).forEach(name -> {
                        events.add(name);
                        payloadTypes.putIfAbsent(name, handler.payloadType());
                    }));
            this.supportedEvents = Collections.unmodifiableSet(events);
        }

        private Stream<QualifiedName> eventNamesOf(MessageHandlingMember<? super T> handler) {
            boolean declaresEventName = handler.unwrap(EventHandlingMember.class)
                                               .map(EventHandlingMember::eventName)
                                               .filter(StringUtils::nonEmpty)
                                               .isPresent();
            if (declaresEventName) {
                return Stream.of(EventHandlingMember.qualifiedNameOf(handler, messageTypeResolver));
            }
            Class<?> payloadType = handler.payloadType();
            Stream<QualifiedName> classNames =
                    Stream.of(new QualifiedName(payloadType), new QualifiedName(payloadType.getName()));
            return Stream.concat(resolvedNameOf(handler), classNames).distinct();
        }

        private Stream<QualifiedName> resolvedNameOf(MessageHandlingMember<? super T> handler) {
            try {
                return Stream.of(EventHandlingMember.qualifiedNameOf(handler, messageTypeResolver));
            } catch (MessageTypeNotResolvedException e) {
                // A resolver that does not know the payload class leaves the class names to carry the handler.
                return Stream.empty();
            }
        }

        @Override
        public Optional<AssociationValue> resolveAssociation(EventMessage eventMessage, ProcessingContext context) {
            for (MessageHandlingMember<? super T> handler : handlers) {
                if (handler.canHandle(eventMessage, context)) {
                    return handler.unwrap(SagaMethodMessageHandlingMember.class)
                                  .map(mh -> mh.getAssociationValue(eventMessage));
                }
            }
            return Optional.empty();
        }

        @Override
        public Optional<Class<?>> payloadTypeFor(QualifiedName eventName) {
            return Optional.ofNullable(payloadTypes.get(eventName));
        }

        @Override
        public List<MessageHandlingMember<? super T>> findHandlerMethods(EventMessage eventMessage,
                                                                         ProcessingContext context) {
            return handlers.stream().filter(h -> h.canHandle(eventMessage, context))
                           .collect(Collectors.toList());
        }

        @Override
        public boolean hasHandlerMethod(EventMessage eventMessage, ProcessingContext context) {
            for (MessageHandlingMember<? super T> handler : handlers) {
                if (handler.canHandle(eventMessage, context)) {
                    return true;
                }
            }
            return false;
        }

        @Override
        public SagaMetaModelFactory modelFactory() {
            return AnnotationSagaMetaModelFactory.this;
        }

        @Override
        public Set<QualifiedName> supportedEvents() {
            return supportedEvents;
        }
    }
}

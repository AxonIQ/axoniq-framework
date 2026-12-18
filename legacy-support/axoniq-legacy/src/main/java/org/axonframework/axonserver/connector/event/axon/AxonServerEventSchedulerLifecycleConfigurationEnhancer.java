/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.axonserver.connector.event.axon;

import org.axonframework.common.annotation.RegistrationScope;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.common.configuration.ConfigurationEnhancer;
import org.axonframework.common.configuration.DecoratorDefinition;
import org.axonframework.common.lifecycle.Phase;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.EventSchedulerLifecycleConfigurationEnhancer;

/**
 * A {@link ConfigurationEnhancer} that starts and stops dispatching of every {@link AxonServerEventScheduler} of the
 * configuration with the application.
 * <p>
 * It registers a decorator that leaves the scheduler as it is, and calls {@link AxonServerEventScheduler#start()} in
 * the {@link Phase#OUTBOUND_EVENT_CONNECTORS} start phase and {@link AxonServerEventScheduler#shutdownDispatching()}
 * in the same shutdown phase, as in Axon Framework 4. The scheduler thereby still accepts calls while the event
 * processors stop, so a Saga can cancel its scheduled events until then. The
 * {@link EventSchedulerLifecycleConfigurationEnhancer} calls {@link EventScheduler#shutdown()} for every
 * {@link EventScheduler}, which does nothing for an {@code AxonServerEventScheduler}.
 * <p>
 * A decorator matches the type a component is registered under, rather than the type of the component itself. As an
 * {@code AxonServerEventScheduler} is typically registered as an {@code EventScheduler}, the decorator is registered
 * for the {@code EventScheduler} type, and only starts and stops the schedulers that are an
 * {@code AxonServerEventScheduler}. It runs before every other decorator, so it sees the scheduler itself rather than
 * a wrapper of it.
 * <p>
 * The enhancer is registered through the {@link java.util.ServiceLoader} mechanism, and can be disabled with
 * {@link ComponentRegistry#disableEnhancer(Class)} by an application that starts and stops its Axon Server event
 * schedulers itself.
 *
 * @author Jakob Hatzl
 * @since 5.5.0
 */
@RegistrationScope("Register the decorator once at the root; the DecoratorDefinition is copied down and reaches "
        + "module-built event schedulers on its own.")
public class AxonServerEventSchedulerLifecycleConfigurationEnhancer implements ConfigurationEnhancer {

    @Override
    public void enhance(ComponentRegistry registry) {
        registry.registerDecorator(
                DecoratorDefinition.forType(EventScheduler.class)
                                   .with((config, name, eventScheduler) -> eventScheduler)
                                   .order(Integer.MIN_VALUE)
                                   .onStart(Phase.OUTBOUND_EVENT_CONNECTORS, eventScheduler -> {
                                       if (eventScheduler instanceof AxonServerEventScheduler axonServerScheduler) {
                                           axonServerScheduler.start();
                                       }
                                   })
                                   .onShutdown(Phase.OUTBOUND_EVENT_CONNECTORS, eventScheduler -> {
                                       if (eventScheduler instanceof AxonServerEventScheduler axonServerScheduler) {
                                           axonServerScheduler.shutdownDispatching();
                                       }
                                   })
        );
    }
}

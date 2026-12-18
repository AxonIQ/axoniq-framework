/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.eventhandling.scheduling.dbscheduler;

import org.axonframework.common.annotation.RegistrationScope;
import org.axonframework.common.configuration.ComponentRegistry;
import org.axonframework.common.configuration.ConfigurationEnhancer;
import org.axonframework.common.configuration.DecoratorDefinition;
import org.axonframework.common.lifecycle.Phase;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.EventSchedulerLifecycleConfigurationEnhancer;

/**
 * A {@link ConfigurationEnhancer} that starts every {@link DbSchedulerEventScheduler} of the configuration with the
 * application.
 * <p>
 * It registers a decorator that leaves the scheduler as it is, and calls {@link DbSchedulerEventScheduler#start()} in
 * the {@link Phase#INBOUND_EVENT_CONNECTORS} start phase. That starts the db-scheduler scheduler, unless
 * {@link DbSchedulerEventScheduler.Builder#startScheduler(boolean) startScheduler} leaves that to the application, so
 * that stored events fire once the components that handle them are started. Shutting the scheduler down is left to
 * the {@link EventSchedulerLifecycleConfigurationEnhancer}, which does so for every {@link EventScheduler}.
 * <p>
 * A decorator matches the type a component is registered under, rather than the type of the component itself. As a
 * {@code DbSchedulerEventScheduler} is typically registered as an {@code EventScheduler}, the decorator is registered
 * for the {@code EventScheduler} type, and only starts the schedulers that are a {@code DbSchedulerEventScheduler}. It
 * runs before every other decorator, so it sees the scheduler itself rather than a wrapper of it.
 * <p>
 * The enhancer is registered through the {@link java.util.ServiceLoader} mechanism, and can be disabled with
 * {@link ComponentRegistry#disableEnhancer(Class)} by an application that starts its db-scheduler event schedulers
 * itself.
 *
 * @author Jakob Hatzl
 * @since 5.5.0
 */
@RegistrationScope("Register the decorator once at the root; the DecoratorDefinition is copied down and reaches "
        + "module-built event schedulers on its own.")
public class DbSchedulerEventSchedulerLifecycleConfigurationEnhancer implements ConfigurationEnhancer {

    @Override
    public void enhance(ComponentRegistry registry) {
        registry.registerDecorator(
                DecoratorDefinition.forType(EventScheduler.class)
                                   .with((config, name, eventScheduler) -> eventScheduler)
                                   .order(Integer.MIN_VALUE)
                                   .onStart(Phase.INBOUND_EVENT_CONNECTORS, eventScheduler -> {
                                       if (eventScheduler instanceof DbSchedulerEventScheduler dbScheduler) {
                                           dbScheduler.start();
                                       }
                                   })
        );
    }
}

/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.extension.springboot.autoconfig;

import io.axoniq.framework.axonserver.connector.api.AxonServerConnectionManager;
import org.axonframework.axonserver.connector.event.axon.AxonServerEventScheduler;
import org.axonframework.common.AxonConfigurationException;
import org.axonframework.common.configuration.Configuration;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.messaging.eventhandling.conversion.EventConverter;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.AnyNestedCondition;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Conditional;

/**
 * Auto-configuration registering an {@link AxonServerEventScheduler} as the application's {@link EventScheduler}
 * when Axon Server is used, as Axon Framework 4's Spring Boot auto-configuration did.
 * <p>
 * It applies when the Axon Server connector is on the class path, and neither {@code axon.axonserver.enabled} nor
 * {@code axon.axonserver.event-store.enabled} is {@code false}. It backs off when the application defines an
 * {@code EventScheduler} bean of its own. It runs before the JobRunr and db-scheduler event scheduler
 * auto-configurations, so with Axon Server, the Axon Server scheduler wins over them, as in Axon Framework 4.
 * <p>
 * It registers the scheduler whatever kind of context the application uses. Axon Server serves scheduled events for
 * aggregate-based contexts, and for DCB contexts from Axon Server 2026.1.3 on. On an older Axon Server, each call for
 * a DCB context fails with Axon Server's error, and such an application defines an {@code EventScheduler} bean of its
 * own to use another scheduler.
 * <p>
 * The scheduler uses the configuration's {@link AxonServerConnectionManager} and its default context, and writes the
 * payloads of scheduled events with the {@link EventConverter}, the converter of the event serializer. The
 * configuration starts and stops its dispatching with the application.
 * <p>
 * The scheduler is not tenant-aware: it schedules and cancels in one context, while multi-tenancy serves each tenant
 * from a context of its own. With multi-tenancy, that is with the {@code axoniq-multi-tenancy} module on the class path
 * and {@code axon.multitenancy.enabled} not {@code false}, the application therefore fails to start unless it defines
 * an {@code EventScheduler} bean of its own, rather than scheduling events of every tenant in the default context.
 *
 * @author Jakob Hatzl
 * @since 5.5.0
 */
@AutoConfiguration(beforeName = {
        "org.axonframework.extension.springboot.autoconfig.LegacyDbSchedulerEventSchedulerAutoConfiguration",
        "org.axonframework.extension.springboot.autoconfig.LegacyJobRunrEventSchedulerAutoConfiguration"
})
@ConditionalOnClass(AxonServerConnectionManager.class)
@ConditionalOnProperty(name = {"axon.axonserver.enabled", "axon.axonserver.event-store.enabled"},
        matchIfMissing = true)
public class LegacyAxonServerEventSchedulerAutoConfiguration {

    private static final String MULTI_TENANCY_CLASS =
            "io.axoniq.framework.messaging.multitenancy.configuration.MultiTenancyConfigurationDefaults";
    private static final String MULTI_TENANCY_PROPERTY = "axon.multitenancy.enabled";

    /**
     * Creates the {@link AxonServerEventScheduler}, unless the application defines its own {@link EventScheduler} or
     * uses multi-tenancy.
     *
     * @param configuration  the Axon configuration, providing the {@link AxonServerConnectionManager}
     * @param eventConverter the converter of the payloads of scheduled events
     * @return the Axon Server event scheduler
     */
    @Bean
    @ConditionalOnMissingBean(EventScheduler.class)
    @Conditional(MultiTenancyDoesNotApply.class)
    public AxonServerEventScheduler eventScheduler(Configuration configuration, EventConverter eventConverter) {
        return AxonServerEventScheduler.builder()
                                       .connectionManager(configuration.getComponent(
                                               AxonServerConnectionManager.class
                                       ))
                                       .converter(eventConverter)
                                       .build();
    }

    /**
     * Fails the start of a multi-tenant application that defines no {@link EventScheduler} of its own, as the
     * {@link AxonServerEventScheduler} would schedule the events of every tenant in the default context.
     * <p>
     * Registered as the {@code EventScheduler} bean, it also keeps the JobRunr and db-scheduler event schedulers from
     * taking its place, as the Axon Server event scheduler does without multi-tenancy.
     *
     * @return never, as it always throws
     * @throws AxonConfigurationException always, naming the ways to resolve it
     */
    @Bean
    @ConditionalOnMissingBean(EventScheduler.class)
    @ConditionalOnClass(name = MULTI_TENANCY_CLASS)
    @ConditionalOnProperty(name = MULTI_TENANCY_PROPERTY, matchIfMissing = true)
    public EventScheduler multiTenantEventScheduler() {
        throw new AxonConfigurationException(
                "The Axon Server event scheduler is not tenant-aware: it schedules and cancels events in a single "
                        + "context, while multi-tenancy serves each tenant from a context of its own. Define an "
                        + "EventScheduler bean, for example an AxonServerEventScheduler with the defaultContext of the "
                        + "tenant whose events it schedules, or disable multi-tenancy with "
                        + MULTI_TENANCY_PROPERTY + "=false."
        );
    }

    /**
     * Matches when multi-tenancy does not apply: the {@code axoniq-multi-tenancy} module is not on the class path, or
     * {@code axon.multitenancy.enabled} is {@code false}.
     * <p>
     * An {@link AnyNestedCondition}, as either is reason enough, while condition annotations on a bean combine as a
     * conjunction. Axon Server being disabled, the third reason multi-tenancy does not apply, disables this whole
     * auto-configuration already.
     */
    static class MultiTenancyDoesNotApply extends AnyNestedCondition {

        MultiTenancyDoesNotApply() {
            super(ConfigurationPhase.REGISTER_BEAN);
        }

        @ConditionalOnMissingClass(MULTI_TENANCY_CLASS)
        private static final class MultiTenancyAbsent {

        }

        @ConditionalOnProperty(name = MULTI_TENANCY_PROPERTY, havingValue = "false")
        private static final class MultiTenancyDisabled {

        }
    }
}

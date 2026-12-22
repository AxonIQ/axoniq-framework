package probe887;

import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.quartz.FireEventJob;
import org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler;
import org.axonframework.messaging.core.MessageType;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventMessage;
import org.axonframework.messaging.eventhandling.EventSink;
import org.axonframework.messaging.eventhandling.GenericEventMessage;
import org.junit.jupiter.api.*;
import org.quartz.*;
import org.quartz.impl.DirectSchedulerFactory;
import org.quartz.impl.StdSchedulerFactory;

import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Page: "Register it as the EventScheduler component of your configuration, which then starts and stops it", and
 * "Without Spring, create the QuartzEventScheduler before you call scheduler.start()".
 * Registering the component does not create it. The job stands in for one Axon Framework 4 stored that is due.
 */
class QuartzStartOrderProbeTest {

    record PaymentDue(String orderId) {
    }

    private final List<EventMessage> published = new CopyOnWriteArrayList<>();

    @Test
    void quartzStartedAfterRegisteringAndBuildingButBeforeStartingTheConfiguration() throws Exception {
        Scheduler quartz = quartzWithADueJob();
        AxonConfiguration configuration = configurer(quartz).build();
        quartz.start();
        Thread.sleep(1500);
        configuration.start();
        Thread.sleep(500);
        report("build(), quartz.start(), configuration.start()", quartz);
        configuration.shutdown();
    }

    @Test
    void quartzStartedAfterStartingTheConfiguration() throws Exception {
        Scheduler quartz = quartzWithADueJob();
        AxonConfiguration configuration = configurer(quartz).start();
        report("after configuration.start(), quartz started by Axon: " + quartz.isStarted(), quartz);
        quartz.start();
        Thread.sleep(1500);
        report("configuration.start(), quartz.start()", quartz);
        configuration.shutdown();
    }

    private void report(String order, Scheduler quartz) throws SchedulerException {
        System.out.println("PROBE Quartz " + order + " -> published=" + published.size() + ", jobs left="
                                   + quartz.getJobKeys(org.quartz.impl.matchers.GroupMatcher.anyGroup()).size());
    }

    private MessagingConfigurer configurer(Scheduler quartz) {
        EventSink recording = new EventSink() {
            @Override
            public CompletableFuture<Void> publish(org.axonframework.messaging.core.unitofwork.ProcessingContext c,
                                                   List<? extends EventMessage> events) {
                published.addAll(events);
                return CompletableFuture.completedFuture(null);
            }

            @Override
            public void describeTo(org.axonframework.common.infra.ComponentDescriptor descriptor) {
            }
        };
        return MessagingConfigurer.create().componentRegistry(Probe::withoutAxonServer)
                .componentRegistry(registry -> registry.registerComponent(
                        EventScheduler.class,
                        config -> QuartzEventScheduler.builder()
                                .scheduler(quartz)
                                .converter(new JacksonConverter())
                                .eventSink(recording)
                                .unitOfWorkFactory(config.getComponent(UnitOfWorkFactory.class))
                                .messageTypeResolver(config.getComponent(MessageTypeResolver.class))
                                .build()));
    }

    private static Scheduler quartzWithADueJob() throws SchedulerException {
        Properties properties = new Properties();
        properties.put("org.quartz.scheduler.instanceName", "probe-" + UUID.randomUUID());
        properties.put("org.quartz.threadPool.threadCount", "1");
        properties.put("org.quartz.threadPool.class", "org.quartz.simpl.SimpleThreadPool");
        Scheduler quartz = new StdSchedulerFactory(properties).getScheduler();
        JobDataMap data = new QuartzEventScheduler.DirectEventJobDataBinder(new JacksonConverter()).toJobData(
                new GenericEventMessage(new MessageType(PaymentDue.class), new PaymentDue("order-1")));
        quartz.scheduleJob(JobBuilder.newJob(FireEventJob.class).withIdentity("event-1", "AxonFramework-Events")
                                     .usingJobData(data).build(),
                           TriggerBuilder.newTrigger().startNow().build());
        return quartz;
    }
}

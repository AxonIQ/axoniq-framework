package probe887;

import org.axonframework.common.configuration.AxonConfiguration;
import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.ScheduleToken;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler;
import org.axonframework.messaging.core.MessageTypeResolver;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;
import org.jobrunr.configuration.JobRunr;
import org.jobrunr.scheduling.JobScheduler;
import org.jobrunr.server.JobActivator;
import org.jobrunr.storage.InMemoryStorageProvider;
import org.jobrunr.jobs.states.StateName;
import org.junit.jupiter.api.*;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;

import static org.awaitility.Awaitility.await;
import static org.jobrunr.server.BackgroundJobServerConfiguration.usingStandardBackgroundJobServerConfiguration;

/**
 * Page: "Cancelling an event that has already fired does nothing. db-scheduler is the exception."
 * Configuration is the page's JobRunr sample. Only the JobRunr retention times are shortened (defaults: a succeeded job
 * becomes DELETED after 36 hours and is removed 72 hours later).
 */
class JobRunrCancelProbeTest {

    record PaymentDue(String orderId) {
    }

    @AfterEach
    void stop() {
        JobRunr.destroy();
    }

    @Test
    void cancelOfAFiredEvent() {
        run("within the retention time (default 36h)", Duration.ofHours(36), Duration.ofHours(72), StateName.SUCCEEDED);
    }

    @Test
    void cancelOfAFiredEventAfterJobRunrMarkedItDeleted() {
        run("after JobRunr marked the job DELETED", Duration.ofMillis(100), Duration.ofHours(72), StateName.DELETED);
    }

    @Test
    void cancelOfAFiredEventAfterJobRunrRemovedIt() {
        run("after JobRunr removed the job", Duration.ofMillis(100), Duration.ofMillis(100), null);
    }

    private void run(String when, Duration deleteAfter, Duration removeAfter, StateName waitFor) {
        InMemoryStorageProvider storage = new InMemoryStorageProvider();
        AtomicReference<AxonConfiguration> axon = new AtomicReference<>();
        JobScheduler jobScheduler = JobRunr.configure()
                .useStorageProvider(storage)
                .useJobActivator(new JobActivator() {
                    @Override
                    public <T> T activateJob(Class<T> type) {
                        return type.cast(axon.get().getComponent(EventScheduler.class));
                    }
                })
                .useBackgroundJobServer(usingStandardBackgroundJobServerConfiguration()
                                                .andPollInterval(Duration.ofMillis(200))
                                                .andDeleteSucceededJobsAfter(deleteAfter)
                                                .andPermanentlyDeleteDeletedJobsAfter(removeAfter))
                .initialize().getJobScheduler();
        axon.set(MessagingConfigurer.create().componentRegistry(registry -> registry.registerComponent(
                EventScheduler.class,
                config -> JobRunrEventScheduler.builder()
                                               .jobScheduler(jobScheduler)
                                               .converter(new JacksonConverter())
                                               .eventSink(config.getComponent(EventSink.class))
                                               .unitOfWorkFactory(config.getComponent(UnitOfWorkFactory.class))
                                               .messageTypeResolver(config.getComponent(MessageTypeResolver.class))
                                               .build()
        )).componentRegistry(Probe::withoutAxonServer).start());

        EventScheduler scheduler = axon.get().getComponent(EventScheduler.class);
        ScheduleToken token = scheduler.schedule(Duration.ofMillis(100), new PaymentDue("order-1"));
        await().atMost(Duration.ofSeconds(40)).until(() -> {
            var jobs = java.util.Arrays.stream(StateName.values()).filter(s -> storage.countJobs(s) > 0).toList();
            return waitFor == null ? jobs.isEmpty() : jobs.contains(waitFor);
        });
        System.out.println("PROBE JobRunr cancel " + when + " -> " + Probe.outcome(() -> scheduler.cancelSchedule(token)));
        System.out.println("PROBE JobRunr second cancel " + when + " -> "
                                   + Probe.outcome(() -> scheduler.cancelSchedule(token)));
        axon.get().shutdown();
    }
}

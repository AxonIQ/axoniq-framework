package probe887;

import org.axonframework.conversion.jackson.JacksonConverter;
import org.axonframework.eventhandling.scheduling.EventScheduler;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler;
import org.axonframework.messaging.core.configuration.MessagingConfigurer;
import org.axonframework.messaging.core.unitofwork.UnitOfWorkFactory;
import org.axonframework.messaging.eventhandling.EventSink;
import org.jobrunr.configuration.JobRunr;
import org.jobrunr.storage.InMemoryStorageProvider;

/** The page's JobRunr sample with only JobRunr on the classpath: no db-scheduler, Quartz or Axon Server connector. */
public class MinimalClasspathProbe {

    public static void main(String[] args) {
        var jobs = JobRunr.configure().useStorageProvider(new InMemoryStorageProvider()).initialize().getJobScheduler();
        var configuration = MessagingConfigurer.create().componentRegistry(registry -> registry.registerComponent(
                EventScheduler.class,
                config -> JobRunrEventScheduler.builder().jobScheduler(jobs).converter(new JacksonConverter())
                        .eventSink(config.getComponent(EventSink.class))
                        .unitOfWorkFactory(config.getComponent(UnitOfWorkFactory.class)).build())).start();
        System.out.println("PROBE minimal classpath -> started with "
                                   + configuration.getComponent(EventScheduler.class).getClass().getSimpleName());
        configuration.shutdown();
        System.exit(0);
    }
}

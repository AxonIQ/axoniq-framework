package probe887af4;

import com.thoughtworks.xstream.XStream;
import org.axonframework.common.jdbc.DataSourceConnectionProvider;
import org.axonframework.common.transaction.NoTransactionManager;
import org.axonframework.eventhandling.EventBus;
import org.axonframework.eventhandling.SimpleEventBus;
import org.axonframework.eventhandling.scheduling.jobrunr.JobRunrEventScheduler;
import org.axonframework.eventhandling.scheduling.quartz.QuartzEventScheduler;
import org.axonframework.eventsourcing.eventstore.EmbeddedEventStore;
import org.axonframework.eventsourcing.eventstore.jdbc.EventTableFactory;
import org.axonframework.eventsourcing.eventstore.jdbc.JdbcEventStorageEngine;
import org.axonframework.eventsourcing.eventstore.jdbc.MySqlEventTableFactory;
import org.axonframework.serialization.Serializer;
import org.axonframework.serialization.json.JacksonSerializer;
import org.axonframework.serialization.xml.XStreamSerializer;
import org.h2.jdbcx.JdbcDataSource;
import org.jobrunr.scheduling.JobScheduler;
import org.jobrunr.storage.InMemoryStorageProvider;
import org.junit.jupiter.api.*;
import org.quartz.JobDetail;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.impl.StdSchedulerFactory;
import org.quartz.impl.matchers.GroupMatcher;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Page, rolling upgrade section: an event with a payload class the Axon Framework 4 node does not have "fails" there.
 * Runs Axon Framework 4 with each serializer, on a plain event bus and on a JDBC event store.
 */
class UnreadableEventOnAf4ProbeTest {

    public record PaymentDue(String orderId) {
    }

    @Test
    void unreadableEvent() throws Exception {
        for (String serializerName : List.of("Jackson", "XStream")) {
            Serializer serializer = serializerName.equals("Jackson") ? JacksonSerializer.defaultSerializer() : xStream();
            for (String busName : List.of("SimpleEventBus", "EmbeddedEventStore")) {
                String label = "PROBE AF4 " + serializerName + ", " + busName + ", ";
                List<String> seen = new CopyOnWriteArrayList<>();
                System.out.println(label + "Quartz: " + quartz(serializer, bus(busName, serializer, seen)) + ", published " + seen);
                seen.clear();
                System.out.println(label + "JobRunr: " + jobRunr(serializer, bus(busName, serializer, seen)) + ", published " + seen);
            }
        }
    }

    private String quartz(Serializer serializer, EventBus bus) throws Exception {
        Properties properties = new Properties();
        properties.put("org.quartz.scheduler.instanceName", UUID.randomUUID().toString());
        properties.put("org.quartz.threadPool.threadCount", "1");
        Scheduler quartz = new StdSchedulerFactory(properties).getScheduler();
        QuartzEventScheduler scheduler = QuartzEventScheduler.builder().scheduler(quartz).eventBus(bus)
                                                             .serializer(serializer).build();
        scheduler.schedule(Duration.ofMillis(500), new PaymentDue("order-1"));
        // What an Axon Framework 5 node writes for a class this node doesn't have.
        JobKey key = quartz.getJobKeys(GroupMatcher.anyGroup()).iterator().next();
        JobDetail job = quartz.getJobDetail(key);
        job.getJobDataMap().replaceAll((k, v) -> PaymentDue.class.getName().equals(v) ? "com.example.NewPaymentDue" : v);
        quartz.addJob(job, true, true);
        quartz.start();
        Thread.sleep(2000);
        int left = quartz.getJobKeys(GroupMatcher.anyGroup()).size();
        quartz.shutdown();
        return "jobs left " + left;
    }

    /** Calls the method the stored JobRunr job calls; JobRunr retries the job when it throws. */
    private String jobRunr(Serializer serializer, EventBus bus) {
        JobRunrEventScheduler scheduler = JobRunrEventScheduler.builder()
                .jobScheduler(new JobScheduler(new InMemoryStorageProvider())).eventBus(bus).serializer(serializer).build();
        String payload = serializer.serialize(new PaymentDue("order-1"), String.class).getData();
        try {
            scheduler.publish(payload, "com.example.NewPaymentDue");
            return "job succeeds";
        } catch (Throwable e) {
            return "job fails with " + e;
        }
    }

    private static EventBus bus(String name, Serializer serializer, List<String> seen) {
        EventBus bus;
        if (name.equals("SimpleEventBus")) {
            bus = SimpleEventBus.builder().build();
        } else {
            JdbcDataSource dataSource = new JdbcDataSource();
            dataSource.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1");
            JdbcEventStorageEngine engine = JdbcEventStorageEngine.builder()
                    .connectionProvider(new DataSourceConnectionProvider(dataSource))
                    .transactionManager(NoTransactionManager.instance())
                    .eventSerializer(serializer).snapshotSerializer(serializer).build();
            EventTableFactory tables = MySqlEventTableFactory.INSTANCE;
            engine.createSchema(tables);
            bus = EmbeddedEventStore.builder().storageEngine(engine).build();
        }
        bus.subscribe(events -> events.forEach(event -> seen.add(event.getPayloadType().getSimpleName())));
        return bus;
    }

    private static Serializer xStream() {
        XStream xStream = new XStream();
        xStream.allowTypesByWildcard(new String[]{"probe887af4.**", "org.axonframework.**"});
        return XStreamSerializer.builder().xStream(xStream).build();
    }
}

package probe887;

import com.github.kagkarlsson.scheduler.Scheduler;
import com.github.kagkarlsson.scheduler.task.Task;
import org.axonframework.deadline.dbscheduler.DbSchedulerDeadlineManager;
import org.axonframework.deadline.dbscheduler.DbSchedulerDeadlineManagerSupplier;
import org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerEventScheduler;
import org.axonframework.eventhandling.scheduling.dbscheduler.DbSchedulerEventSchedulerSupplier;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/**
 * Page, db-scheduler section: a plain Scheduler for events, next to pending deadlines. The Scheduler is the page's
 * sample; only deleteUnresolvedAfter is shortened, from 14 days to 1 second.
 */
class DeadlineTaskProbeTest {

    @Test
    void onlyTheEventTask() throws Exception {
        run("only the event task", eventTask());
    }

    @Test
    void theEventTaskAndTheDeadlineTask() throws Exception {
        run("event task and deadline task", eventTask(),
            DbSchedulerDeadlineManager.binaryTask(new DbSchedulerDeadlineManagerSupplier()));
    }

    private static Task<?> eventTask() {
        return DbSchedulerEventScheduler.binaryTask(new DbSchedulerEventSchedulerSupplier());
    }

    private void run(String label, Task<?>... tasks) throws Exception {
        JdbcDataSource dataSource = new JdbcDataSource();
        dataSource.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        new ResourceDatabasePopulator(new ClassPathResource("db-scheduler.sql")).execute(dataSource);
        JdbcTemplate jdbc = new JdbcTemplate(dataSource);
        String deadlineTask = DbSchedulerDeadlineManager.binaryTask(new DbSchedulerDeadlineManagerSupplier()).getName();
        jdbc.update("insert into scheduled_tasks (task_name, task_instance, execution_time, picked, version)"
                            + " values (?, 'deadline-1', ?, false, 1)", deadlineTask, Timestamp.from(Instant.now()));
        Scheduler scheduler = Scheduler.create(dataSource, tasks)
                                       .pollingInterval(Duration.ofMillis(200))
                                       .heartbeatInterval(Duration.ofSeconds(1))
                                       .deleteUnresolvedAfter(Duration.ofSeconds(1))
                                       .build();
        scheduler.start();
        Thread.sleep(8000);
        scheduler.stop();
        System.out.println("PROBE deadline task [" + label + "]: pending " + deadlineTask + " deadlines left = "
                                   + jdbc.queryForObject("select count(*) from scheduled_tasks", Integer.class));
    }
}

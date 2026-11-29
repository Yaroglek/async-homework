package demo.serviceb;

import demo.messaging.JobMessages;
import demo.messaging.Outbox;
import java.time.Instant;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

@Component
public class TaskWorker {
    private final JdbcTemplate jdbc;
    private final Outbox outbox;
    private final TransactionTemplate transactions;

    public TaskWorker(JdbcTemplate jdbc, Outbox outbox, TransactionTemplate transactions) {
        this.jdbc = jdbc;
        this.outbox = outbox;
        this.transactions = transactions;
    }

    @RabbitListener(queues = "tasks")
    public void process(JobMessages.Task task, Message message) throws InterruptedException {
        if (Boolean.TRUE.equals(jdbc.queryForObject(
                "SELECT EXISTS (SELECT 1 FROM worker_jobs WHERE job_id = ?)", Boolean.class, task.id()))) {
            return;
        }
        boolean failed = task.subject() == null || task.subject().isBlank();
        String result = null;
        if (!failed) {
            Thread.sleep(2500);
            result = "Completed task: " + task.subject();
        }
        var event = new JobMessages.Result(task.id(), result, Instant.now().toString(),
                failed ? "subject must not be blank" : null);
        transactions.executeWithoutResult(transaction -> saveResult(event, failed, message));
    }

    private void saveResult(JobMessages.Result event, boolean failed, Message message) {
        if (!outbox.firstDelivery("task-worker", message, event.id())) {
            return;
        }
        int inserted = jdbc.update("""
                INSERT INTO worker_jobs (job_id, status, result, error) VALUES (?, ?, ?, ?)
                ON CONFLICT DO NOTHING
                """, event.id(), failed ? "FAILED" : "DONE", event.result(), event.error());
        if (inserted == 1) {
            outbox.enqueue(failed ? JobMessages.Type.JOB_FAILED : JobMessages.Type.JOB_COMPLETED, event);
        }
    }
}

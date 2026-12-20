package demo.servicea;

import demo.messaging.JobMessages;
import demo.messaging.Outbox;
import java.util.Optional;
import java.util.UUID;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class JobService {
    private final JdbcTemplate jdbc;
    private final Outbox outbox;

    public JobService(JdbcTemplate jdbc, Outbox outbox) {
        this.jdbc = jdbc;
        this.outbox = outbox;
    }

    @Transactional
    public JobApi.JobView accept(String subject) {
        String id = UUID.randomUUID().toString();
        jdbc.update("INSERT INTO jobs (id, status) VALUES (?, 'ACCEPTED')", id);
        outbox.enqueue(JobMessages.Type.JOB_ACCEPTED, new JobMessages.Task(id, subject));
        return new JobApi.JobView(id, "ACCEPTED", null);
    }

    public Optional<JobApi.JobView> find(String id) {
        return jdbc.query("SELECT id, status, result FROM jobs WHERE id = ?",
                (row, number) -> new JobApi.JobView(row.getString("id"), row.getString("status"),
                        row.getString("result")), id).stream().findFirst();
    }

    @RabbitListener(queues = "results")
    @Transactional
    public void applyResult(JobMessages.Result result, Message message) {
        String type = message.getMessageProperties().getType();
        boolean failed = JobMessages.Type.JOB_FAILED.name().equals(type);
        if (type != null && !failed && !JobMessages.Type.JOB_COMPLETED.name().equals(type)) {
            throw new AmqpRejectAndDontRequeueException("Unexpected result type: " + type);
        }
        if (!outbox.firstDelivery("job-result", message, result.id())) {
            return;
        }
        jdbc.update("""
                UPDATE jobs SET status = ?, result = ?, error = ?
                WHERE id = ? AND status = 'ACCEPTED'
                """, failed ? "FAILED" : "DONE", result.result(), result.error(), result.id());
    }
}

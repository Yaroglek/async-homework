package demo.serviceb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import demo.messaging.JobMessages;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:worker;MODE=PostgreSQL",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "outbox.poll.enabled=false"
})
class TaskWorkerTest {
    @Autowired TaskWorker worker;
    @Autowired JdbcTemplate jdbc;

    @Test
    void repeatedTaskStoresOneResultAndOneEvent() throws InterruptedException {
        var task = new JobMessages.Task(UUID.randomUUID().toString(), "test");
        var message = delivery();
        worker.process(task, message);
        worker.process(task, message);
        worker.process(task, delivery());

        assertThat(jdbc.queryForObject("SELECT result FROM worker_jobs WHERE job_id = ?", String.class, task.id()))
                .isEqualTo("Completed task: test");
        assertThat(resultEvents(task.id())).isEqualTo(1);
    }

    @Test
    void outboxFailureRollsBackResultAndDeduplication() throws InterruptedException {
        var task = new JobMessages.Task(UUID.randomUUID().toString(), "");
        var message = delivery();
        jdbc.execute("ALTER TABLE outbox ADD CONSTRAINT reject_failed CHECK (event_type <> 'JOB_FAILED')");
        try {
            assertThatThrownBy(() -> worker.process(task, message)).isInstanceOf(DataIntegrityViolationException.class);
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM worker_jobs WHERE job_id = ?", Integer.class, task.id()))
                    .isZero();
            assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM processed WHERE message_id = ?", Integer.class,
                    message.getMessageProperties().getMessageId())).isZero();
            assertThat(resultEvents(task.id())).isZero();
        } finally {
            jdbc.execute("ALTER TABLE outbox DROP CONSTRAINT reject_failed");
        }

        worker.process(task, message);
        assertThat(jdbc.queryForObject("SELECT status FROM worker_jobs WHERE job_id = ?", String.class, task.id()))
                .isEqualTo("FAILED");
        assertThat(resultEvents(task.id())).isEqualTo(1);
    }

    private int resultEvents(String id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE payload LIKE ?", Integer.class,
                "%" + id + "%");
    }

    private Message delivery() {
        MessageProperties properties = new MessageProperties();
        properties.setMessageId(UUID.randomUUID().toString());
        return new Message(new byte[0], properties);
    }
}

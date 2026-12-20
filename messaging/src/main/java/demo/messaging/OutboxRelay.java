package demo.messaging;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;

public class OutboxRelay {
    private final JdbcTemplate jdbc;
    private final RabbitTemplate rabbit;

    public OutboxRelay(JdbcTemplate jdbc, RabbitTemplate rabbit) {
        this.jdbc = jdbc;
        this.rabbit = rabbit;
    }

    @Transactional
    public boolean publishNext() {
        var pending = jdbc.query("""
                SELECT id, event_type, payload FROM outbox
                WHERE published_at IS NULL
                ORDER BY created_at, id
                LIMIT 1 FOR UPDATE SKIP LOCKED
                """, (row, number) -> new Entry(row.getObject("id", UUID.class),
                JobMessages.Type.valueOf(row.getString("event_type")), row.getString("payload")));

        if (pending.isEmpty()) {
            return false;
        }

        Entry entry = pending.get(0);
        Message message = MessageBuilder.withBody(entry.payload().getBytes(StandardCharsets.UTF_8))
                .setMessageId(entry.id().toString())
                .setType(entry.type().name())
                .setContentType(MessageProperties.CONTENT_TYPE_JSON)
                .setDeliveryMode(MessageDeliveryMode.PERSISTENT)
                .build();
        CorrelationData correlation = new CorrelationData();
        rabbit.send("", entry.type().queue(), message, correlation);
        awaitConfirmation(correlation);
        jdbc.update("UPDATE outbox SET published_at = CURRENT_TIMESTAMP WHERE id = ?", entry.id());
        return true;
    }

    private void awaitConfirmation(CorrelationData correlation) {
        try {
            var confirm = correlation.getFuture().get(5, TimeUnit.SECONDS);
            if (!confirm.isAck() || correlation.getReturned() != null) {
                throw new IllegalStateException("RabbitMQ did not confirm a routed outbox message");
            }
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Publisher confirm interrupted", error);
        } catch (ExecutionException | TimeoutException error) {
            throw new IllegalStateException("Publisher confirm failed", error);
        }
    }

    private record Entry(UUID id, JobMessages.Type type, String payload) {}
}

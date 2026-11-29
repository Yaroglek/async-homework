package demo.messaging;

import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

public class Outbox {
    private final JdbcTemplate jdbc;
    private final Jackson2JsonMessageConverter converter;

    public Outbox(JdbcTemplate jdbc, Jackson2JsonMessageConverter converter) {
        this.jdbc = jdbc;
        this.converter = converter;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(JobMessages.Type type, Object event) {
        byte[] body = converter.toMessage(event, new MessageProperties()).getBody();
        jdbc.update("INSERT INTO outbox (id, event_type, payload) VALUES (?, ?, ?)",
                UUID.randomUUID(), type.name(), new String(body, StandardCharsets.UTF_8));
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public boolean firstDelivery(String consumer, Message message, String jobId) {
        String messageId = message.getMessageProperties().getMessageId();
        if (messageId == null) {
            messageId = "legacy:" + jobId;
        }
        return jdbc.update("""
                INSERT INTO processed (consumer, message_id) VALUES (?, ?)
                ON CONFLICT DO NOTHING
                """, consumer, messageId) == 1;
    }
}

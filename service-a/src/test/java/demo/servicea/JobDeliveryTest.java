package demo.servicea;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import demo.messaging.JobMessages;
import demo.messaging.Outbox;
import demo.messaging.OutboxRelay;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.AbstractMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.amqp.rabbit.listener.api.ChannelAwareMessageListener;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.TransactionTemplate;

@SpringBootTest(classes = ServiceAApplication.class, webEnvironment = SpringBootTest.WebEnvironment.NONE, properties = {
        "spring.datasource.url=jdbc:h2:mem:recipient;MODE=PostgreSQL",
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "outbox.poll.enabled=false"
})
class JobDeliveryTest {
    @Autowired JobApi api;
    @Autowired JdbcTemplate jdbc;
    @Autowired Jackson2JsonMessageConverter converter;
    @Autowired RabbitListenerEndpointRegistry listeners;

    @ParameterizedTest
    @EnumSource(value = JobMessages.Type.class, names = {"JOB_COMPLETED", "JOB_FAILED"})
    void repeatedResultHasOneEffect(JobMessages.Type type) throws Exception {
        var accepted = api.submit(new JobApi.TaskRequest("test"));
        boolean failed = type == JobMessages.Type.JOB_FAILED;
        var event = new JobMessages.Result(accepted.id(), failed ? null : "done", null,
                failed ? "bad task" : null);
        Message message = converter.toMessage(event, new MessageProperties());
        String id = UUID.randomUUID().toString();
        message.getMessageProperties().setMessageId(id);
        message.getMessageProperties().setType(type.name());

        deliver(message);
        var first = api.get(accepted.id());
        deliver(message);

        assertThat(first.status()).isEqualTo(failed ? "FAILED" : "DONE");
        assertThat(first.result()).isEqualTo(event.result());
        assertThat(api.get(accepted.id())).isEqualTo(first);
        assertThat(processedCount(id)).isEqualTo(1);

        message.getMessageProperties().setMessageId(UUID.randomUUID().toString());
        message.getMessageProperties().setType(failed ? "JOB_COMPLETED" : "JOB_FAILED");
        deliver(message);
        assertThat(api.get(accepted.id())).isEqualTo(first);
    }

    @Test
    void restartAfterPublishRedeliversSameMessage(@TempDir Path directory) throws Exception {
        String url = "jdbc:h2:file:" + directory.resolve("producer") + ";MODE=PostgreSQL;WRITE_DELAY=0";
        var accepted = api.submit(new JobApi.TaskRequest("test"));
        assertThat(api.get(accepted.id()).status()).isEqualTo("ACCEPTED");
        var event = new JobMessages.Result(accepted.id(), "done", null, null);
        List<Message> sent = new ArrayList<>();
        var rabbit = mock(RabbitTemplate.class);
        doAnswer(call -> {
            sent.add(call.getArgument(2));
            CorrelationData correlation = call.getArgument(3);
            correlation.getFuture().complete(new CorrelationData.Confirm(true, null));
            return null;
        }).when(rabbit).send(eq(""), eq("results"), any(Message.class), any(CorrelationData.class));

        try (var producer = startProducer(url, rabbit, true)) {
            var producerJdbc = producer.getBean(JdbcTemplate.class);
            var transaction = new TransactionTemplate(producer.getBean(DataSourceTransactionManager.class));
            transaction.executeWithoutResult(status ->
                    new Outbox(producerJdbc, converter).enqueue(JobMessages.Type.JOB_COMPLETED, event));
            assertThatThrownBy(producer.getBean(OutboxRelay.class)::publishNext)
                    .isInstanceOf(IllegalStateException.class).hasMessage("relay stopped before marking");
            assertThat(sent).hasSize(1);
            assertThat(countPending(producerJdbc)).isEqualTo(1);
        }
        deliver(sent.get(0));
        var first = api.get(accepted.id());

        try (var restarted = startProducer(url, rabbit, false)) {
            OutboxRelay relay = restarted.getBean(OutboxRelay.class);
            assertThat(relay.publishNext()).isTrue();
            assertThat(countPending(restarted.getBean(JdbcTemplate.class))).isZero();
            assertThat(relay.publishNext()).isFalse();
        }

        assertThat(sent).hasSize(2);
        String id = sent.get(0).getMessageProperties().getMessageId();
        assertThat(sent.get(1).getMessageProperties().getMessageId()).isEqualTo(id);
        assertThat(sent.get(1).getBody()).isEqualTo(sent.get(0).getBody());
        deliver(sent.get(1));
        assertThat(first.status()).isEqualTo("DONE");
        assertThat(first.result()).isEqualTo("done");
        assertThat(api.get(accepted.id())).isEqualTo(first);
        assertThat(processedCount(id)).isEqualTo(1);
    }

    private void deliver(Message message) throws Exception {
        var container = (AbstractMessageListenerContainer) listeners.getListenerContainers().iterator().next();
        ((ChannelAwareMessageListener) container.getMessageListener()).onMessage(message, null);
    }

    private int processedCount(String id) {
        return jdbc.queryForObject("SELECT COUNT(*) FROM processed WHERE message_id = ?", Integer.class, id);
    }

    private int countPending(JdbcTemplate producer) {
        return producer.queryForObject("SELECT COUNT(*) FROM outbox WHERE published_at IS NULL", Integer.class);
    }

    private AnnotationConfigApplicationContext startProducer(String url, RabbitTemplate rabbit, boolean stopBeforeMark) {
        var dataSource = new DriverManagerDataSource(url, "sa", "");
        new ResourceDatabasePopulator(new ClassPathResource("db/messaging.sql")).execute(dataSource);
        JdbcTemplate producer = new JdbcTemplate(dataSource);
        if (stopBeforeMark) {
            producer = spy(producer);
            doThrow(new IllegalStateException("relay stopped before marking")).when(producer)
                    .update(eq("UPDATE outbox SET published_at = CURRENT_TIMESTAMP WHERE id = ?"), any(UUID.class));
        }
        var context = new AnnotationConfigApplicationContext();
        context.getBeanFactory().registerSingleton("jdbcTemplate", producer);
        context.getBeanFactory().registerSingleton("rabbitTemplate", rabbit);
        context.registerBean(DataSourceTransactionManager.class, () -> new DataSourceTransactionManager(dataSource));
        context.register(RelayTransactions.class, OutboxRelay.class);
        context.refresh();
        return context;
    }

    @TestConfiguration(proxyBeanMethods = false)
    @EnableTransactionManagement
    static class RelayTransactions {}
}

package demo.messaging;

import org.springframework.amqp.core.Queue;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@Import({Outbox.class, OutboxRelay.class, OutboxPoller.class})
public class MessagingConfiguration {
    @Bean
    Queue tasksQueue() {
        return new Queue("tasks", true);
    }

    @Bean
    Queue resultsQueue() {
        return new Queue("results", true);
    }

    @Bean
    Jackson2JsonMessageConverter jsonMessageConverter() {
        return new Jackson2JsonMessageConverter();
    }
}

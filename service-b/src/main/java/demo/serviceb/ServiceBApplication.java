package demo.serviceb;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.support.converter.Jackson2JsonMessageConverter;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class ServiceBApplication {
    public static void main(String[] args) { SpringApplication.run(ServiceBApplication.class, args); }
    @Bean Queue tasksQueue() { return new Queue("tasks", true); }
    @Bean Queue resultsQueue() { return new Queue("results", true); }
    @Bean Jackson2JsonMessageConverter jsonMessageConverter() { return new Jackson2JsonMessageConverter(); }
}

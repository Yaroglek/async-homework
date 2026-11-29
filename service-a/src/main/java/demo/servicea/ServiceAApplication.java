package demo.servicea;

import demo.messaging.MessagingConfiguration;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Import;

@SpringBootApplication
@Import(MessagingConfiguration.class)
public class ServiceAApplication {
    public static void main(String[] args) { SpringApplication.run(ServiceAApplication.class, args); }
}

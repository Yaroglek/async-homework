package demo.serviceb;

import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;
import com.rabbitmq.client.Channel;

@Component
public class TaskWorker {
    private final RabbitTemplate rabbit;
    private final Set<String> completed = ConcurrentHashMap.newKeySet();
    public TaskWorker(RabbitTemplate rabbit) { this.rabbit = rabbit; }

    @RabbitListener(queues = "tasks")
    public void process(TaskMessage task, Message message, Channel channel) throws Exception {
        long tag = message.getMessageProperties().getDeliveryTag();
        try {
            if (completed.contains(task.id())) {
                System.out.println("Duplicate task " + task.id() + " ignored");
                channel.basicAck(tag, false);
                return;
            }
            System.out.println("Processing " + task.id() + ": " + task.subject());
            Thread.sleep(2500);
            rabbit.convertAndSend("results", new JobCompleted(task.id(), "Completed task: " + task.subject(), Instant.now().toString()));
            completed.add(task.id());
            channel.basicAck(tag, false);
            System.out.println("Completed " + task.id());
        } catch (Exception e) {
            channel.basicNack(tag, false, true);
            System.err.println("Task " + task.id() + " failed and was requeued: " + e.getMessage());
            if (e instanceof InterruptedException) Thread.currentThread().interrupt();
        }
    }
    public record TaskMessage(String id, String subject) {}
    public record JobCompleted(String id, String result, String completedAt) {}
}

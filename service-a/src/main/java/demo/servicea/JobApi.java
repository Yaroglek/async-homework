package demo.servicea;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/jobs")
public class JobApi {
    private final RabbitTemplate rabbit;
    private final Map<String, JobView> jobs = new ConcurrentHashMap<>();
    public JobApi(RabbitTemplate rabbit) { this.rabbit = rabbit; }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public JobView submit(@RequestBody TaskRequest request) {
        if (request == null || request.subject() == null || request.subject().isBlank())
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "subject must not be blank");
        String id = UUID.randomUUID().toString();
        JobView accepted = new JobView(id, "ACCEPTED", null);
        jobs.put(id, accepted);
        try { rabbit.convertAndSend("tasks", new TaskMessage(id, request.subject())); }
        catch (RuntimeException e) { jobs.remove(id); throw e; }
        return accepted;
    }

    @GetMapping("/{id}")
    public JobView get(@PathVariable String id) {
        JobView job = jobs.get(id);
        if (job == null) throw new ResponseStatusException(HttpStatus.NOT_FOUND, "job not found");
        return job;
    }

    @RabbitListener(queues = "results")
    public void completed(JobCompleted event) {
        jobs.computeIfPresent(event.id(), (id, old) -> new JobView(id, "DONE", event.result()));
    }
    public record TaskRequest(String subject) {}
    public record TaskMessage(String id, String subject) {}
    public record JobCompleted(String id, String result, String completedAt) {}
    public record JobView(String id, String status, String result) {}
}

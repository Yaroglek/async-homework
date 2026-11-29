package demo.servicea;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/jobs")
public class JobApi {
    private final JobService jobs;

    public JobApi(JobService jobs) {
        this.jobs = jobs;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public JobView submit(@RequestBody TaskRequest request) {
        if (request == null || request.subject() == null || request.subject().isBlank()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "subject must not be blank");
        }
        return jobs.accept(request.subject());
    }

    @GetMapping("/{id}")
    public JobView get(@PathVariable String id) {
        return jobs.find(id).orElseThrow(
                () -> new ResponseStatusException(HttpStatus.NOT_FOUND, "job not found"));
    }

    public record TaskRequest(String subject) {}
    public record JobView(String id, String status, String result) {}
}

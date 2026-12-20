package demo.messaging;

public final class JobMessages {
    private JobMessages() {}

    public enum Type {
        JOB_ACCEPTED("tasks"),
        JOB_COMPLETED("results"),
        JOB_FAILED("results");

        private final String queue;

        Type(String queue) {
            this.queue = queue;
        }

        public String queue() {
            return queue;
        }
    }

    public record Task(String id, String subject) {}
    public record Result(String id, String result, String completedAt, String error) {}
}

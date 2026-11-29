package demo.messaging;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;

@ConditionalOnProperty(name = "outbox.poll.enabled", matchIfMissing = true)
class OutboxPoller {
    private final OutboxRelay relay;

    OutboxPoller(OutboxRelay relay) {
        this.relay = relay;
    }

    @Scheduled(fixedDelayString = "${outbox.poll.delay-ms:250}")
    void publish() {
        relay.publishNext();
    }
}

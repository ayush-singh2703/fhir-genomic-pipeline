package genomicpipeline.mocklab.lab;

import genomicpipeline.mocklab.event.EventJson;
import genomicpipeline.mocklab.event.LabEvents;
import genomicpipeline.mocklab.event.LabEvents.LabAcknowledgement;
import genomicpipeline.mocklab.event.LabEvents.LabRequest;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * The simulated laboratory: receives a lab request, "processes" it for a
 * configurable time, and returns an acknowledgement on lab.acks.
 */
@Slf4j
@Component
public class LabRequestListener {

    private static final long SEND_TIMEOUT_SECONDS = 5;
    private static final String OUTCOME_ACCEPTED = "ACCEPTED";

    private final EventJson eventJson;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final long delayMs;
    private final long delayJitterMs;

    public LabRequestListener(EventJson eventJson,
                              KafkaTemplate<String, String> kafkaTemplate,
                              @Value("${mocklab.delay-ms}") long delayMs,
                              @Value("${mocklab.delay-jitter-ms}") long delayJitterMs) {
        this.eventJson = eventJson;
        this.kafkaTemplate = kafkaTemplate;
        this.delayMs = delayMs;
        this.delayJitterMs = delayJitterMs;
    }

    @KafkaListener(id = "labRequestListener", topics = LabEvents.LAB_REQUESTS, groupId = LabEvents.GROUP_LAB)
    public void onLabRequest(ConsumerRecord<String, String> record) throws InterruptedException {
        LabRequest request = eventJson.read(record.value(), LabRequest.class);

        Thread.sleep(turnaroundMs());

        LabAcknowledgement ack = new LabAcknowledgement(
                request.orderId(), request.priority(), OUTCOME_ACCEPTED, Instant.now());
        try {
            kafkaTemplate.send(LabEvents.LAB_ACKS, String.valueOf(request.orderId()), eventJson.write(ack))
                    .get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (ExecutionException | TimeoutException e) {
            // Rethrow so the default error handler retries the record
            throw new IllegalStateException("Could not send lab acknowledgement for order " + request.orderId(), e);
        }
    }

    private long turnaroundMs() {
        if (delayJitterMs <= 0) {
            return Math.max(0, delayMs);
        }
        long jitter = ThreadLocalRandom.current().nextLong(-delayJitterMs, delayJitterMs + 1);
        return Math.max(0, delayMs + jitter);
    }
}

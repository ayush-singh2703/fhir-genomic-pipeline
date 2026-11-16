package genomicpipeline.processingservice.pipeline;

import genomicpipeline.processingservice.event.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * Marks dead-lettered orders as DLQ in the database. Retries the update itself
 * (the database may be down at that moment) instead of using the retry
 * strategy under test, so the DLQ bookkeeping is identical in all systems.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class DeadLetterListener {

    private static final int MAX_UPDATE_ATTEMPTS = 300;
    private static final long UPDATE_RETRY_DELAY_MS = 1000;

    private final OrderStateRepository orderStateRepository;

    @KafkaListener(id = "deadLetterListener",
            topics = {Topics.ORDER_CREATED_DLQ, Topics.LAB_ACKS_DLQ},
            groupId = Topics.GROUP_DLQ)
    public void onDeadLetter(ConsumerRecord<String, String> record) {
        long orderId;
        try {
            orderId = Long.parseLong(record.key());
        } catch (NumberFormatException e) {
            log.warn("DLQ record without a numeric order key on {}", record.topic());
            return;
        }
        String error = headerValue(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE);

        for (int attempt = 1; attempt <= MAX_UPDATE_ATTEMPTS; attempt++) {
            try {
                orderStateRepository.markDeadLettered(orderId, error);
                return;
            } catch (Exception e) {
                log.debug("DLQ status update for order {} failed (attempt {}): {}", orderId, attempt, e.getMessage());
                sleep();
            }
        }
        log.error("Could not mark order {} as DLQ after {} attempts", orderId, MAX_UPDATE_ATTEMPTS);
    }

    private static String headerValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private static void sleep() {
        try {
            Thread.sleep(UPDATE_RETRY_DELAY_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

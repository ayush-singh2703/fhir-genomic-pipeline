package genomicpipeline.processingservice.retry;

import genomicpipeline.processingservice.event.EventJson;
import genomicpipeline.processingservice.event.Events.PipelineEvent;
import genomicpipeline.processingservice.event.Topics;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/**
 * Writes retry/DLQ decisions to pipeline.events. Kafka (not the database) is
 * used so the events survive a database outage and a service crash; the
 * experiment runner counts retries from this topic.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class PipelineEventPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final EventJson eventJson;

    public void publish(PipelineEvent event) {
        try {
            kafkaTemplate.send(Topics.PIPELINE_EVENTS, event.orderId(), eventJson.write(event));
        } catch (Exception e) {
            // Metrics must never break order processing
            log.warn("Could not publish pipeline event for order {}: {}", event.orderId(), e.getMessage());
        }
    }
}

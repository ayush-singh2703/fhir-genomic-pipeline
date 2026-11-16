package genomicpipeline.processingservice.pipeline;

import genomicpipeline.processingservice.event.EventJson;
import genomicpipeline.processingservice.event.Events.LabAcknowledgement;
import genomicpipeline.processingservice.event.Topics;
import genomicpipeline.processingservice.exception.PermanentOrderException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/** Final stage: the lab acknowledgement marks the order COMPLETED. */
@Slf4j
@Component
@RequiredArgsConstructor
public class LabAcknowledgementListener {

    private final EventJson eventJson;
    private final OrderStateRepository orderStateRepository;

    @KafkaListener(id = "labAckListener", topics = Topics.LAB_ACKS, groupId = Topics.GROUP_ACKS)
    public void onLabAcknowledgement(ConsumerRecord<String, String> record) {
        LabAcknowledgement ack = eventJson.read(record.value(), LabAcknowledgement.class);
        if (ack.orderId() == null) {
            throw new PermanentOrderException("Lab acknowledgement without orderId");
        }
        if (orderStateRepository.markCompleted(ack.orderId(), ack.acknowledgedAt()) == 0) {
            // Duplicate acknowledgement (after a re-delivery) or order already in the DLQ
            log.debug("Order {} already completed or dead-lettered", ack.orderId());
        }
    }
}

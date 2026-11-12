package genomicpipeline.processingservice.pipeline;

import genomicpipeline.processingservice.event.EventJson;
import genomicpipeline.processingservice.event.Events.LabRequest;
import genomicpipeline.processingservice.event.Events.OrderCreatedEvent;
import genomicpipeline.processingservice.event.Topics;
import genomicpipeline.processingservice.exception.PermanentOrderException;
import genomicpipeline.processingservice.exception.TransientProcessingException;
import genomicpipeline.processingservice.fault.FaultInjector;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Pipeline stages for a new order:
 *   1. validation      - supported genomic test? (permanent failure if not)
 *   2. PROCESSING      - status update in the pipeline database
 *   3. specimen        - simulated registry call (may fail transiently)
 *   4. ROUTED_TO_LAB   - status update, then the lab request is published
 *
 * Any exception goes to the configured error handler (fixed retry or AORA).
 * The offset is committed only after the method returns.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class OrderProcessingListener {

    private static final long SEND_TIMEOUT_SECONDS = 5;

    private final EventJson eventJson;
    private final TestCatalogue testCatalogue;
    private final OrderStateRepository orderStateRepository;
    private final SpecimenRegistrySimulator specimenRegistry;
    private final FaultInjector faultInjector;
    private final KafkaTemplate<String, String> kafkaTemplate;

    @KafkaListener(id = "orderCreatedListener", topics = Topics.ORDER_CREATED, groupId = Topics.GROUP_ORDERS)
    public void onOrderCreated(ConsumerRecord<String, String> record) {
        OrderCreatedEvent order = eventJson.read(record.value(), OrderCreatedEvent.class);
        if (order.orderId() == null) {
            throw new PermanentOrderException("OrderCreated event without orderId");
        }

        // Stage 1: validation
        if (!testCatalogue.isSupported(order.testCode())) {
            throw new PermanentOrderException("Unsupported genomic test code: " + order.testCode());
        }

        // Stage 2: PROCESSING (0 rows = unknown or already finished order -> skip)
        if (orderStateRepository.markProcessing(order.orderId()) == 0) {
            log.info("Order {} already finished or unknown, skipping", order.orderId());
            return;
        }

        // Stage 3: specimen registration
        specimenRegistry.registerSpecimen(order);

        // Stage 4: route to the laboratory
        orderStateRepository.markRoutedToLab(order.orderId());

        // Fault scenario "crash after DB write": the status is saved but the lab
        // request is not sent and the offset is not committed. On restart Kafka
        // re-delivers this message and the stages above run again (idempotently).
        faultInjector.crashIfArmedAfterDatabaseWrite(order.orderId());

        LabRequest labRequest = new LabRequest(order.orderId(), order.testCode(), order.priority(), Instant.now());
        send(Topics.LAB_REQUESTS, String.valueOf(order.orderId()), eventJson.write(labRequest));
    }

    private void send(String topic, String key, String payload) {
        try {
            kafkaTemplate.send(topic, key, payload).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new TransientProcessingException("Interrupted while sending to " + topic, e);
        } catch (ExecutionException | TimeoutException e) {
            throw new TransientProcessingException("Kafka unavailable while sending to " + topic, e);
        }
    }
}

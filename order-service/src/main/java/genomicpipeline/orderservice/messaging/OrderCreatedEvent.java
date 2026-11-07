package genomicpipeline.orderservice.messaging;

import genomicpipeline.orderservice.common.OrderPriority;

import java.time.Instant;

/**
 * First event of the pipeline, published to the order.created topic.
 * priority mirrors FHIR ServiceRequest.priority and is what AORA reads.
 */
public record OrderCreatedEvent(
        Long orderId,
        Long patientId,
        Long serviceRequestId,
        String testCode,
        OrderPriority priority,
        Instant createdAt
) {
}

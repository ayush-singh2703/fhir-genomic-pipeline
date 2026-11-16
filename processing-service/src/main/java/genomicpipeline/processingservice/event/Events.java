package genomicpipeline.processingservice.event;

import java.time.Instant;

/** Event payloads exchanged over Kafka (serialised as JSON strings). */
public final class Events {

    /** Published by the Order Service on order.created. */
    public record OrderCreatedEvent(
            Long orderId,
            Long patientId,
            Long serviceRequestId,
            String testCode,
            OrderPriority priority,
            Instant createdAt) {
    }

    /** Sent to the Mock Lab on lab.requests. */
    public record LabRequest(
            Long orderId,
            String testCode,
            OrderPriority priority,
            Instant requestedAt) {
    }

    /** Returned by the Mock Lab on lab.acks. */
    public record LabAcknowledgement(
            Long orderId,
            OrderPriority priority,
            String outcome,
            Instant acknowledgedAt) {
    }

    /** Only the priority field, read from any payload by the error handler. */
    public record PriorityProbe(String priority) {
    }

    /**
     * One retry or DLQ decision, published to pipeline.events for the experiment
     * runner. type is FAILED_ATTEMPT or DLQ.
     */
    public record PipelineEvent(
            String type,
            String orderId,
            String topic,
            String priority,
            String failureType,
            String lagBand,
            long consumerLag,
            int attempt,
            String strategy,
            String error,
            long timestampMs) {
    }

    /** Fault-injection command from the experiment runner on fault.control. */
    public record ControlCommand(
            String target,
            String action,
            long issuedAtMs) {
    }

    private Events() {
    }
}

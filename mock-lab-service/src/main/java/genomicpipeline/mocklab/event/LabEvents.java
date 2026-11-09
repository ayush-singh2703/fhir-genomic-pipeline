package genomicpipeline.mocklab.event;

import java.time.Instant;

/** Kafka payloads used by the Mock Lab (serialised as JSON strings). */
public final class LabEvents {

    public static final String LAB_REQUESTS = "lab.requests";
    public static final String LAB_ACKS = "lab.acks";
    public static final String FAULT_CONTROL = "fault.control";
    public static final String GROUP_LAB = "mock-lab";
    public static final String GROUP_CONTROL = "mock-lab-control";

    /** Received from the Processing Service. priority is kept as text (passed through). */
    public record LabRequest(Long orderId, String testCode, String priority, Instant requestedAt) {
    }

    /** Sent back to the Processing Service. */
    public record LabAcknowledgement(Long orderId, String priority, String outcome, Instant acknowledgedAt) {
    }

    /** Fault-injection command from the experiment runner. */
    public record ControlCommand(String target, String action, long issuedAtMs) {
    }

    private LabEvents() {
    }
}

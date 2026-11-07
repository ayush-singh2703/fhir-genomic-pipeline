package genomicpipeline.orderservice.entity;

import genomicpipeline.orderservice.common.OrderPriority;
import genomicpipeline.orderservice.common.OrderStatus;
import jakarta.persistence.*;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;
import java.time.LocalDate;

/**
 * One genomic test order. The Order Service creates the row (CREATED); the
 * Processing Service moves it through the pipeline and records the stage
 * timestamps that the experiment metrics are computed from.
 */
@Entity
@Table(name = "orders")
@Getter @Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Order {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long orderId;

    // HAPI FHIR Patient ID; the patient record itself lives in HAPI, not here
    @Column(name = "patient_id", nullable = false)
    private Long patientId;

    // HAPI FHIR ServiceRequest ID for this order
    @Column(name = "service_request_id")
    private Long serviceRequestId;

    @Column(name = "test_code", nullable = false)
    private String testCode;

    @Enumerated(EnumType.STRING)
    @Column(name = "order_priority", nullable = false)
    private OrderPriority orderPriority;

    @Column(name = "order_date", nullable = false)
    private LocalDate orderDate;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false)
    private OrderStatus status;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    // Stage timestamps written by the Processing Service (used for latency, MTTR, time-to-DLQ)
    @Column(name = "processing_started_at")
    private Instant processingStartedAt;

    @Column(name = "routed_to_lab_at")
    private Instant routedToLabAt;

    @Column(name = "lab_acknowledged_at")
    private Instant labAcknowledgedAt;

    @Column(name = "completed_at")
    private Instant completedAt;

    @Column(name = "dlq_at")
    private Instant dlqAt;

    @Column(name = "last_error", length = 500)
    private String lastError;
}

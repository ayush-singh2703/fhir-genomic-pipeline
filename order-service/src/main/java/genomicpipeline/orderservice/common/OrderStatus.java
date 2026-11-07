package genomicpipeline.orderservice.common;

/**
 * Order lifecycle states. An order counts as COMPLETED only after the final
 * lab acknowledgement; a message still waiting in Kafka is pending, not lost.
 * The Order Service only sets CREATED; later states are set by the pipeline.
 */
public enum OrderStatus {
    CREATED,
    PROCESSING,
    ROUTED_TO_LAB,
    LAB_ACKNOWLEDGED,
    COMPLETED,
    FAILED,
    DLQ
}

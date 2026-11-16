package genomicpipeline.processingservice.event;

/** Kafka topic and consumer-group names used by the Processing Service. */
public final class Topics {

    public static final String ORDER_CREATED = "order.created";
    public static final String LAB_REQUESTS = "lab.requests";
    public static final String LAB_ACKS = "lab.acks";
    public static final String DLQ_SUFFIX = ".dlq";
    public static final String ORDER_CREATED_DLQ = ORDER_CREATED + DLQ_SUFFIX;
    public static final String LAB_ACKS_DLQ = LAB_ACKS + DLQ_SUFFIX;
    /** Retry and DLQ events read by the experiment runner. */
    public static final String PIPELINE_EVENTS = "pipeline.events";
    /** Fault-injection commands sent by the experiment runner. */
    public static final String FAULT_CONTROL = "fault.control";

    public static final String GROUP_ORDERS = "processing-orders";
    public static final String GROUP_ACKS = "processing-acks";
    public static final String GROUP_DLQ = "processing-dlq";
    public static final String GROUP_CONTROL = "processing-control";

    private Topics() {
    }
}

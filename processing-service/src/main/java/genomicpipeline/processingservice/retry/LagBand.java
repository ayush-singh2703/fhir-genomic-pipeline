package genomicpipeline.processingservice.retry;

/** Kafka consumer-lag bands used by AORA (thresholds in application.properties). */
public enum LagBand {
    LOW,
    HIGH,
    CRITICAL
}

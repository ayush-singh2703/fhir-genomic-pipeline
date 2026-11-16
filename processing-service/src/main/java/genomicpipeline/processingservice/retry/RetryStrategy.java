package genomicpipeline.processingservice.retry;

/** Selected with retry.strategy / RETRY_STRATEGY. */
public enum RetryStrategy {
    /** Spring Kafka DefaultErrorHandler with fixed exponential backoff (Systems A and B). */
    FIXED,
    /** Adaptive Order-Aware Retry Algorithm (System B-AORA). */
    AORA
}

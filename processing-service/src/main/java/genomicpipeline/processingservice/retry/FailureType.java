package genomicpipeline.processingservice.retry;

/** AORA's classification of why a message failed. */
public enum FailureType {
    /** Temporary: database/network outage, simulated registry outage. Worth retrying. */
    TRANSIENT,
    /** Will never succeed: invalid order, malformed payload. Retrying wastes capacity. */
    PERMANENT,
    /** Unknown cause: retried conservatively. */
    UNCERTAIN
}

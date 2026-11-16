package genomicpipeline.processingservice.exception;

/**
 * The order can never succeed (e.g. unsupported test code, malformed payload).
 * AORA sends it straight to the DLQ; the fixed baseline still retries it.
 */
public class PermanentOrderException extends RuntimeException {

    public PermanentOrderException(String message) {
        super(message);
    }
}

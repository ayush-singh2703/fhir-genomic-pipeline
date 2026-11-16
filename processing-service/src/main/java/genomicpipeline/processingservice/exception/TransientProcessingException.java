package genomicpipeline.processingservice.exception;

/** A temporary failure that is expected to succeed on a later attempt. */
public class TransientProcessingException extends RuntimeException {

    public TransientProcessingException(String message) {
        super(message);
    }

    public TransientProcessingException(String message, Throwable cause) {
        super(message, cause);
    }
}

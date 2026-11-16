package genomicpipeline.processingservice.retry;

import genomicpipeline.processingservice.exception.PermanentOrderException;
import genomicpipeline.processingservice.exception.TransientProcessingException;
import org.apache.kafka.common.errors.RetriableException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.NonTransientDataAccessException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.CannotCreateTransactionException;
import tools.jackson.core.JacksonException;

import java.net.ConnectException;
import java.net.SocketTimeoutException;
import java.sql.SQLTransientException;
import java.util.concurrent.TimeoutException;

/**
 * Classifies a listener failure as TRANSIENT, PERMANENT or UNCERTAIN by walking
 * the exception's cause chain. Spring wraps listener exceptions
 * (ListenerExecutionFailedException), so the real cause is further down.
 */
@Component
public class FailureClassifier {

    private static final int MAX_CAUSE_DEPTH = 15;

    public FailureType classify(Throwable failure) {
        Throwable current = failure;
        for (int depth = 0; current != null && depth < MAX_CAUSE_DEPTH; depth++) {
            // Transient is checked first: DataAccessResourceFailureException is a
            // NonTransientDataAccessException subclass but means "database unreachable"
            if (isTransient(current)) {
                return FailureType.TRANSIENT;
            }
            if (isPermanent(current)) {
                return FailureType.PERMANENT;
            }
            if (current.getCause() == current) {
                break;
            }
            current = current.getCause();
        }
        return FailureType.UNCERTAIN;
    }

    private boolean isTransient(Throwable t) {
        return t instanceof TransientProcessingException
                || t instanceof TransientDataAccessException
                || t instanceof DataAccessResourceFailureException
                || t instanceof RecoverableDataAccessException
                || t instanceof CannotCreateTransactionException
                || t instanceof SQLTransientException
                || t instanceof ConnectException
                || t instanceof SocketTimeoutException
                || t instanceof TimeoutException
                || t instanceof RetriableException;
    }

    private boolean isPermanent(Throwable t) {
        return t instanceof PermanentOrderException
                || t instanceof JacksonException
                || t instanceof DeserializationException
                || t instanceof IllegalArgumentException
                || t instanceof NonTransientDataAccessException;
    }

    /** Short name of the deepest cause, for the pipeline events. */
    public String rootCauseName(Throwable failure) {
        Throwable current = failure;
        for (int depth = 0; current.getCause() != null && current.getCause() != current
                && depth < MAX_CAUSE_DEPTH; depth++) {
            current = current.getCause();
        }
        return current.getClass().getSimpleName();
    }
}

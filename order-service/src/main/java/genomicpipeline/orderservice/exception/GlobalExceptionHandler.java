package genomicpipeline.orderservice.exception;

import ca.uhn.fhir.rest.client.exceptions.FhirClientConnectionException;
import ca.uhn.fhir.rest.server.exceptions.BaseServerResponseException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.transaction.TransactionException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.stream.Collectors;

@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    // Missing patient -> 404 with a clear message
    @ExceptionHandler(PatientNotFoundException.class)
    public ProblemDetail handlePatientNotFound(PatientNotFoundException ex) {
        return ProblemDetail.forStatusAndDetail(HttpStatus.NOT_FOUND, ex.getMessage());
    }

    // Jakarta Validation failures -> 400 listing each invalid field
    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ProblemDetail handleValidation(MethodArgumentNotValidException ex) {
        String errors = ex.getBindingResult().getFieldErrors().stream()
                .map(error -> error.getField() + ": " + error.getDefaultMessage())
                .collect(Collectors.joining("; "));
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_REQUEST, errors);
    }

    // HAPI FHIR unreachable -> 503 (the client may retry later)
    @ExceptionHandler(FhirClientConnectionException.class)
    public ProblemDetail handleHapiUnreachable(FhirClientConnectionException ex) {
        log.warn("HAPI FHIR unreachable: {}", ex.getMessage());
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "HAPI FHIR server unreachable");
    }

    // HAPI FHIR answered with an error -> 502
    @ExceptionHandler(BaseServerResponseException.class)
    public ProblemDetail handleHapiError(BaseServerResponseException ex) {
        log.warn("HAPI FHIR error {}: {}", ex.getStatusCode(), ex.getMessage());
        return ProblemDetail.forStatusAndDetail(HttpStatus.BAD_GATEWAY, "HAPI FHIR error: " + ex.getMessage());
    }

    // Kafka unavailable after the order was saved -> 503 (order marked FAILED)
    @ExceptionHandler(OrderPublishException.class)
    public ProblemDetail handlePublishFailure(OrderPublishException ex) {
        log.warn(ex.getMessage());
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, ex.getMessage());
    }

    // Pipeline database unavailable (e.g. during the database-outage scenario) -> 503
    @ExceptionHandler({DataAccessException.class, TransactionException.class})
    public ProblemDetail handleDatabaseUnavailable(RuntimeException ex) {
        log.warn("Database unavailable: {}", ex.getMessage());
        return ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE, "Pipeline database unavailable");
    }
}

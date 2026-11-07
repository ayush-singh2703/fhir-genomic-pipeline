package genomicpipeline.orderservice.common;

/**
 * Clinical priority of a genomic order. Mirrors FHIR ServiceRequest.priority
 * and is the priority input AORA later uses to set the retry budget.
 */
public enum OrderPriority {
    ROUTINE,
    URGENT,
    STAT
}

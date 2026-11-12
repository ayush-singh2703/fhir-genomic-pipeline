package genomicpipeline.processingservice.event;

/** Mirrors FHIR ServiceRequest.priority; AORA's priority input. */
public enum OrderPriority {
    ROUTINE,
    URGENT,
    STAT
}

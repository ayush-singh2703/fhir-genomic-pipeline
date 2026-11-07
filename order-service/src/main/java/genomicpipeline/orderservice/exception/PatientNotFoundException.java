package genomicpipeline.orderservice.exception;

/**
 * The patientId on an order does not exist in HAPI FHIR.
 * A permanent failure: retrying will never succeed.
 */
public class PatientNotFoundException extends RuntimeException {

    public PatientNotFoundException(Long patientId) {
        super("Patient " + patientId + " not found in HAPI FHIR");
    }
}

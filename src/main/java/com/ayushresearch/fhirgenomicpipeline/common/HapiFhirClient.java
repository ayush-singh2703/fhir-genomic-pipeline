package com.ayushresearch.fhirgenomicpipeline.common;

import ca.uhn.fhir.rest.api.MethodOutcome;
import ca.uhn.fhir.rest.client.api.IGenericClient;
import ca.uhn.fhir.rest.server.exceptions.ResourceNotFoundException;
import com.ayushresearch.fhirgenomicpipeline.common.OrderPriority;
import lombok.RequiredArgsConstructor;
import org.hl7.fhir.r4.model.CodeableConcept;
import org.hl7.fhir.r4.model.Coding;
import org.hl7.fhir.r4.model.Patient;
import org.hl7.fhir.r4.model.Reference;
import org.hl7.fhir.r4.model.ServiceRequest;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.Date;
import java.util.Optional;

/**
 * The Order Service's only gateway to the HAPI FHIR server.
 *
 * Two responsibilities:
 *  1. Read: check that a patient exists (GET Patient/{id}).
 *  2. Write: store the genomic order as a FHIR ServiceRequest (POST ServiceRequest).
 */
@Component
@RequiredArgsConstructor
public class HapiFhirClient {

    private static final String GENOMIC_TEST_CODE_SYSTEM = "http://example.org/genomic-test-codes";

    private final IGenericClient hapiFhirGenericClient;

    /**
     * Looks up a patient in HAPI.
     * Returns empty if HAPI answers 404; any other failure (e.g. HAPI down)
     * propagates as an exception so the caller / retry logic can see it.
     */
    public Optional<Patient> findPatientById(Long patientId) {
        try {
            Patient patient = hapiFhirGenericClient
                    .read()
                    .resource(Patient.class)
                    .withId(patientId)
                    .execute();
            return Optional.of(patient);
        } catch (ResourceNotFoundException e) {
            return Optional.empty();
        }
    }

    /**
     * Creates a minimal FHIR ServiceRequest for a genomic test order and
     * returns the HAPI-assigned ServiceRequest ID.
     */
    public Long createServiceRequest(Long patientId,
                                     String testCode,
                                     OrderPriority priority,
                                     LocalDate orderDate) {
        ServiceRequest serviceRequest = new ServiceRequest();
        serviceRequest.setStatus(ServiceRequest.ServiceRequestStatus.ACTIVE);
        serviceRequest.setIntent(ServiceRequest.ServiceRequestIntent.ORDER);
        serviceRequest.setPriority(toFhirPriority(priority));
        serviceRequest.setSubject(new Reference("Patient/" + patientId));
        serviceRequest.setCode(new CodeableConcept().addCoding(
                new Coding().setSystem(GENOMIC_TEST_CODE_SYSTEM).setCode(testCode)));
        serviceRequest.setAuthoredOn(
                Date.from(orderDate.atStartOfDay(ZoneOffset.UTC).toInstant()));

        MethodOutcome outcome = hapiFhirGenericClient
                .create()
                .resource(serviceRequest)
                .execute();

        return Long.valueOf(outcome.getId().getIdPart());
    }

    private ServiceRequest.ServiceRequestPriority toFhirPriority(OrderPriority priority) {
        return switch (priority) {
            case STAT -> ServiceRequest.ServiceRequestPriority.STAT;
            case URGENT -> ServiceRequest.ServiceRequestPriority.URGENT;
            case ROUTINE -> ServiceRequest.ServiceRequestPriority.ROUTINE;
        };
    }
}
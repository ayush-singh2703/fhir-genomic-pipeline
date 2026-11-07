package genomicpipeline.orderservice.dto;

import genomicpipeline.orderservice.common.OrderPriority;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.LocalDate;

/**
 * Incoming genomic order. Carries only the patientId: patients are pre-loaded
 * in HAPI FHIR from the fixed Synthea dataset (see test-data/patient-ids.csv).
 */
public record CreateOrder(

        @NotNull(message = "patientId is required")
        Long patientId,

        @NotBlank(message = "testcode cannot be blank")
        String testCode,

        @NotNull(message = "Priority of the order needs to be given")
        OrderPriority priority,

        @NotNull(message = "order date cannot be null")
        LocalDate orderDate
) {
}

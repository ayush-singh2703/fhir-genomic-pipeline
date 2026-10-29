package com.ayushresearch.fhirgenomicpipeline.dto;

import com.ayushresearch.fhirgenomicpipeline.common.OrderPriority;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.LocalDate;

public record CreateOrder(

        Long orderId,

        @Valid
        @NotNull (message = "Patient details are required")
        CreatePatient patient,

        @NotBlank(message = "testcode cannot be blank")
        String testCode,

        @NotNull(message = "Priority of the order needs to be given")
        OrderPriority priority,

        @NotNull(message = "order date cannot be null")
        LocalDate orderDate
) {
}

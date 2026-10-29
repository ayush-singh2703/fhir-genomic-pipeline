package com.ayushresearch.fhirgenomicpipeline.dto;


import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.LocalDate;

public record CreatePatient(

        Long patientId,

        @NotBlank(message = "firstname is required")
        String firstName,

        @NotBlank(message = "lastname is required")
        String lastName,

        @NotNull(message = "Date of birth cannot be null")
        LocalDate dob,

        @NotNull(message = "email cannot be null")
        String email,

        @NotNull(message = "email cannot be null")
        String address,

        @NotNull(message = "hospital ID cannot be null")
        Long hospitalId
) {
}

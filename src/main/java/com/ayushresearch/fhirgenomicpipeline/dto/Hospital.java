package com.ayushresearch.fhirgenomicpipeline.dto;

import jakarta.validation.constraints.NotNull;

public record Hospital(

        @NotNull
        Long hospitalId,

        @NotNull
        String hospitalName,

        @NotNull
        String address
) {
}

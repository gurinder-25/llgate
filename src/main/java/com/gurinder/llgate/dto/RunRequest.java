package com.gurinder.llgate.dto;

import jakarta.validation.constraints.NotBlank;

public record RunRequest(
        @NotBlank String model,
        @NotBlank String prompt
) {}

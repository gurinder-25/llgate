package com.gurinder.llgate.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record RunRequest(
        @NotBlank String model,
        @NotBlank String prompt,
        Boolean thinking,
        @Min(256) @Max(1048576) Integer context
) {
    public boolean thinkingOn()   { return Boolean.TRUE.equals(thinking); }
    public int contextSize()      { return context == null ? 8192 : context; }
}

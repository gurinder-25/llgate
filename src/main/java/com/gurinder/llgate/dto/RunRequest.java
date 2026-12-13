package com.gurinder.llgate.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record RunRequest(
        @NotBlank String model,
        @NotBlank String prompt,
        String image,
        Boolean thinking,
        @Min(256) @Max(1048576) Integer context,
        @Min(1) @Max(1800) Integer timeoutSeconds,
        Boolean stream
) {
    public boolean thinkingOn()   { return Boolean.TRUE.equals(thinking); }
    public int contextSize()      { return context == null ? 8192 : context; }
    public boolean hasImage()     { return image != null && !image.isBlank(); }
    public int timeout()          { return timeoutSeconds == null ? 60 : timeoutSeconds; }
    public boolean streamOn()     { return Boolean.TRUE.equals(stream); }
}

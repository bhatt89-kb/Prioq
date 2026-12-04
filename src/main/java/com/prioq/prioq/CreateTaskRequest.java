package com.prioq.prioq;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

import java.util.Map;

public record CreateTaskRequest(
        @NotBlank String name,
        String priority,            // high, normal or low; defaults to normal
        @Min(0) Integer delaySeconds,
        Map<String, String> payload
) {}
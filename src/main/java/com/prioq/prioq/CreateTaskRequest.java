package com.prioq.prioq;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

import java.util.Map;

/**
 * Body of POST /api/tasks.
 * Only "task" is required. priority defaults to "normal", delaySeconds to 0.
 */
public record CreateTaskRequest(
        @NotBlank String task,
        String priority,
        @Min(0) @Max(604800) Long delaySeconds,
        Map<String, String> payload,
        String idempotencyKey) {
}

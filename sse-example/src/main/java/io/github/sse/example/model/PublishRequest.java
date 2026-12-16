package io.github.sse.example.model;

import jakarta.validation.constraints.NotBlank;

import java.util.Map;

public record PublishRequest(
        @NotBlank String key,
        @NotBlank String eventName,
        String eventId,
        String status,
        Map<String, Object> payload,
        boolean terminal
) {
}

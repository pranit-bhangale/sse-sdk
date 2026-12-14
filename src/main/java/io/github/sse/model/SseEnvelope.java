package io.github.sse.model;

import io.github.sse.spi.SseMessageBus;
import lombok.Builder;
import org.springframework.util.Assert;

/**
 * Transport envelope pairing a target subscription key with an {@link SseMessage}, exchanged
 * across nodes via an {@link SseMessageBus}.
 *
 * <p>Validates {@code key} and {@code message} once upon construction (including via {@link #builder()}).
 *
 * @param key     non-blank subscription key
 * @param message non-null event payload
 */
@Builder
public record SseEnvelope(String key, SseMessage message) {

    /**
     * Canonical constructor enforcing non-blank {@code key} and non-null {@code message}.
     */
    public SseEnvelope {
        Assert.hasText(key, "key must not be blank");
        Assert.notNull(message, "message must not be null");
    }
}

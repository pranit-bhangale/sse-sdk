package io.github.sse.model;

import io.github.sse.bus.SseMessageBus;
import lombok.Builder;

/** A message addressed to a subscription key, as transported by an {@link SseMessageBus}. */
@Builder
public record SseEnvelope(String key, SseMessage message) {
}

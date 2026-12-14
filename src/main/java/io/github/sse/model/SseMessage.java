package io.github.sse.model;

import lombok.Builder;

import java.util.Objects;

/**
 * A single event delivered to subscribers.
 *
 * @param id       SSE {@code id:} field (used by clients for Last-Event-ID); may be {@code null}
 * @param name     SSE {@code event:} name
 * @param data     payload, serialised as JSON
 * @param terminal when {@code true}, per-key subscribers are completed after receiving this event
 */
@Builder
public record SseMessage(String id, String name, Object data, boolean terminal) {

    public SseMessage {
        Objects.requireNonNull(name, "name");
    }

    public static SseMessage of(final String name, final Object data) {
        return new SseMessage(null, name, data, false);
    }

    public static SseMessage of(final String id, final String name, final Object data) {
        return new SseMessage(id, name, data, false);
    }

    /** Same event, but closes per-key subscribers once delivered. */
    public SseMessage asTerminal() {
        return new SseMessage(id, name, data, true);
    }
}

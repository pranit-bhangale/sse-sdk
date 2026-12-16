package io.github.sse.model;

import lombok.Builder;
import org.springframework.util.Assert;

/**
 * Immutable Server-Sent Event payload delivered to subscribers.
 *
 * <p>Validates {@code name} once upon construction (including via {@link #builder()}).
 *
 * @param id       optional SSE {@code id:} field used by clients for {@code Last-Event-ID}; may be {@code null}
 * @param name     non-blank SSE {@code event:} name
 * @param data     optional payload serialized as JSON; may be {@code null}
 * @param terminal when {@code true}, per-key subscribers are completed after receiving this event
 */
@Builder(toBuilder = true)
public record SseMessage(String id, String name, Object data, boolean terminal) {

    /**
     * Canonical constructor enforcing that {@code name} is non-blank and neither {@code name} nor
     * {@code id} contains CR/LF characters that could split SSE frames.
     */
    public SseMessage {
        Assert.hasText(name, "name must not be blank");
        Assert.isTrue(!containsLineBreak(name), "name must not contain CR or LF characters");
        if (id != null) {
            Assert.isTrue(!containsLineBreak(id), "id must not contain CR or LF characters");
        }
    }

    private static boolean containsLineBreak(final String value) {
        return value.indexOf('\n') >= 0 || value.indexOf('\r') >= 0;
    }

    /**
     * Creates a non-terminal event without an {@code id}.
     *
     * @param name non-blank SSE event name
     * @param data payload serialized as JSON
     * @return a new {@link SseMessage}
     */
    public static SseMessage of(final String name, final Object data) {
        return new SseMessage(null, name, data, false);
    }

    /**
     * Creates a non-terminal event with an explicit {@code id}.
     *
     * @param id   SSE event identifier
     * @param name non-blank SSE event name
     * @param data payload serialized as JSON
     * @return a new {@link SseMessage}
     */
    public static SseMessage of(final String id, final String name, final Object data) {
        return new SseMessage(id, name, data, false);
    }

    /**
     * Returns a copy of this message marked as {@code terminal = true} so per-key streams close
     * once the event is delivered.
     *
     * @return terminal copy of this message
     */
    public SseMessage asTerminal() {
        return terminal ? this : toBuilder().terminal(true).build();
    }
}

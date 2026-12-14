package io.github.sse.bus;

import io.github.sse.model.SseEnvelope;

import java.util.function.Consumer;

/**
 * Transport that fans a published message out to every node's local subscribers.
 * Implementations MUST deliver each published envelope (including to the publishing node)
 * to the registered listener. Define your own bean of this type to override the built-ins.
 */
public interface SseMessageBus {

    void publish(SseEnvelope envelope);

    /** Registers the single local listener; called once when the SDK starts. */
    void subscribe(Consumer<SseEnvelope> listener);

    /** Releases resources; called on shutdown. */
    default void close() {
    }
}
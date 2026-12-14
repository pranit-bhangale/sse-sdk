package io.github.sse.spi;

import io.github.sse.model.SseEnvelope;

import java.util.function.Consumer;

/**
 * Transport Strategy SPI that fans published {@link SseEnvelope} messages out to every node's
 * local subscriber registry.
 *
 * <p>Implementations MUST deliver every published envelope (including to the publishing node)
 * to the registered listener. Applications may declare their own {@code SseMessageBus} bean to
 * override the built-in in-memory or Redis transports.
 */
public interface SseMessageBus {

    /**
     * Publishes an envelope to all active nodes.
     *
     * @param envelope validated envelope to distribute
     */
    void publish(SseEnvelope envelope);

    /**
     * Registers the local dispatch listener; invoked once when the SDK client starts.
     *
     * @param listener consumer receiving envelopes for local delivery
     */
    void subscribe(Consumer<SseEnvelope> listener);

    /**
     * Releases transport resources on shutdown.
     */
    default void close() {
    }
}

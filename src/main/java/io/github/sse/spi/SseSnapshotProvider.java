package io.github.sse.spi;

import io.github.sse.model.SseMessage;

import java.util.Optional;

/**
 * Strategy SPI supplying the initial "current state" event delivered immediately after a client
 * subscribes so late subscribers do not miss state transitions that occurred prior to connection.
 *
 * <p>Invoked asynchronously on a virtual thread outside any registry lock. Live events published
 * concurrently during snapshot resolution are buffered behind the snapshot so ordering is preserved.
 */
@FunctionalInterface
public interface SseSnapshotProvider {

    /**
     * Default no-op provider returning {@link Optional#empty()}.
     */
    SseSnapshotProvider NONE = _ -> Optional.empty();

    /**
     * Loads an optional snapshot event for the given subscription {@code key}.
     *
     * @param key subscription key
     * @return optional snapshot message to emit right after {@code CONNECTED}
     */
    Optional<SseMessage> snapshot(String key);
}

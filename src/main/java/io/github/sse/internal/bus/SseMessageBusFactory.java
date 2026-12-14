package io.github.sse.internal.bus;

import io.github.sse.spi.SseMessageBus;

/**
 * Factory exposing the built-in in-memory {@link SseMessageBus} without leaking internal
 * implementation classes or optional Redis dependencies.
 */
public final class SseMessageBusFactory {

    private SseMessageBusFactory() {
    }

    /**
     * Creates the default single-node in-memory {@link SseMessageBus}.
     *
     * @return new in-memory message bus
     */
    public static SseMessageBus inMemory() {
        return new InMemorySseMessageBus();
    }
}

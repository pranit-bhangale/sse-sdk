package io.github.sse.bus;

import io.github.sse.model.SseEnvelope;

import java.util.function.Consumer;

/** Single-node bus: publishes straight to the local listener. */
public final class InMemorySseMessageBus implements SseMessageBus {

    private volatile Consumer<SseEnvelope> listener = _ -> { };

    @Override
    public void publish(final SseEnvelope envelope) {
        listener.accept(envelope);
    }

    @Override
    public void subscribe(final Consumer<SseEnvelope> listener) {
        this.listener = listener;
    }
}

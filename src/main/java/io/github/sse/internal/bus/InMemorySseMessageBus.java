package io.github.sse.internal.bus;

import io.github.sse.internal.logging.SseLogFields;
import io.github.sse.model.SseEnvelope;
import io.github.sse.spi.SseMessageBus;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Default single-node {@link SseMessageBus} dispatching published envelopes directly to the
 * registered local listener.
 */
@Slf4j
final class InMemorySseMessageBus implements SseMessageBus {

    private static final Consumer<SseEnvelope> NO_OP = _ -> { };

    private final AtomicReference<Consumer<SseEnvelope>> listener = new AtomicReference<>(NO_OP);

    @Override
    public void publish(final SseEnvelope envelope) {
        log.atTrace()
                .addKeyValue(SseLogFields.ACTION, "bus_publish")
                .addKeyValue(SseLogFields.BACKEND, "memory")
                .addKeyValue(SseLogFields.KEY, envelope.key())
                .addKeyValue(SseLogFields.EVENT_NAME, envelope.message().name())
                .addKeyValue(SseLogFields.TERMINAL, envelope.message().terminal())
                .log("Dispatching SSE envelope on in-memory bus");
        listener.get().accept(envelope);
    }

    @Override
    public void subscribe(final Consumer<SseEnvelope> listener) {
        this.listener.set(listener != null ? listener : NO_OP);
        log.atDebug()
                .addKeyValue(SseLogFields.ACTION, "bus_subscribed")
                .addKeyValue(SseLogFields.BACKEND, "memory")
                .log("Registered local listener on in-memory SSE message bus");
    }

    @Override
    public void close() {
        this.listener.set(NO_OP);
        log.atDebug()
                .addKeyValue(SseLogFields.ACTION, "bus_closed")
                .addKeyValue(SseLogFields.BACKEND, "memory")
                .log("Closed in-memory SSE message bus");
    }
}

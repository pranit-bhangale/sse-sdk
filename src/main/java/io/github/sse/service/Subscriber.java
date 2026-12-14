package io.github.sse.service;

import io.github.sse.model.SseMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * One connected client. Acts as a tiny actor: producers only enqueue (never block on the socket);
 * a single drain task at a time writes to the emitter, so per-client ordering is guaranteed
 * and a slow client cannot stall publishers or other clients.
 */
@Slf4j
final class Subscriber {

    final String key;
    private final SseEmitter emitter;
    private final Executor executor;
    private final int maxQueued;
    private final boolean closeOnTerminal;
    private final Consumer<Subscriber> onClose;

    private final ConcurrentLinkedDeque<SseMessage> queue = new ConcurrentLinkedDeque<>();
    private final AtomicInteger depth = new AtomicInteger();
    private final AtomicBoolean draining = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    /** Closed until the CONNECTED + snapshot prologue is in place, so live events cannot jump ahead of it. */
    private volatile boolean open;

    Subscriber(
            final String key,
            final SseEmitter emitter,
            final Executor executor,
            final int maxQueued,
            final boolean closeOnTerminal,
            final Consumer<Subscriber> onClose
    ) {
        this.key = key;
        this.emitter = emitter;
        this.executor = executor;
        this.maxQueued = maxQueued;
        this.closeOnTerminal = closeOnTerminal;
        this.onClose = onClose;
    }

    SseEmitter emitter() {
        return emitter;
    }

    /** Called once, after registration: puts the prologue at the head of the queue and starts delivery. */
    void open(final SseMessage connected, final SseMessage snapshotOrNull) {
        if (snapshotOrNull != null) {
            queue.addFirst(snapshotOrNull);
            depth.incrementAndGet();
        }
        queue.addFirst(connected);
        depth.incrementAndGet();
        open = true;
        schedule();
    }

    /** Non-blocking; safe from any thread. */
    void offer(final SseMessage message) {
        if (closed.get()) return;
        if (depth.incrementAndGet() > maxQueued) {
            depth.decrementAndGet();
            log.warn("SSE subscriber for key={} is too slow (queue>{}); closing it", key, maxQueued);
            close();
            return;
        }
        queue.addLast(message);
        schedule();
    }

    void heartbeat(final long epochMillis) {
        if (open && queue.isEmpty()) {
            offer(SseMessage.of("HEARTBEAT", java.util.Map.of("timestamp", epochMillis)));
        }
    }

    private void schedule() {
        if (open && !closed.get() && draining.compareAndSet(false, true)) {
            try {
                executor.execute(this::drain);
            } catch (final RuntimeException rejected) {   // executor shut down
                draining.set(false);
                close();
            }
        }
    }

    private void drain() {
        try {
            SseMessage m;
            while (!closed.get() && (m = queue.pollFirst()) != null) {
                depth.decrementAndGet();
                if (!send(m)) return;
                if (m.terminal() && closeOnTerminal) {
                    close();
                    return;
                }
            }
        } finally {
            draining.set(false);
            // an offer may have enqueued between our last poll and the flag reset
            if (!queue.isEmpty()) schedule();
        }
    }

    private boolean send(final SseMessage m) {
        try {
            final SseEmitter.SseEventBuilder b = SseEmitter.event().name(m.name());
            if (m.id() != null) b.id(m.id());
            if (m.data() != null) b.data(m.data(), MediaType.APPLICATION_JSON);
            emitter.send(b);
            return true;
        } catch (final IOException | IllegalStateException ex) {
            log.debug("Closing SSE subscriber for key={}: {}", key, ex.toString());
            close();
            return false;
        }
    }

    void close() {
        if (closed.compareAndSet(false, true)) {
            queue.clear();
            onClose.accept(this);
            try {
                emitter.complete();
            } catch (final RuntimeException ignored) {
                // already completed / connection gone
            }
        }
    }

    boolean isClosed() {
        return closed.get();
    }
}
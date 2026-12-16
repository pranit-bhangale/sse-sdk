package io.github.sse.internal.engine;

import io.github.sse.internal.logging.SseLogFields;
import io.github.sse.model.SseMessage;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.MediaType;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/**
 * Per-connection actor managing a single {@link SseEmitter}.
 *
 * <p>Producers only enqueue into a bounded buffer under a brief non-blocking state lock and never
 * touch socket I/O. A single serialized drain loop executes on a virtual thread at any time,
 * guaranteeing strict per-subscriber FIFO ordering, deadline enforcement, and slow-consumer isolation.
 */
@Slf4j
final class Subscriber {

    final String key;
    private final SseEmitter emitter;
    private final Executor executor;
    private final int maxQueued;
    private final boolean closeOnTerminal;
    private final long deadlineNanos;
    private final Consumer<Subscriber> onClose;

    private final ReentrantLock lock = new ReentrantLock();
    private final ArrayDeque<SseMessage> queue = new ArrayDeque<>();
    private boolean open;
    private boolean draining;
    private volatile boolean closed;

    @Builder
    private Subscriber(
            final String key,
            final SseEmitter emitter,
            final Executor executor,
            final int maxQueued,
            final boolean closeOnTerminal,
            final long deadlineNanos,
            final Consumer<Subscriber> onClose
    ) {
        this.key = key;
        this.emitter = emitter;
        this.executor = executor;
        this.maxQueued = maxQueued;
        this.closeOnTerminal = closeOnTerminal;
        this.deadlineNanos = deadlineNanos;
        this.onClose = onClose;
    }

    SseEmitter emitter() {
        return emitter;
    }

    /**
     * Prepends the {@code CONNECTED} event and optional snapshot ahead of any concurrently buffered
     * live events, then begins draining on a virtual thread. No-op if closed or already expired.
     */
    void open(final SseMessage connected, final SseMessage snapshotOrNull) {
        if (isExpired(System.nanoTime())) {
            close(CloseReason.EXPIRED);
            return;
        }
        final boolean shouldSchedule;
        final int bufferedCount;
        lock.lock();
        try {
            if (closed || open) return;
            bufferedCount = queue.size();
            if (snapshotOrNull != null) queue.addFirst(snapshotOrNull);
            queue.addFirst(connected);
            open = true;
            shouldSchedule = !draining && !queue.isEmpty();
            if (shouldSchedule) draining = true;
        } finally {
            lock.unlock();
        }
        log.atDebug()
                .addKeyValue(SseLogFields.ACTION, "subscriber_opened")
                .addKeyValue(SseLogFields.KEY, key)
                .addKeyValue(SseLogFields.HAS_SNAPSHOT, snapshotOrNull != null)
                .addKeyValue(SseLogFields.BUFFERED_EVENTS, bufferedCount)
                .log("Opened SSE subscriber stream");
        if (shouldSchedule) submitDrain();
    }

    boolean isExpired(final long nowNanos) {
        return nowNanos - deadlineNanos >= 0L;
    }

    /**
     * Idempotently closes this subscriber with an explicit reason, unregisters it, and completes
     * the underlying emitter.
     */
    void close(final CloseReason reason) {
        lock.lock();
        try {
            if (closed) return;
            closed = true;
            queue.clear();
        } finally {
            lock.unlock();
        }
        log.atDebug()
                .addKeyValue(SseLogFields.ACTION, "subscriber_closed")
                .addKeyValue(SseLogFields.KEY, key)
                .addKeyValue(SseLogFields.CLOSE_REASON, reason.name())
                .log("Closed SSE subscriber");
        onClose.accept(this);
        try {
            emitter.complete();
        } catch (final RuntimeException ignored) {
            // already completed or client disconnected
        }
    }

    private void submitDrain() {
        try {
            CompletableFuture.runAsync(this::drain, executor);
        } catch (final RuntimeException rejected) {
            lock.lock();
            try {
                draining = false;
            } finally {
                lock.unlock();
            }
            log.atWarn()
                    .setCause(rejected)
                    .addKeyValue(SseLogFields.ACTION, "delivery_rejected")
                    .addKeyValue(SseLogFields.KEY, key)
                    .log("Virtual-thread delivery task rejected; closing SSE subscriber");
            close(CloseReason.DELIVERY_ERROR);
        }
    }

    private void drain() {
        boolean finishedCleanly = false;
        try {
            while (true) {
                final SseMessage next;
                lock.lock();
                try {
                    if (closed) {
                        queue.clear();
                        draining = false;
                        finishedCleanly = true;
                        return;
                    }
                    next = queue.pollFirst();
                    if (next == null) {
                        draining = false;
                        finishedCleanly = true;
                        return;
                    }
                } finally {
                    lock.unlock();
                }
                if (!send(next)) return;
                if (next.terminal() && closeOnTerminal) {
                    close(CloseReason.TERMINAL_EVENT);
                    return;
                }
            }
        } finally {
            if (!finishedCleanly) {
                lock.lock();
                try {
                    draining = false;
                } finally {
                    lock.unlock();
                }
            }
        }
    }

    private boolean send(final SseMessage message) {
        try {
            final SseEmitter.SseEventBuilder event = SseEmitter.event().name(message.name());
            if (message.id() != null) event.id(message.id());
            if (message.data() != null) event.data(message.data(), MediaType.APPLICATION_JSON);
            emitter.send(event);
            return true;
        } catch (final IOException | RuntimeException ex) {
            log.atDebug()
                    .addKeyValue(SseLogFields.ACTION, "delivery_failed")
                    .addKeyValue(SseLogFields.KEY, key)
                    .addKeyValue(SseLogFields.EVENT_NAME, message.name())
                    .addKeyValue(SseLogFields.ERROR_TYPE, ex.getClass().getSimpleName())
                    .log("SSE delivery failed; closing subscriber");
            close(CloseReason.DELIVERY_ERROR);
            return false;
        }
    }

    /**
     * Enqueues a live event without blocking on socket writes. Closes slow consumers exceeding
     * {@code maxQueued}.
     */
    void offer(final SseMessage message) {
        boolean overflow = false;
        boolean shouldSchedule = false;
        lock.lock();
        try {
            if (closed) return;
            if (queue.size() >= maxQueued) {
                overflow = true;
            } else {
                queue.addLast(message);
                if (open && !draining) {
                    draining = true;
                    shouldSchedule = true;
                }
            }
        } finally {
            lock.unlock();
        }
        if (overflow) {
            log.atWarn()
                    .addKeyValue(SseLogFields.ACTION, "slow_consumer_evicted")
                    .addKeyValue(SseLogFields.KEY, key)
                    .addKeyValue(SseLogFields.QUEUE_LIMIT, maxQueued)
                    .log("Evicting slow SSE subscriber after queue limit exceeded");
            close(CloseReason.SLOW_CONSUMER);
            return;
        }
        if (shouldSchedule) submitDrain();
    }

    /**
     * Emits a {@code HEARTBEAT} event only when the stream is open and currently idle.
     */
    void heartbeat(final long epochMillis) {
        final boolean shouldSchedule;
        lock.lock();
        try {
            if (closed || !open || !queue.isEmpty()) return;
            queue.addLast(SseMessage.of("HEARTBEAT", Map.of("timestamp", epochMillis)));
            shouldSchedule = !draining;
            if (shouldSchedule) draining = true;
        } finally {
            lock.unlock();
        }
        log.atTrace()
                .addKeyValue(SseLogFields.ACTION, "heartbeat_enqueued")
                .addKeyValue(SseLogFields.KEY, key)
                .log("Enqueued idle SSE heartbeat");
        if (shouldSchedule) submitDrain();
    }
}

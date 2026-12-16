package io.github.sse.internal.engine;

import io.github.sse.internal.logging.SseLogFields;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodic virtual-thread sweeper that reaps expired/abandoned subscribers and emits
 * {@code HEARTBEAT} frames on idle open streams.
 */
@Slf4j
final class HeartbeatReaper implements AutoCloseable {

    private final SubscriberRegistry registry;
    private final Duration interval;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(
            Thread.ofVirtual().name("sse-heartbeat-", 0).factory()
    );

    @Builder
    private HeartbeatReaper(final SubscriberRegistry registry, final Duration interval) {
        this.registry = registry;
        this.interval = interval;
    }

    void start() {
        final long intervalMs = interval.toMillis();
        scheduler.scheduleWithFixedDelay(this::sweep, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
        log.atInfo()
                .addKeyValue(SseLogFields.ACTION, "heartbeat_reaper_started")
                .addKeyValue(SseLogFields.HEARTBEAT_INTERVAL_MS, intervalMs)
                .log("Started SSE heartbeat and expiration reaper");
    }

    private void sweep() {
        final long nowNanos = System.nanoTime();
        final long nowEpochMillis = System.currentTimeMillis();
        registry.forEach(subscriber -> {
            if (subscriber.isExpired(nowNanos)) {
                log.atDebug()
                        .addKeyValue(SseLogFields.ACTION, "subscriber_expired")
                        .addKeyValue(SseLogFields.KEY, subscriber.key)
                        .log("Reaping expired SSE subscriber");
                subscriber.close(CloseReason.EXPIRED);
            } else {
                subscriber.heartbeat(nowEpochMillis);
            }
        });
    }

    @Override
    public void close() {
        scheduler.shutdownNow();
    }
}

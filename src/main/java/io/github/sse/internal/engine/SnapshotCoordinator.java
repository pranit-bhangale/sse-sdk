package io.github.sse.internal.engine;

import io.github.sse.api.SseClient;
import io.github.sse.internal.logging.SseLogFields;
import io.github.sse.model.SseMessage;
import io.github.sse.spi.SseSnapshotProvider;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * Coordinates asynchronous {@link SseSnapshotProvider} lookup via {@link CompletableFuture} on
 * virtual threads and opens the {@link Subscriber} prologue ({@code CONNECTED} + optional snapshot).
 */
@Slf4j
final class SnapshotCoordinator {

    private final Executor executor;
    private final SseSnapshotProvider defaultSnapshot;

    @Builder
    private SnapshotCoordinator(final Executor executor, final SseSnapshotProvider defaultSnapshot) {
        this.executor = executor;
        this.defaultSnapshot = defaultSnapshot;
    }

    CompletableFuture<Void> openAsync(final Subscriber subscriber, final SseSnapshotProvider override) {
        final SseMessage connected = SseMessage.of("CONNECTED", Map.of(
                "subscription", subscriber.key,
                "status", "listening"
        ));
        final boolean all = SseClient.ALL_KEY.equals(subscriber.key);
        final SseSnapshotProvider effective = override != null ? override : defaultSnapshot;

        try {
            final CompletableFuture<Void> pipeline = (all || effective == SseSnapshotProvider.NONE)
                    ? CompletableFuture.runAsync(() -> subscriber.open(connected, null), executor)
                    : CompletableFuture.supplyAsync(() -> loadSafely(subscriber.key, effective), executor)
                    .thenAccept(snapshot -> subscriber.open(connected, snapshot));
            return pipeline.whenComplete((_, ex) -> {
                if (ex != null) {
                    log.atWarn()
                            .setCause(ex)
                            .addKeyValue(SseLogFields.ACTION, "open_pipeline_failed")
                            .addKeyValue(SseLogFields.KEY, subscriber.key)
                            .log("Failed to open SSE subscriber stream");
                    subscriber.close(CloseReason.PIPELINE_ERROR);
                }
            });
        } catch (final RuntimeException ex) {
            subscriber.close(CloseReason.PIPELINE_ERROR);
            throw ex;
        }
    }

    private SseMessage loadSafely(final String key, final SseSnapshotProvider provider) {
        final long startNanos = System.nanoTime();
        try {
            final SseMessage snapshot = provider.snapshot(key).orElse(null);
            final long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.atDebug()
                    .addKeyValue(SseLogFields.ACTION, "snapshot_resolved")
                    .addKeyValue(SseLogFields.KEY, key)
                    .addKeyValue(SseLogFields.HAS_SNAPSHOT, snapshot != null)
                    .addKeyValue(SseLogFields.DURATION_MS, durationMs)
                    .log("Resolved SSE initial snapshot");
            return snapshot;
        } catch (final RuntimeException ex) {
            final long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
            log.atWarn()
                    .setCause(ex)
                    .addKeyValue(SseLogFields.ACTION, "snapshot_failed")
                    .addKeyValue(SseLogFields.KEY, key)
                    .addKeyValue(SseLogFields.DURATION_MS, durationMs)
                    .log("Snapshot resolution failed; opening SSE stream without snapshot");
            return null;
        }
    }
}

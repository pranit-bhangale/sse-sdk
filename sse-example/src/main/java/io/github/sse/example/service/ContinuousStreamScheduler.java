package io.github.sse.example.service;

import io.github.sse.api.SseClient;
import io.github.sse.example.model.PublishRequest;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Periodically persists updates into MongoDB {@code stream_items} and pushes live SSE events to
 * active subscribers via {@link StreamService}.
 */
@Slf4j
@Component
@RequiredArgsConstructor
public class ContinuousStreamScheduler {

    private final StreamService streamService;
    private final SseClient sseClient;
    private final AtomicBoolean enabled = new AtomicBoolean(true);
    private final AtomicReference<String> targetKey = new AtomicReference<>("live-feed");

    @Scheduled(fixedDelayString = "${sse.example.continuous-interval-ms:2000}")
    public void emitTick() {
        if (!enabled.get()) return;
        final String key = targetKey.get();
        if (sseClient.totalSubscriberCount() == 0) return;
        try {
            final int cpu = ThreadLocalRandom.current().nextInt(15, 95);
            final double latencyMs = Math.round(ThreadLocalRandom.current().nextDouble(4.0, 48.0) * 10.0) / 10.0;
            streamService.saveAndPublishAsync(new PublishRequest(
                    key,
                    "METRIC_TICK",
                    null,
                    cpu > 85 ? "HIGH_LOAD" : "HEALTHY",
                    Map.of(
                            "cpuPercent", cpu,
                            "latencyMs", latencyMs,
                            "activeKeySubscribers", sseClient.subscriberCount(key),
                            "totalSubscribers", sseClient.totalSubscriberCount(),
                            "emittedAt", Instant.now().toString()
                    ),
                    false
            )).exceptionally(ex -> {
                log.warn("Continuous SSE publish failed for key={}: {}", key, ex.getMessage());
                return null;
            });
        } catch (final RuntimeException ex) {
            log.warn("Continuous SSE persistence skipped for key={}: {}", key, ex.getMessage());
        }
    }

    public void configure(final boolean run, final String key) {
        if (key != null && !key.isBlank()) targetKey.set(key.trim());
        enabled.set(run);
    }

    public Map<String, Object> status() {
        return Map.of(
                "enabled", enabled.get(),
                "targetKey", targetKey.get()
        );
    }
}

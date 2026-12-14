package io.github.sse.internal.engine;

import io.github.sse.api.SseClient;
import io.github.sse.spi.SseMessageBus;
import io.github.sse.spi.SseSnapshotProvider;
import lombok.Builder;

import java.time.Duration;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Factory assembling the internal virtual-thread SSE engine behind the public {@link SseClient}
 * interface without exposing implementation classes outside {@code io.github.sse.internal.engine}.
 */
public final class SseClientFactory {

    private SseClientFactory() {
    }

    /**
     * Creates a fully wired {@link SseClient} instance backed by virtual threads.
     *
     * @param bus                          message bus strategy
     * @param defaultSnapshot              fallback snapshot provider
     * @param emitterTimeout               maximum lifetime of each {@code SseEmitter}
     * @param heartbeatInterval            idle heartbeat & reaper sweep interval
     * @param maxSubscribersPerKey         per-key local subscriber limit
     * @param maxTotalSubscribers          global local subscriber limit
     * @param maxQueuedEventsPerSubscriber per-subscriber queue bound
     * @return configured {@link SseClient}
     */
    @Builder
    public static SseClient create(
            final SseMessageBus bus,
            final SseSnapshotProvider defaultSnapshot,
            final Duration emitterTimeout,
            final Duration heartbeatInterval,
            final int maxSubscribersPerKey,
            final int maxTotalSubscribers,
            final int maxQueuedEventsPerSubscriber
    ) {
        final ExecutorService deliveryExecutor = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("sse-delivery-", 0).factory()
        );
        final SubscriberRegistry registry = SubscriberRegistry.builder()
                .emitterTimeout(emitterTimeout)
                .maxPerKey(maxSubscribersPerKey)
                .maxTotalSubscribers(maxTotalSubscribers)
                .maxQueued(maxQueuedEventsPerSubscriber)
                .build();
        final SnapshotCoordinator snapshotCoordinator = SnapshotCoordinator.builder()
                .executor(deliveryExecutor)
                .defaultSnapshot(defaultSnapshot)
                .build();
        final HeartbeatReaper heartbeatReaper = HeartbeatReaper.builder()
                .registry(registry)
                .interval(heartbeatInterval)
                .build();
        return DefaultSseClient.builder()
                .bus(bus)
                .executor(deliveryExecutor)
                .registry(registry)
                .snapshotCoordinator(snapshotCoordinator)
                .heartbeatReaper(heartbeatReaper)
                .build();
    }
}

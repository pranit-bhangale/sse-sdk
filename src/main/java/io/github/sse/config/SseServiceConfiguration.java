package io.github.sse.config;

import io.github.sse.api.SseClient;
import io.github.sse.internal.engine.SseClientFactory;
import io.github.sse.internal.logging.SseLogFields;
import io.github.sse.spi.SseMessageBus;
import io.github.sse.spi.SseSnapshotProvider;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Spring configuration wiring the public {@link SseClient} facade backed by the internal
 * virtual-thread SSE engine.
 */
@Slf4j
@Configuration(proxyBeanMethods = false)
class SseServiceConfiguration {

    @Bean
    @ConditionalOnMissingBean(SseClient.class)
    SseClient sseClient(
            final SseMessageBus bus,
            final ObjectProvider<SseSnapshotProvider> snapshotProvider,
            final SseProperties properties
    ) {
        final SseSnapshotProvider resolvedSnapshot = snapshotProvider.getIfAvailable(() -> SseSnapshotProvider.NONE);
        log.atInfo()
                .addKeyValue(SseLogFields.ACTION, "client_configured")
                .addKeyValue(SseLogFields.BACKEND, properties.backend().name().toLowerCase())
                .addKeyValue(SseLogFields.BUS_TYPE, bus.getClass().getSimpleName())
                .addKeyValue(SseLogFields.HAS_SNAPSHOT, resolvedSnapshot != SseSnapshotProvider.NONE)
                .addKeyValue(SseLogFields.HEARTBEAT_INTERVAL_MS, properties.heartbeatInterval().toMillis())
                .addKeyValue(SseLogFields.MAX_SUBSCRIBERS, properties.maxTotalSubscribers())
                .addKeyValue(SseLogFields.QUEUE_LIMIT, properties.maxQueuedEventsPerSubscriber())
                .log("Configured SseClient facade");
        return SseClientFactory.builder()
                .bus(bus)
                .defaultSnapshot(resolvedSnapshot)
                .emitterTimeout(properties.emitterTimeout())
                .heartbeatInterval(properties.heartbeatInterval())
                .maxSubscribersPerKey(properties.maxSubscribersPerKey())
                .maxTotalSubscribers(properties.maxTotalSubscribers())
                .maxQueuedEventsPerSubscriber(properties.maxQueuedEventsPerSubscriber())
                .build();
    }
}

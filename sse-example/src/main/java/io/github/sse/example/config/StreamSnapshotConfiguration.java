package io.github.sse.example.config;

import io.github.sse.example.repository.StreamItemRepository;
import io.github.sse.model.SseMessage;
import io.github.sse.spi.SseSnapshotProvider;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

/**
 * Provides the global {@link SseSnapshotProvider} backed by the MongoDB {@code stream_items}
 * collection so late subscribers receive the latest persisted state on connect.
 */
@Configuration(proxyBeanMethods = false)
public class StreamSnapshotConfiguration {

    @Bean
    SseSnapshotProvider mongoSnapshotProvider(final StreamItemRepository repository) {
        return key -> repository.findTopByStreamKeyOrderBySequenceDesc(key)
                .map(item -> SseMessage.builder()
                        .id(item.id())
                        .name("SNAPSHOT")
                        .data(Map.of(
                                "streamKey", item.streamKey(),
                                "sequence", item.sequence(),
                                "status", item.status(),
                                "payload", item.payload() != null ? item.payload() : Map.of(),
                                "updatedAt", item.updatedAt().toString()
                        ))
                        .terminal(false)
                        .build());
    }
}

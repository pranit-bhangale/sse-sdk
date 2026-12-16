package io.github.sse.example.config;

import io.github.sse.example.model.StreamItem;
import io.github.sse.example.repository.StreamItemRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.NonNull;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * Seeds initial documents into the MongoDB {@code stream_items} collection on application startup
 * when the collection is empty so snapshots and the UI table have initial data immediately.
 */
@Slf4j
@Component
@RequiredArgsConstructor
@ConditionalOnProperty(prefix = "sse.example", name = "seed-on-startup", havingValue = "true", matchIfMissing = true)
public class StreamDataSeeder implements ApplicationRunner {

    private final StreamItemRepository repository;

    @Override
    public void run(final @NonNull ApplicationArguments args) {
        if (repository.count() > 0) {
            log.debug("Skipping startup seed; stream_items collection already populated");
            return;
        }
        final Instant now = Instant.now();
        final List<StreamItem> seeds = List.of(
                StreamItem.builder()
                        .id("seed-live-feed-1")
                        .streamKey("live-feed")
                        .eventName("METRIC_TICK")
                        .status("HEALTHY")
                        .sequence(1L)
                        .payload(Map.of("cpuPercent", 32, "latencyMs", 12.4, "region", "local"))
                        .terminal(false)
                        .updatedAt(now.minusSeconds(10))
                        .build(),
                StreamItem.builder()
                        .id("seed-order-101-1")
                        .streamKey("order-101")
                        .eventName("ORDER_CREATED")
                        .status("PENDING")
                        .sequence(1L)
                        .payload(Map.of("orderId", "order-101", "amount", 99.00, "currency", "USD"))
                        .terminal(false)
                        .updatedAt(now.minusSeconds(5))
                        .build(),
                StreamItem.builder()
                        .id("seed-order-101-2")
                        .streamKey("order-101")
                        .eventName("ORDER_UPDATED")
                        .status("PROCESSING")
                        .sequence(2L)
                        .payload(Map.of("orderId", "order-101", "amount", 99.00, "currency", "USD"))
                        .terminal(false)
                        .updatedAt(now)
                        .build()
        );
        repository.saveAll(seeds);
        log.info("Seeded {} initial documents into MongoDB stream_items collection", seeds.size());
    }
}

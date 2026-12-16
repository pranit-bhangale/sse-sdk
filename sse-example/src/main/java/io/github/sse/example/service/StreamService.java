package io.github.sse.example.service;

import io.github.sse.api.SseClient;
import io.github.sse.example.model.PublishRequest;
import io.github.sse.example.model.StreamItem;
import io.github.sse.example.repository.StreamItemRepository;
import io.github.sse.model.SseMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Application service interacting exclusively with {@link SseClient} and the MongoDB
 * {@link StreamItemRepository}.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class StreamService {

    private final SseClient sseClient;
    private final StreamItemRepository repository;

    public StreamItem saveAndPublishSync(final PublishRequest request) {
        final StreamItem saved = persist(request);
        final SseMessage message = toSseMessage(saved, request.eventId());
        sseClient.publish(saved.streamKey(), message);
        return saved;
    }

    public CompletableFuture<StreamItem> saveAndPublishAsync(final PublishRequest request) {
        final StreamItem saved = persist(request);
        final SseMessage message = toSseMessage(saved, request.eventId());
        return sseClient.publishAsync(saved.streamKey(), message).thenApply(_ -> saved);
    }

    public List<StreamItem> recentCollectionItems() {
        return repository.findTop25ByOrderByUpdatedAtDesc();
    }

    private StreamItem persist(final PublishRequest request) {
        final long nextSeq = repository.findTopByStreamKeyOrderBySequenceDesc(request.key())
                .map(existing -> existing.sequence() + 1)
                .orElse(1L);
        final StreamItem item = StreamItem.builder()
                .id(request.eventId() != null && !request.eventId().isBlank() ? request.eventId() : UUID.randomUUID().toString())
                .streamKey(request.key())
                .eventName(request.eventName())
                .status(request.status() != null && !request.status().isBlank() ? request.status() : "ACTIVE")
                .sequence(nextSeq)
                .payload(request.payload() != null ? request.payload() : Map.of())
                .terminal(request.terminal())
                .updatedAt(Instant.now())
                .build();
        return repository.save(item);
    }

    private SseMessage toSseMessage(final StreamItem item, final String explicitId) {
        final SseMessage base = SseMessage.builder()
                .id(explicitId != null && !explicitId.isBlank() ? explicitId : item.id())
                .name(item.eventName())
                .data(Map.of(
                        "id", item.id(),
                        "streamKey", item.streamKey(),
                        "sequence", item.sequence(),
                        "status", item.status(),
                        "payload", item.payload(),
                        "updatedAt", item.updatedAt().toString()
                ))
                .build();
        return item.terminal() ? base.asTerminal() : base;
    }
}

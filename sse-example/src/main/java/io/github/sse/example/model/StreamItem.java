package io.github.sse.example.model;

import lombok.Builder;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.index.Indexed;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.Instant;
import java.util.Map;

/**
 * Document stored in the MongoDB {@code stream_items} collection representing persisted SSE state.
 */
@Builder
@Document(collection = "stream_items")
public record StreamItem(
        @Id String id,
        @Indexed String streamKey,
        String eventName,
        String status,
        long sequence,
        Map<String, Object> payload,
        boolean terminal,
        Instant updatedAt
) {
}

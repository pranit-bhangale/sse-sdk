package io.github.sse.service;

import io.github.sse.api.SseClient;
import io.github.sse.model.SseMessage;
import io.github.sse.model.SseSnapshotProvider;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.Objects;

public final class DefaultSseClient implements SseClient {

    private final SubscriptionRegistry registry;

    public DefaultSseClient(final SubscriptionRegistry registry) {
        this.registry = registry;
    }

    @Override
    public SseEmitter subscribe(final String key) {
        return registry.subscribe(Objects.requireNonNull(key, "key"), null);
    }

    @Override
    public SseEmitter subscribe(final String key, final SseSnapshotProvider provider) {
        return registry.subscribe(Objects.requireNonNull(key, "key"), provider);
    }

    @Override
    public SseEmitter subscribeAll() {
        return registry.subscribe(ALL_KEY, null);
    }

    @Override
    public void publish(final String key, final SseMessage message) {
        registry.publish(Objects.requireNonNull(key, "key"), Objects.requireNonNull(message, "message"));
    }
}

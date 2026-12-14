package io.github.sse.internal.engine;

import io.github.sse.api.SseClient;
import io.github.sse.internal.logging.SseLogFields;
import io.github.sse.model.SseEnvelope;
import io.github.sse.model.SseMessage;
import io.github.sse.spi.SseMessageBus;
import io.github.sse.spi.SseSnapshotProvider;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.spi.LoggingEventBuilder;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;

/**
 * Facade implementation of {@link SseClient} orchestrating the internal {@link SubscriberRegistry},
 * {@link SnapshotCoordinator}, {@link HeartbeatReaper}, and {@link SseMessageBus}.
 */
@Slf4j
final class DefaultSseClient implements SseClient, InitializingBean, DisposableBean {

    private final SseMessageBus bus;
    private final ExecutorService executor;
    private final SubscriberRegistry registry;
    private final SnapshotCoordinator snapshotCoordinator;
    private final HeartbeatReaper heartbeatReaper;

    @Builder
    private DefaultSseClient(
            final SseMessageBus bus,
            final ExecutorService executor,
            final SubscriberRegistry registry,
            final SnapshotCoordinator snapshotCoordinator,
            final HeartbeatReaper heartbeatReaper
    ) {
        this.bus = bus;
        this.executor = executor;
        this.registry = registry;
        this.snapshotCoordinator = snapshotCoordinator;
        this.heartbeatReaper = heartbeatReaper;
    }

    @Override
    public void afterPropertiesSet() {
        bus.subscribe(this::dispatchLocal);
        heartbeatReaper.start();
        log.atInfo()
                .addKeyValue(SseLogFields.ACTION, "client_started")
                .addKeyValue(SseLogFields.BUS_TYPE, bus.getClass().getSimpleName())
                .log("SSE client initialized");
    }

    private void dispatchLocal(final SseEnvelope envelope) {
        registry.deliver(envelope.key(), envelope.message());
        if (!ALL_KEY.equals(envelope.key())) registry.deliver(ALL_KEY, envelope.message());
    }

    @Override
    public void destroy() {
        final int remaining = registry.totalCount();
        heartbeatReaper.close();
        bus.close();
        registry.closeAll();
        executor.shutdown();
        log.atInfo()
                .addKeyValue(SseLogFields.ACTION, "client_stopped")
                .addKeyValue(SseLogFields.REMAINING_SUBSCRIBERS, remaining)
                .log("SSE client shut down");
    }

    @Override
    public SseEmitter subscribe(final String key) {
        return subscribe(key, null);
    }

    @Override
    public SseEmitter subscribe(final String key, final SseSnapshotProvider snapshotProvider) {
        final Subscriber subscriber = registry.register(key, executor);
        snapshotCoordinator.openAsync(subscriber, snapshotProvider);
        return subscriber.emitter();
    }

    @Override
    public SseEmitter subscribeAll() {
        return subscribe(ALL_KEY, null);
    }

    @Override
    public CompletableFuture<SseEmitter> subscribeAsync(final String key) {
        return subscribeAsync(key, null);
    }

    @Override
    public CompletableFuture<SseEmitter> subscribeAsync(
            final String key, final SseSnapshotProvider snapshotProvider
    ) {
        final Subscriber subscriber;
        try {
            subscriber = registry.register(key, executor);
        } catch (final RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
        try {
            return snapshotCoordinator.openAsync(subscriber, snapshotProvider)
                    .thenApply(_ -> subscriber.emitter());
        } catch (final RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    @Override
    public CompletableFuture<SseEmitter> subscribeAllAsync() {
        return subscribeAsync(ALL_KEY, null);
    }

    @Override
    public void publish(final String key, final SseMessage message) {
        final SseEnvelope envelope = SseEnvelope.builder().key(key).message(message).build();
        logPublish(envelope, false);
        bus.publish(envelope);
    }

    @Override
    public CompletableFuture<Void> publishAsync(final String key, final SseMessage message) {
        final SseEnvelope envelope = SseEnvelope.builder().key(key).message(message).build();
        logPublish(envelope, true);
        return CompletableFuture.runAsync(() -> bus.publish(envelope), executor)
                .whenComplete((_, ex) -> {
                    if (ex != null) {
                        log.atError()
                                .setCause(ex)
                                .addKeyValue(SseLogFields.ACTION, "publish_failed")
                                .addKeyValue(SseLogFields.KEY, envelope.key())
                                .addKeyValue(SseLogFields.EVENT_NAME, envelope.message().name())
                                .log("Asynchronous SSE publish failed");
                    }
                });
    }

    @Override
    public int subscriberCount(final String key) {
        return registry.count(key);
    }

    @Override
    public int totalSubscriberCount() {
        return registry.totalCount();
    }

    private void logPublish(final SseEnvelope envelope, final boolean async) {
        final SseMessage message = envelope.message();
        LoggingEventBuilder event = log.atDebug()
                .addKeyValue(SseLogFields.ACTION, "publish")
                .addKeyValue(SseLogFields.KEY, envelope.key())
                .addKeyValue(SseLogFields.EVENT_NAME, message.name())
                .addKeyValue(SseLogFields.TERMINAL, message.terminal())
                .addKeyValue(SseLogFields.ASYNC, async);
        if (message.id() != null) event = event.addKeyValue(SseLogFields.EVENT_ID, message.id());
        event.log("Publishing SSE event");
    }
}

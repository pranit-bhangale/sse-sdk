package io.github.sse.api;

import io.github.sse.exception.SseCapacityExceededException;
import io.github.sse.model.SseMessage;
import io.github.sse.spi.SseSnapshotProvider;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.concurrent.CompletableFuture;

/**
 * Single public Facade of the SSE SDK.
 *
 * <p>Client applications interact exclusively with {@code SseClient} to manage Server-Sent Events
 * subscriptions and publish events. All subscriber registries, actor queues, snapshot resolution,
 * heartbeats, virtual-thread delivery, and bus transport (in-memory by default, or Redis when
 * enabled via {@code sse.sdk.backend=redis}) happen internally inside the library.
 */
public interface SseClient {

    /**
     * Wildcard subscription key that receives every published event across all keys.
     */
    String ALL_KEY = "*";

    /**
     * Subscribes to events for {@code key} using the globally configured {@link SseSnapshotProvider}
     * (if any). Snapshot loading and event delivery run asynchronously on virtual threads.
     *
     * @param key non-blank subscription key
     * @return the {@link SseEmitter} to return from a Spring MVC controller
     * @throws IllegalArgumentException     if {@code key} is {@code null} or blank
     * @throws SseCapacityExceededException if the per-key or global subscriber limit is reached
     */
    SseEmitter subscribe(String key);

    /**
     * Subscribes to events for {@code key} using a call-specific {@link SseSnapshotProvider}.
     *
     * @param key              non-blank subscription key
     * @param snapshotProvider optional provider supplying initial state; falls back to the global
     *                         provider when {@code null}
     * @return the {@link SseEmitter} to return from a Spring MVC controller
     * @throws IllegalArgumentException     if {@code key} is {@code null} or blank
     * @throws SseCapacityExceededException if the per-key or global subscriber limit is reached
     */
    SseEmitter subscribe(String key, SseSnapshotProvider snapshotProvider);

    /**
     * Subscribes to every event published to any key. No initial snapshot is sent, and terminal
     * events do not close wildcard streams.
     *
     * @return the {@link SseEmitter} bound to {@link #ALL_KEY}
     * @throws SseCapacityExceededException if the per-key or global subscriber limit is reached
     */
    SseEmitter subscribeAll();

    /**
     * Asynchronously subscribes to events for {@code key} on a virtual thread, returning a
     * {@link CompletableFuture} that completes once the initial snapshot (if any) and {@code CONNECTED}
     * prologue have been queued.
     *
     * @param key non-blank subscription key
     * @return future resolving to the registered {@link SseEmitter}
     */
    CompletableFuture<SseEmitter> subscribeAsync(String key);

    /**
     * Asynchronously subscribes to events for {@code key} with a call-specific
     * {@link SseSnapshotProvider}, completing once the snapshot and {@code CONNECTED} prologue are queued.
     *
     * @param key              non-blank subscription key
     * @param snapshotProvider optional provider supplying initial state; falls back to the global
     *                         provider when {@code null}
     * @return future resolving to the registered {@link SseEmitter}
     */
    CompletableFuture<SseEmitter> subscribeAsync(String key, SseSnapshotProvider snapshotProvider);

    /**
     * Asynchronously subscribes to {@link #ALL_KEY} on a virtual thread.
     *
     * @return future resolving to the registered wildcard {@link SseEmitter}
     */
    CompletableFuture<SseEmitter> subscribeAllAsync();

    /**
     * Publishes an event to all subscribers of {@code key} and {@link #ALL_KEY} across every
     * active node in the configured message bus.
     *
     * @param key     non-blank target subscription key
     * @param message event payload to publish
     * @throws IllegalArgumentException if {@code key} is blank or {@code message} is {@code null}
     */
    void publish(String key, SseMessage message);

    /**
     * Publishes an event asynchronously on a virtual thread, returning a {@link CompletableFuture}
     * that completes when the configured message bus accepts the envelope.
     *
     * @param key     non-blank target subscription key
     * @param message event payload to publish
     * @return future representing completion of the bus publish operation
     * @throws IllegalArgumentException if {@code key} is blank or {@code message} is {@code null}
     */
    CompletableFuture<Void> publishAsync(String key, SseMessage message);

    /**
     * Returns the current number of active local subscribers registered for {@code key}.
     *
     * @param key non-blank subscription key
     * @return count of active local subscribers
     * @throws IllegalArgumentException if {@code key} is {@code null} or blank
     */
    int subscriberCount(String key);

    /**
     * Returns the total number of active local subscribers across all subscription keys.
     *
     * @return total active local subscriber count
     */
    int totalSubscriberCount();
}

package io.github.sse.api;

import io.github.sse.model.SseMessage;
import io.github.sse.model.SseSnapshotProvider;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Entry point of the SSE SDK. Inject it, call {@link #subscribe(String)} from a controller and return
 * the emitter; call {@link #publish(String, SseMessage)} from anywhere (any thread, any node when Redis is used).
 */
public interface SseClient {

    /** Key that receives every published event. */
    String ALL_KEY = "*";

    /** Subscribe to events for {@code key}, using the globally configured {@link SseSnapshotProvider} (if any). */
    SseEmitter subscribe(String key);

    /** Subscribe with a snapshot provider specific to this call. */
    SseEmitter subscribe(String key, SseSnapshotProvider snapshotProvider);

    /** Subscribe to every event of every key. No snapshot is sent and terminal events do not close the stream. */
    SseEmitter subscribeAll();

    /** Publish to subscribers of {@code key} and to {@link #ALL_KEY} subscribers, on every node. */
    void publish(String key, SseMessage message);
}

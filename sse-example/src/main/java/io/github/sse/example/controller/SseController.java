package io.github.sse.example.controller;

import io.github.sse.api.SseClient;
import io.github.sse.example.model.PublishRequest;
import io.github.sse.example.model.StreamItem;
import io.github.sse.example.service.ContinuousStreamScheduler;
import io.github.sse.example.service.StreamService;
import io.github.sse.model.SseMessage;
import io.github.sse.spi.SseSnapshotProvider;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

/**
 * REST and SSE endpoints exercising every {@link SseClient} method: sync/async subscribe,
 * custom snapshot provider, wildcard subscribeAll, sync/async publish, and subscriber counts.
 */
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class SseController {

    private final SseClient sseClient;
    private final StreamService streamService;
    private final ContinuousStreamScheduler scheduler;

    @GetMapping(path = "/sse/subscribe/{key}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter subscribe(@PathVariable final String key) {
        return sseClient.subscribe(key);
    }

    @GetMapping(path = "/sse/subscribe/{key}/custom-snapshot", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter subscribeWithCustomSnapshot(@PathVariable final String key) {
        return sseClient.subscribe(key, customSnapshotProvider());
    }

    @GetMapping(path = "/sse/subscribe-async/{key}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public CompletableFuture<SseEmitter> subscribeAsync(@PathVariable final String key) {
        return sseClient.subscribeAsync(key);
    }

    @GetMapping(path = "/sse/subscribe-async/{key}/custom-snapshot", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public CompletableFuture<SseEmitter> subscribeAsyncWithCustomSnapshot(@PathVariable final String key) {
        return sseClient.subscribeAsync(key, customSnapshotProvider());
    }

    @GetMapping(path = "/sse/subscribe-all", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter subscribeAll() {
        return sseClient.subscribeAll();
    }

    @GetMapping(path = "/sse/subscribe-all-async", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public CompletableFuture<SseEmitter> subscribeAllAsync() {
        return sseClient.subscribeAllAsync();
    }

    @PostMapping("/sse/publish")
    public StreamItem publishSync(@Valid @RequestBody final PublishRequest request) {
        return streamService.saveAndPublishSync(request);
    }

    @PostMapping("/sse/publish-async")
    public CompletableFuture<StreamItem> publishAsync(@Valid @RequestBody final PublishRequest request) {
        return streamService.saveAndPublishAsync(request);
    }

    @GetMapping("/sse/stats")
    public Map<String, Object> stats(@RequestParam(defaultValue = "live-feed") final String key) {
        return Map.of(
                "key", key,
                "keySubscribers", sseClient.subscriberCount(key),
                "wildcardSubscribers", sseClient.subscriberCount(SseClient.ALL_KEY),
                "totalSubscribers", sseClient.totalSubscriberCount()
        );
    }

    @GetMapping("/collection")
    public List<StreamItem> collection() {
        return streamService.recentCollectionItems();
    }

    @PostMapping("/continuous")
    public Map<String, Object> toggleContinuous(
            @RequestParam(defaultValue = "true") final boolean enabled,
            @RequestParam(required = false) final String key
    ) {
        scheduler.configure(enabled, key);
        return scheduler.status();
    }

    @GetMapping("/continuous")
    public Map<String, Object> continuousStatus() {
        return scheduler.status();
    }

    private SseSnapshotProvider customSnapshotProvider() {
        return key -> Optional.of(SseMessage.builder()
                .name("CUSTOM_SNAPSHOT")
                .data(Map.of(
                        "streamKey", key,
                        "source", "per-call-SseSnapshotProvider",
                        "generatedAt", Instant.now().toString()
                ))
                .build());
    }
}

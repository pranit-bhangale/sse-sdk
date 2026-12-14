# sse-sdk

Spring Boot 4.2.0 (Java 25) Server-Sent Events (SSE) SDK with virtual-thread delivery, `CompletableFuture` async APIs, bounded per-subscriber backpressure, heartbeats, snapshots, and pluggable transport (`MEMORY` by default, opt-in `REDIS` Pub/Sub).

## Requirements

- Java 25
- Spring Boot 4.2.0 (`spring-boot-starter-webmvc`, `spring-boot-starter-validation`)
- Optional: `spring-boot-starter-data-redis` when enabling `sse.sdk.backend=redis`

## Public API

Client applications interact exclusively through `io.github.sse.api.SseClient`. All subscriber registries, actor queues, virtual-thread executors, heartbeats, and message bus internals are encapsulated inside the SDK.

### 1. Subscribe in a Controller

```java
@RestController
@RequestMapping("/events")
public class EventController {

    private final SseClient sseClient;

    public EventController(SseClient sseClient) {
        this.sseClient = sseClient;
    }

    @GetMapping(path = "/{key}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter subscribe(@PathVariable String key) {
        return sseClient.subscribe(key);
    }

    @GetMapping(path = "/all", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter subscribeAll() {
        return sseClient.subscribeAll();
    }
}
```

You can also use `subscribeAsync(...)` / `subscribeAllAsync()` to obtain a `CompletableFuture<SseEmitter>` once the initial snapshot and `CONNECTED` prologue are queued.

### 2. Publish Events

```java
SseMessage message = SseMessage.builder()
        .id("evt-101")
        .name("ORDER_UPDATED")
        .data(Map.of("orderId", "123", "status", "SHIPPED"))
        .build();

// Synchronous handoff to the active bus
sseClient.publish("order-123", message);

// Asynchronous handoff on a virtual thread
CompletableFuture<Void> future = sseClient.publishAsync("order-123", message.asTerminal());
```

Marking a message with `.asTerminal()` (or `.terminal(true)`) closes per-key subscribers after delivery while leaving `subscribeAll()` streams open.

### 3. Late-Subscriber Snapshots

Register an `SseSnapshotProvider` bean globally or pass one per `subscribe(key, provider)` call. Snapshot lookup executes asynchronously on a virtual thread; any live events published while the snapshot is loading are buffered behind `CONNECTED` and the snapshot in FIFO order.

## Package Structure

- `io.github.sse.api` — Public `SseClient` facade (single entry point for client applications)
- `io.github.sse.model` — Immutable validated models (`SseMessage`, `SseEnvelope`)
- `io.github.sse.spi` — Extension SPIs (`SseMessageBus`, `SseSnapshotProvider`)
- `io.github.sse.exception` — `SseCapacityExceededException`
- `io.github.sse.config` — All Spring Boot configuration & properties (`SseAutoConfiguration`, `SseBusConfiguration`, `SseServiceConfiguration`, `SseProperties`)
- `io.github.sse.internal.*` — Encapsulated bus and virtual-thread delivery internals

## Configuration (`sse.sdk`)

In-memory transport is active by default with zero external infrastructure.

```yaml
sse:
  sdk:
    backend: memory # default; set to 'redis' to enable multi-node Redis Pub/Sub
    emitter-timeout: 10m
    heartbeat-interval: 25s
    max-subscribers-per-key: 100
    max-total-subscribers: 10000
    max-queued-events-per-subscriber: 256
    redis:
      channel: sse:sdk:events
```

### Enabling Redis Multi-Node Transport

1. Add `org.springframework.boot:spring-boot-starter-data-redis` to your application.
2. Configure your Spring Data Redis connection (`spring.data.redis.*`).
3. Set `sse.sdk.backend=redis`.

## Structured Logging

The SDK emits structured SLF4J 2.x key-value pairs (`sse.action`, `sse.key`, `sse.event_name`, `sse.backend`, `sse.close_reason`, `sse.total_subscribers`, `sse.duration_ms`, etc.) without logging event payload bodies (`data`). Enable Spring Boot's structured console output in your application to emit JSON logs directly:

```yaml
logging:
  structured:
    format:
      console: ecs # or logstash
  level:
    io.github.sse: INFO # set to DEBUG for per-subscriber open/close/publish diagnostics
```

package io.github.sse.service;

import io.github.sse.api.SseClient;
import io.github.sse.exception.SseCapacityExceededException;
import io.github.sse.model.SseEnvelope;
import io.github.sse.model.SseMessage;
import io.github.sse.bus.SseMessageBus;
import io.github.sse.model.SseSnapshotProvider;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Lock-free registry of local subscribers. All mutation of the key→subscribers map goes through
 * {@link ConcurrentHashMap#compute}, so the capacity check, insert and empty-set cleanup are atomic
 * without any per-key lock (and without lock-lifecycle races).
 */
@Slf4j
public final class SubscriptionRegistry {

    private final Map<String, Set<Subscriber>> byKey = new ConcurrentHashMap<>();
    private final SseMessageBus bus;
    private final Executor executor;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        final Thread t = new Thread(r, "sse-heartbeat");
        t.setDaemon(true);
        return t;
    });
    private final SseSnapshotProvider defaultSnapshot;
    private final Duration emitterTimeout;
    private final Duration heartbeatInterval;
    private final int maxPerKey;
    private final int maxQueued;

    public SubscriptionRegistry(final SseMessageBus bus, final Executor executor,
                                final SseSnapshotProvider defaultSnapshot,
                                final Duration emitterTimeout, final Duration heartbeatInterval,
                                final int maxPerKey, final int maxQueued) {
        this.bus = bus;
        this.executor = executor;
        this.defaultSnapshot = defaultSnapshot;
        this.emitterTimeout = emitterTimeout;
        this.heartbeatInterval = heartbeatInterval;
        this.maxPerKey = maxPerKey;
        this.maxQueued = maxQueued;
    }

    public void start() {
        bus.subscribe(this::dispatchLocal);
        final long ms = heartbeatInterval.toMillis();
        scheduler.scheduleWithFixedDelay(this::heartbeats, ms, ms, TimeUnit.MILLISECONDS);
    }

    public void shutdown() {
        scheduler.shutdownNow();
        bus.close();
        byKey.values().forEach(set -> set.forEach(Subscriber::close));
        if (executor instanceof ExecutorService es) es.shutdown();
    }

    public SseEmitter subscribe(final String key, final SseSnapshotProvider provider) {
        final boolean all = SseClient.ALL_KEY.equals(key);
        final SseEmitter emitter = new SseEmitter(emitterTimeout.toMillis());
        final Subscriber sub = new Subscriber(key, emitter, executor, maxQueued, !all, this::remove);

        register(key, sub);                       // from here on, live events are queued (gated)
        emitter.onCompletion(sub::close);
        emitter.onTimeout(sub::close);
        emitter.onError(ex -> sub.close());

        SseMessage snapshot = null;
        if (!all) {
            try {
                snapshot = (provider != null ? provider : defaultSnapshot).snapshot(key).orElse(null);
            } catch (final RuntimeException ex) {
                log.debug("Snapshot failed for key={}: {}", key, ex.toString());
            }
        }
        sub.open(SseMessage.of("CONNECTED", Map.of("subscription", key, "status", "listening")), snapshot);
        return emitter;
    }

    public void publish(final String key, final SseMessage message) {
        bus.publish(new SseEnvelope(key, message));
    }

    /** Invoked by the bus on every node for every published envelope. */
    void dispatchLocal(final SseEnvelope env) {
        deliver(env.key(), env.message());
        if (!SseClient.ALL_KEY.equals(env.key())) deliver(SseClient.ALL_KEY, env.message());
    }

    private void deliver(final String key, final SseMessage message) {
        final Set<Subscriber> subs = byKey.get(key);
        if (subs != null) subs.forEach(s -> s.offer(message));
    }

    private void register(final String key, final Subscriber sub) {
        byKey.compute(key, (k, set) -> {
            final Set<Subscriber> s = set != null ? set : ConcurrentHashMap.newKeySet();
            if (s.size() >= maxPerKey) throw new SseCapacityExceededException(k, maxPerKey);
            s.add(sub);
            return s;
        });
    }

    private void remove(final Subscriber sub) {
        byKey.computeIfPresent(sub.key, (k, set) -> {
            set.remove(sub);
            return set.isEmpty() ? null : set;
        });
    }

    private void heartbeats() {
        final long now = System.currentTimeMillis();
        byKey.values().forEach(set -> set.forEach(s -> s.heartbeat(now)));
    }

    int subscriberCount(final String key) {
        final Set<Subscriber> s = byKey.get(key);
        return s == null ? 0 : s.size();
    }
}
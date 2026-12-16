package io.github.sse.internal.engine;

import io.github.sse.api.SseClient;
import io.github.sse.exception.SseCapacityExceededException;
import io.github.sse.internal.logging.SseLogFields;
import io.github.sse.model.SseMessage;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.util.Assert;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/**
 * Thread-safe repository of active local {@link Subscriber} instances.
 *
 * <p>Uses {@link ConcurrentHashMap#compute} / {@link ConcurrentHashMap#computeIfPresent} for
 * atomic per-key registration and empty-set eviction without per-key locks, paired with a
 * lock-free {@link AtomicInteger} global capacity guard.
 */
@Slf4j
final class SubscriberRegistry {

    private static final Duration MAX_DEADLINE_DURATION = Duration.ofDays(3650);

    private final ConcurrentHashMap<String, Set<Subscriber>> byKey = new ConcurrentHashMap<>();
    private final AtomicInteger totalSubscribers = new AtomicInteger();
    private final Duration emitterTimeout;
    private final int maxPerKey;
    private final int maxTotalSubscribers;
    private final int maxQueued;

    @Builder
    private SubscriberRegistry(
            final Duration emitterTimeout,
            final int maxPerKey,
            final int maxTotalSubscribers,
            final int maxQueued
    ) {
        this.emitterTimeout = emitterTimeout;
        this.maxPerKey = maxPerKey;
        this.maxTotalSubscribers = maxTotalSubscribers;
        this.maxQueued = maxQueued;
    }

    Subscriber register(final String key, final Executor deliveryExecutor) {
        Assert.hasText(key, "key must not be blank");
        final boolean all = SseClient.ALL_KEY.equals(key);
        final SseEmitter emitter = new SseEmitter(emitterTimeout.toMillis());
        final Subscriber subscriber = Subscriber.builder()
                .key(key)
                .emitter(emitter)
                .executor(deliveryExecutor)
                .maxQueued(maxQueued)
                .closeOnTerminal(!all)
                .deadlineNanos(System.nanoTime() + cappedTimeoutNanos())
                .onClose(this::remove)
                .build();

        reserveGlobalSlot(key);
        final int[] keyCount = new int[1];
        try {
            byKey.compute(key, (k, existing) -> {
                final Set<Subscriber> set = existing != null ? existing : ConcurrentHashMap.newKeySet();
                if (set.size() >= maxPerKey) {
                    log.atWarn()
                            .addKeyValue(SseLogFields.ACTION, "capacity_rejected")
                            .addKeyValue(SseLogFields.LIMIT_SCOPE, "per_key")
                            .addKeyValue(SseLogFields.KEY, k)
                            .addKeyValue(SseLogFields.MAX_SUBSCRIBERS, maxPerKey)
                            .log("Rejected SSE subscription: per-key subscriber limit reached");
                    throw new SseCapacityExceededException(k, maxPerKey);
                }
                set.add(subscriber);
                keyCount[0] = set.size();
                return set;
            });
        } catch (final RuntimeException ex) {
            totalSubscribers.decrementAndGet();
            throw ex;
        }

        emitter.onCompletion(() -> subscriber.close(CloseReason.CONTAINER_COMPLETION));
        emitter.onTimeout(() -> subscriber.close(CloseReason.CONTAINER_TIMEOUT));
        emitter.onError(_ -> subscriber.close(CloseReason.CONTAINER_ERROR));

        log.atDebug()
                .addKeyValue(SseLogFields.ACTION, "subscriber_registered")
                .addKeyValue(SseLogFields.KEY, key)
                .addKeyValue(SseLogFields.KEY_SUBSCRIBERS, keyCount[0])
                .addKeyValue(SseLogFields.TOTAL_SUBSCRIBERS, totalSubscribers.get())
                .log("Registered SSE subscriber");
        return subscriber;
    }

    private long cappedTimeoutNanos() {
        return emitterTimeout.compareTo(MAX_DEADLINE_DURATION) > 0
                ? MAX_DEADLINE_DURATION.toNanos()
                : emitterTimeout.toNanos();
    }

    private void remove(final Subscriber subscriber) {
        final boolean[] removed = {false};
        byKey.computeIfPresent(subscriber.key, (_, existing) -> {
            removed[0] = existing.remove(subscriber);
            return existing.isEmpty() ? null : existing;
        });
        if (removed[0]) {
            final int remainingTotal = totalSubscribers.decrementAndGet();
            log.atDebug()
                    .addKeyValue(SseLogFields.ACTION, "subscriber_unregistered")
                    .addKeyValue(SseLogFields.KEY, subscriber.key)
                    .addKeyValue(SseLogFields.TOTAL_SUBSCRIBERS, remainingTotal)
                    .log("Unregistered SSE subscriber");
        }
    }

    private void reserveGlobalSlot(final String key) {
        while (true) {
            final int current = totalSubscribers.get();
            if (current >= maxTotalSubscribers) {
                log.atWarn()
                        .addKeyValue(SseLogFields.ACTION, "capacity_rejected")
                        .addKeyValue(SseLogFields.LIMIT_SCOPE, "global")
                        .addKeyValue(SseLogFields.KEY, key)
                        .addKeyValue(SseLogFields.MAX_SUBSCRIBERS, maxTotalSubscribers)
                        .log("Rejected SSE subscription: global subscriber limit reached");
                throw SseCapacityExceededException.globalLimit(key, maxTotalSubscribers);
            }
            if (totalSubscribers.compareAndSet(current, current + 1)) {
                return;
            }
        }
    }

    void deliver(final String key, final SseMessage message) {
        final Set<Subscriber> subscribers = byKey.get(key);
        if (subscribers != null) subscribers.forEach(subscriber -> subscriber.offer(message));
    }

    void forEach(final Consumer<Subscriber> action) {
        byKey.values().forEach(set -> set.forEach(action));
    }

    int count(final String key) {
        Assert.hasText(key, "key must not be blank");
        final Set<Subscriber> subscribers = byKey.get(key);
        return subscribers == null ? 0 : subscribers.size();
    }

    int totalCount() {
        return totalSubscribers.get();
    }

    void closeAll() {
        byKey.values().forEach(set -> List.copyOf(set).forEach(sub -> sub.close(CloseReason.SHUTDOWN)));
    }
}

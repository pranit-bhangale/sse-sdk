package io.github.sse.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

/**
 * Configuration properties for the SSE SDK under prefix {@code sse.sdk}.
 *
 * <p>Validated once at startup by Spring Boot's Bean Validation support.
 *
 * @param backend                      message bus backend; {@link Backend#MEMORY} by default, or
 *                                     {@link Backend#REDIS} when multi-node Redis Pub/Sub is enabled
 * @param emitterTimeout               timeout for each {@code SseEmitter}; must be positive
 * @param heartbeatInterval            interval at which idle streams receive {@code HEARTBEAT} events; must be positive
 * @param maxSubscribersPerKey         maximum concurrent local subscribers per subscription key
 * @param maxTotalSubscribers          maximum total concurrent local subscribers across all keys
 * @param maxQueuedEventsPerSubscriber maximum buffered events per subscriber before slow-consumer eviction
 * @param redis                        Redis-specific settings used when {@code backend = REDIS}
 */
@Validated
@ConfigurationProperties("sse.sdk")
public record SseProperties(

        @NotNull @DefaultValue("MEMORY") Backend backend,

        @NotNull @DefaultValue("10m") Duration emitterTimeout,

        @NotNull @DefaultValue("25s") Duration heartbeatInterval,

        @Positive @DefaultValue("100") int maxSubscribersPerKey,

        @Positive @DefaultValue("10000") int maxTotalSubscribers,

        @Positive @DefaultValue("256") int maxQueuedEventsPerSubscriber,

        @NotNull @Valid @DefaultValue Redis redis
) {

    @AssertTrue(message = "sse.sdk.emitter-timeout must be positive")
    public boolean isEmitterTimeoutPositive() {
        return emitterTimeout == null || (!emitterTimeout.isNegative() && !emitterTimeout.isZero());
    }

    @AssertTrue(message = "sse.sdk.heartbeat-interval must be positive")
    public boolean isHeartbeatIntervalPositive() {
        return heartbeatInterval == null || (!heartbeatInterval.isNegative() && !heartbeatInterval.isZero());
    }

    /**
     * Supported transport backends for distributing SSE events across subscribers.
     */
    public enum Backend {
        /**
         * Single-node in-memory transport (enabled by default).
         */
        MEMORY,
        /**
         * Multi-node Redis Pub/Sub transport (requires {@code spring-boot-starter-data-redis}).
         */
        REDIS
    }

    /**
     * Redis Pub/Sub settings applied when {@link Backend#REDIS} is enabled.
     *
     * @param channel Redis Pub/Sub channel carrying serialized SSE envelopes
     */
    public record Redis(@NotBlank @DefaultValue("sse:sdk:events") String channel) {
    }
}

package io.github.sse.internal.bus;

import io.github.sse.spi.SseMessageBus;
import lombok.Builder;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import tools.jackson.databind.ObjectMapper;

/**
 * Factory creating the optional Redis Pub/Sub {@link SseMessageBus} implementation without
 * exposing {@link RedisSseMessageBus} outside {@code io.github.sse.internal.bus}.
 */
public final class RedisSseMessageBusFactory {

    private RedisSseMessageBusFactory() {
    }

    /**
     * Builds a Redis-backed {@link SseMessageBus}.
     *
     * @param redis     template used to publish serialized envelopes
     * @param container listener container subscribed to {@code channel}
     * @param mapper    Jackson 3 {@link ObjectMapper}
     * @param channel   Redis Pub/Sub channel name
     * @return configured Redis {@link SseMessageBus}
     */
    @Builder
    public static SseMessageBus create(
            final StringRedisTemplate redis,
            final RedisMessageListenerContainer container,
            final ObjectMapper mapper, final String channel
    ) {
        return RedisSseMessageBus.builder()
                .redis(redis)
                .container(container)
                .mapper(mapper)
                .channel(channel)
                .build();
    }
}

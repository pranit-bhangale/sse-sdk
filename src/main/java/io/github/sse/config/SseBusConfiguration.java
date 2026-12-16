package io.github.sse.config;

import io.github.sse.internal.bus.RedisSseMessageBusFactory;
import io.github.sse.internal.bus.SseMessageBusFactory;
import io.github.sse.internal.logging.SseLogFields;
import io.github.sse.spi.SseMessageBus;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.util.concurrent.Executors;

/**
 * Spring configuration selecting the active {@link SseMessageBus} strategy.
 *
 * <p>Uses the in-memory bus by default ({@code sse.sdk.backend=memory} or omitted) and activates
 * the Redis Pub/Sub bus only when {@code sse.sdk.backend=redis}.
 */
@Slf4j
@Configuration(proxyBeanMethods = false)
class SseBusConfiguration {

    @Bean
    @ConditionalOnMissingBean(SseMessageBus.class)
    @ConditionalOnProperty(prefix = "sse.sdk", name = "backend", havingValue = "memory", matchIfMissing = true)
    SseMessageBus inMemorySseMessageBus() {
        log.atInfo()
                .addKeyValue(SseLogFields.ACTION, "bus_configured")
                .addKeyValue(SseLogFields.BACKEND, "memory")
                .log("Configured in-memory SSE message bus");
        return SseMessageBusFactory.inMemory();
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass({RedisConnectionFactory.class, ObjectMapper.class})
    @ConditionalOnProperty(prefix = "sse.sdk", name = "backend", havingValue = "redis")
    static class RedisBackendConfiguration {

        @Bean
        @ConditionalOnMissingBean(name = "sseRedisListenerContainer")
        RedisMessageListenerContainer sseRedisListenerContainer(final RedisConnectionFactory connectionFactory) {
            final RedisMessageListenerContainer container = new RedisMessageListenerContainer();
            container.setConnectionFactory(connectionFactory);
            container.setTaskExecutor(
                    Executors.newThreadPerTaskExecutor(Thread.ofVirtual().name("sse-redis-listener-", 0).factory())
            );
            return container;
        }

        @Bean
        @ConditionalOnMissingBean(SseMessageBus.class)
        SseMessageBus redisSseMessageBus(
                final RedisConnectionFactory connectionFactory,
                final RedisMessageListenerContainer sseRedisListenerContainer,
                final ObjectProvider<ObjectMapper> mapperProvider,
                final SseProperties properties
        ) {
            final String channel = properties.redis().channel();
            final ObjectMapper mapper = mapperProvider.getIfAvailable(
                    () -> JsonMapper.builder().findAndAddModules().build()
            );
            log.atInfo()
                    .addKeyValue(SseLogFields.ACTION, "bus_configured")
                    .addKeyValue(SseLogFields.BACKEND, "redis")
                    .addKeyValue(SseLogFields.CHANNEL, channel)
                    .log("Configured Redis Pub/Sub SSE message bus");
            return RedisSseMessageBusFactory.builder()
                    .redis(new StringRedisTemplate(connectionFactory))
                    .container(sseRedisListenerContainer)
                    .mapper(mapper)
                    .channel(channel)
                    .build();
        }
    }
}

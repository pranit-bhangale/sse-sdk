package io.github.sse.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sse.api.SseClient;
import io.github.sse.bus.InMemorySseMessageBus;
import io.github.sse.bus.RedisSseMessageBus;
import io.github.sse.bus.SseMessageBus;
import io.github.sse.properties.SseProperties;
import io.github.sse.service.DefaultSseClient;
import io.github.sse.model.SseSnapshotProvider;
import io.github.sse.service.SubscriptionRegistry;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.util.concurrent.Executors;

@AutoConfiguration
@ConditionalOnClass(SseEmitter.class)
@EnableConfigurationProperties(SseProperties.class)
public class SseAutoConfiguration {

    /**
     * Default backend: in-memory. Active unless pranit.sse.backend=redis; any user-defined SseMessageBus also wins.
     */
    @Bean
    @ConditionalOnMissingBean(SseMessageBus.class)
    @ConditionalOnProperty(prefix = "sse.sdk", name = "backend", havingValue = "memory", matchIfMissing = true)
    SseMessageBus inMemorySseMessageBus() {
        return new InMemorySseMessageBus();
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(RedisConnectionFactory.class)
    @ConditionalOnProperty(prefix = "sse.sdk", name = "backend", havingValue = "redis")
    static class RedisBackendConfiguration {

        @Bean
        @ConditionalOnMissingBean(name = "sseRedisListenerContainer")
        RedisMessageListenerContainer sseRedisListenerContainer(final RedisConnectionFactory cf) {
            final RedisMessageListenerContainer c = new RedisMessageListenerContainer();
            c.setConnectionFactory(cf);
            return c;
        }

        @Bean
        @ConditionalOnMissingBean(SseMessageBus.class)
        SseMessageBus redisSseMessageBus(
                final RedisConnectionFactory cf,
                final RedisMessageListenerContainer sseRedisListenerContainer,
                final ObjectProvider<ObjectMapper> mapper,
                final SseProperties props
        ) {
            return new RedisSseMessageBus(new StringRedisTemplate(cf), sseRedisListenerContainer, mapper.getIfAvailable(
                    () -> new ObjectMapper().findAndRegisterModules()), props.redis().channel()
            );
        }
    }

    /**
     * Socket writes block, so deliveries run on virtual threads (owned and closed by the registry).
     */
    @Bean(initMethod = "start", destroyMethod = "shutdown")
    @ConditionalOnMissingBean
    SubscriptionRegistry sseSubscriptionRegistry(
            final SseMessageBus bus,
            final ObjectProvider<SseSnapshotProvider> snapshot,
            final SseProperties p
    ) {
        return new SubscriptionRegistry(bus, Executors.newVirtualThreadPerTaskExecutor(), snapshot.getIfAvailable(
                () -> SseSnapshotProvider.NONE),
                p.emitterTimeout(), p.heartbeatInterval(), p.maxSubscribersPerKey(), p.maxQueuedEventsPerSubscriber()
        );
    }

    @Bean
    @ConditionalOnMissingBean
    SseClient sseClient(final SubscriptionRegistry registry) {
        return new DefaultSseClient(registry);
    }
}

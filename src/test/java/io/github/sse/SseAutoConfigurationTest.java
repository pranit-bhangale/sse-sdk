package io.github.sse;

import io.github.sse.api.SseClient;
import io.github.sse.config.SseAutoConfiguration;
import io.github.sse.spi.SseMessageBus;
import io.github.sse.spi.SseSnapshotProvider;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.context.properties.bind.validation.BindValidationException;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.validation.autoconfigure.ValidationAutoConfiguration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class SseAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    ValidationAutoConfiguration.class,
                    SseAutoConfiguration.class
            ));

    @Test
    void defaultsToInMemoryBackendWithoutRedis() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(SseClient.class);
            assertThat(context).hasSingleBean(SseMessageBus.class);
            assertThat(context.getBean(SseMessageBus.class).getClass().getSimpleName())
                    .isEqualTo("InMemorySseMessageBus");
            assertThat(context).doesNotHaveBean(RedisMessageListenerContainer.class);
        });
    }

    @Test
    void activatesRedisBackendOnlyWhenExplicitlyEnabled() {
        contextRunner
                .withPropertyValues("sse.sdk.backend=redis", "sse.sdk.redis.channel=custom:sse")
                .withBean(RedisConnectionFactory.class, () -> mock(RedisConnectionFactory.class))
                .withBean("sseRedisListenerContainer", RedisMessageListenerContainer.class,
                        () -> mock(RedisMessageListenerContainer.class))
                .run(context -> {
                    assertThat(context).hasSingleBean(SseClient.class);
                    assertThat(context).hasSingleBean(SseMessageBus.class);
                    assertThat(context.getBean(SseMessageBus.class).getClass().getSimpleName())
                            .isEqualTo("RedisSseMessageBus");
                    assertThat(context).hasBean("sseRedisListenerContainer");
                });
    }

    @Test
    void failsFastWhenRedisBackendEnabledWithoutRedisConnectionFactory() {
        contextRunner
                .withPropertyValues("sse.sdk.backend=redis")
                .run(context -> assertThat(context).hasFailed());
    }

    @Test
    void allowsCustomSseMessageBusAndSnapshotProviderBeansAndLifecycleHooks() {
        final SseMessageBus customBus = mock(SseMessageBus.class);
        final SseSnapshotProvider customSnapshot = _ -> java.util.Optional.empty();

        contextRunner
                .withBean(SseMessageBus.class, () -> customBus)
                .withBean(SseSnapshotProvider.class, () -> customSnapshot)
                .run(context -> {
                    assertThat(context.getBean(SseMessageBus.class)).isSameAs(customBus);
                    assertThat(context.getBean(SseSnapshotProvider.class)).isSameAs(customSnapshot);
                    verify(customBus).subscribe(any());
                    context.close();
                    verify(customBus).close();
                });
    }

    @Test
    void rejectsInvalidDurationAndChannelProperties() {
        contextRunner
                .withPropertyValues("sse.sdk.emitter-timeout=0s")
                .run(context -> assertThat(context.getStartupFailure())
                        .hasRootCauseInstanceOf(BindValidationException.class));

        contextRunner
                .withPropertyValues("sse.sdk.heartbeat-interval=-5s")
                .run(context -> assertThat(context.getStartupFailure())
                        .hasRootCauseInstanceOf(BindValidationException.class));

        contextRunner
                .withPropertyValues("sse.sdk.redis.channel=   ")
                .run(context -> assertThat(context.getStartupFailure())
                        .hasRootCauseInstanceOf(BindValidationException.class));

        contextRunner
                .withPropertyValues("sse.sdk.max-total-subscribers=0")
                .run(context -> assertThat(context.getStartupFailure())
                        .hasRootCauseInstanceOf(BindValidationException.class));
    }

    @Test
    void reapsAbandonedUninitializedEmittersAfterEmitterTimeout() {
        contextRunner
                .withPropertyValues(
                        "sse.sdk.emitter-timeout=120ms",
                        "sse.sdk.heartbeat-interval=40ms"
                )
                .run(context -> {
                    final SseClient client = context.getBean(SseClient.class);
                    client.subscribe("abandoned-key");
                    assertThat(client.totalSubscriberCount()).isEqualTo(1);

                    Awaitility.await().atMost(Duration.ofSeconds(2))
                            .until(() -> client.totalSubscriberCount() == 0);
                });
    }
}

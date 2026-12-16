package io.github.sse;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.github.sse.api.SseClient;
import io.github.sse.config.SseAutoConfiguration;
import io.github.sse.exception.SseCapacityExceededException;
import io.github.sse.internal.logging.SseLogFields;
import io.github.sse.model.SseMessage;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.slf4j.event.KeyValuePair;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.boot.validation.autoconfigure.ValidationAutoConfiguration;

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SseStructuredLoggingTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(
                    ValidationAutoConfiguration.class,
                    SseAutoConfiguration.class
            ));

    @Test
    void emitsStructuredKeyValuePairsAcrossLifecycleAndErrorPaths() {
        final Logger sseLogger = (Logger) LoggerFactory.getLogger("io.github.sse");
        final Level previousLevel = sseLogger.getLevel();
        final ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        sseLogger.addAppender(appender);
        sseLogger.setLevel(Level.DEBUG);

        try {
            contextRunner
                    .withPropertyValues(
                            "sse.sdk.max-subscribers-per-key=1",
                            "sse.sdk.max-queued-events-per-subscriber=2"
                    )
                    .run(context -> {
                        final SseClient client = context.getBean(SseClient.class);

                        final CountDownLatch holdSnapshot = new CountDownLatch(1);
                        client.subscribe("log-key", _ -> {
                            try {
                                holdSnapshot.await(2, TimeUnit.SECONDS);
                            } catch (final InterruptedException ex) {
                                Thread.currentThread().interrupt();
                            }
                            return java.util.Optional.empty();
                        });

                        assertThatThrownBy(() -> client.subscribe("log-key"))
                                .isInstanceOf(SseCapacityExceededException.class);

                        client.publish("log-key", SseMessage.of("E1", 1));
                        client.publish("log-key", SseMessage.of("E2", 2));
                        client.publish("log-key", SseMessage.of("E3", 3)); // overflows maxQueued=2
                        holdSnapshot.countDown();
                        context.close();
                    });

            assertThat(findAction(appender, "bus_configured"))
                    .containsEntry(SseLogFields.BACKEND, "memory");
            assertThat(findAction(appender, "client_started"))
                    .containsEntry(SseLogFields.BUS_TYPE, "InMemorySseMessageBus");
            assertThat(findAction(appender, "subscriber_registered"))
                    .containsEntry(SseLogFields.KEY, "log-key");
            assertThat(findAction(appender, "capacity_rejected"))
                    .containsEntry(SseLogFields.LIMIT_SCOPE, "per_key")
                    .containsEntry(SseLogFields.KEY, "log-key");
            assertThat(findAction(appender, "slow_consumer_evicted"))
                    .containsEntry(SseLogFields.KEY, "log-key")
                    .containsEntry(SseLogFields.QUEUE_LIMIT, 2);
            assertThat(findAction(appender, "subscriber_closed"))
                    .containsEntry(SseLogFields.KEY, "log-key")
                    .containsEntry(SseLogFields.CLOSE_REASON, "SLOW_CONSUMER");
            assertThat(findAction(appender, "client_stopped"))
                    .containsKey(SseLogFields.REMAINING_SUBSCRIBERS);
        } finally {
            sseLogger.detachAppender(appender);
            sseLogger.setLevel(previousLevel);
            appender.stop();
        }
    }

    private static Map<String, Object> findAction(
            final ListAppender<ILoggingEvent> appender,
            final String action
    ) {
        return appender.list.stream()
                .map(SseStructuredLoggingTest::toKvMap)
                .filter(map -> action.equals(map.get(SseLogFields.ACTION)))
                .findFirst()
                .orElseThrow(() -> new AssertionError("Expected structured log for sse.action=" + action));
    }

    private static Map<String, Object> toKvMap(final ILoggingEvent event) {
        if (event.getKeyValuePairs() == null) {
            return Map.of();
        }
        return event.getKeyValuePairs().stream()
                .collect(Collectors.toMap(kvp -> kvp.key, kvp -> kvp.value, (a, _) -> a));
    }
}

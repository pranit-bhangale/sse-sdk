package io.github.sse.internal.bus;

import io.github.sse.model.SseEnvelope;
import io.github.sse.model.SseMessage;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.data.redis.connection.DefaultMessage;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class RedisSseMessageBusTest {

    @Test
    void roundTripsEnvelopeThroughJackson3AndCleansUpListenerIdempotently() {
        final StringRedisTemplate redisTemplate = mock(StringRedisTemplate.class);
        final RedisMessageListenerContainer container = mock(RedisMessageListenerContainer.class);
        final RedisSseMessageBus bus = RedisSseMessageBus.builder()
                .redis(redisTemplate)
                .container(container)
                .mapper(JsonMapper.builder().findAndAddModules().build())
                .channel("sse:test:events")
                .build();

        final List<SseEnvelope> received = new ArrayList<>();
        bus.subscribe(received::add);

        final ArgumentCaptor<MessageListener> listenerCaptor = ArgumentCaptor.forClass(MessageListener.class);
        verify(container).addMessageListener(listenerCaptor.capture(), eq(new ChannelTopic("sse:test:events")));
        final MessageListener listener = listenerCaptor.getValue();

        final SseEnvelope outgoing = SseEnvelope.builder()
                .key("order-42")
                .message(SseMessage.builder()
                        .id("evt-9")
                        .name("ORDER_PAID")
                        .data(Map.of("amount", 99))
                        .terminal(true)
                        .build())
                .build();
        bus.publish(outgoing);

        final ArgumentCaptor<String> jsonCaptor = ArgumentCaptor.forClass(String.class);
        verify(redisTemplate).convertAndSend(eq("sse:test:events"), jsonCaptor.capture());

        listener.onMessage(
                new DefaultMessage("sse:test:events".getBytes(StandardCharsets.UTF_8),
                        jsonCaptor.getValue().getBytes(StandardCharsets.UTF_8)),
                null
        );
        // External JSON omitting optional "terminal" / "id" should default safely to terminal=false
        listener.onMessage(
                new DefaultMessage("sse:test:events".getBytes(StandardCharsets.UTF_8),
                        "{\"key\":\"order-43\",\"message\":{\"name\":\"CREATED\",\"data\":{\"ok\":true}}}".getBytes(StandardCharsets.UTF_8)),
                null
        );
        // Malformed payload (blank event name) should be safely dropped without throwing
        listener.onMessage(
                new DefaultMessage("sse:test:events".getBytes(StandardCharsets.UTF_8),
                        "{\"key\":\"order-42\",\"message\":{\"name\":\"\",\"terminal\":false}}".getBytes(StandardCharsets.UTF_8)),
                null
        );

        assertThat(received).hasSize(2);
        final SseEnvelope decoded = received.getFirst();
        assertThat(decoded.key()).isEqualTo("order-42");
        assertThat(decoded.message().id()).isEqualTo("evt-9");
        assertThat(decoded.message().name()).isEqualTo("ORDER_PAID");
        assertThat(decoded.message().terminal()).isTrue();
        assertThat(decoded.message().data()).isInstanceOf(Map.class);
        assertThat(received.get(1).message().terminal()).isFalse();
        assertThat(received.get(1).message().id()).isNull();

        bus.close();
        bus.close();
        verify(container, times(1)).removeMessageListener(listener, new ChannelTopic("sse:test:events"));
    }
}

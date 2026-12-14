package io.github.sse.bus;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.sse.model.SseEnvelope;
import io.github.sse.model.SseMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

import java.nio.charset.StandardCharsets;
import java.util.function.Consumer;

/**
 * Multi-node bus over Redis Pub/Sub. One channel carries all keys; every node receives every
 * message and dispatches it to its own local subscribers. Pub/Sub is fire-and-forget: events
 * published while a node is disconnected from Redis are not replayed (snapshots cover state catch-up).
 */
@Slf4j
public final class RedisSseMessageBus implements SseMessageBus {

    private final StringRedisTemplate redis;
    private final RedisMessageListenerContainer container;
    private final ObjectMapper mapper;
    private final ChannelTopic topic;
    private volatile MessageListener registered;

    public RedisSseMessageBus(
            final StringRedisTemplate redis,
            final RedisMessageListenerContainer container,
            final ObjectMapper mapper,
            final String channel
    ) {
        this.redis = redis;
        this.container = container;
        this.mapper = mapper;
        this.topic = new ChannelTopic(channel);
    }

    @Override
    public void publish(final SseEnvelope envelope) {
        final SseMessage m = envelope.message();
        final ObjectNode node = mapper.createObjectNode();
        node.put("key", envelope.key());
        node.put("name", m.name());
        if (m.id() != null) node.put("id", m.id());
        node.put("terminal", m.terminal());
        node.set("data", mapper.valueToTree(m.data()));
        redis.convertAndSend(topic.getTopic(), node.toString());
    }

    @Override
    public void subscribe(final Consumer<SseEnvelope> listener) {
        close();
        registered = (Message message, byte[] _) -> {
            try {
                final JsonNode n = mapper.readTree(new String(message.getBody(), StandardCharsets.UTF_8));
                final SseMessage m = new SseMessage(
                        n.hasNonNull("id") ? n.get("id").asText() : null,
                        n.get("name").asText(),
                        n.get("data"),
                        n.path("terminal").asBoolean(false));
                listener.accept(new SseEnvelope(n.get("key").asText(), m));
            } catch (final Exception ex) {
                log.warn("Dropping malformed SSE bus message: {}", ex.getMessage());
            }
        };
        container.addMessageListener(registered, topic);
    }

    @Override
    public void close() {
        if (registered != null) {
            container.removeMessageListener(registered, topic);
            registered = null;
        }
    }
}

package io.github.sse.internal.bus;

import io.github.sse.internal.logging.SseLogFields;
import io.github.sse.model.SseEnvelope;
import io.github.sse.spi.SseMessageBus;
import lombok.Builder;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;
import tools.jackson.databind.ObjectWriter;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

/**
 * Multi-node {@link SseMessageBus} backed by Redis Pub/Sub.
 *
 * <p>A single channel carries all keys; every node receives each published envelope and fans it
 * out to its local subscribers. Pub/Sub is fire-and-forget; late subscribers rely on
 * {@code SseSnapshotProvider} for state catch-up.
 */
@Slf4j
final class RedisSseMessageBus implements SseMessageBus {

    private final StringRedisTemplate redis;
    private final RedisMessageListenerContainer container;
    private final ObjectWriter envelopeWriter;
    private final ObjectReader envelopeReader;
    private final ChannelTopic topic;
    private final AtomicReference<MessageListener> registered = new AtomicReference<>();

    @Builder
    private RedisSseMessageBus(
            final StringRedisTemplate redis,
            final RedisMessageListenerContainer container,
            final ObjectMapper mapper,
            final String channel
    ) {
        this.redis = redis;
        this.container = container;
        this.envelopeWriter = mapper.writerFor(SseEnvelope.class);
        this.envelopeReader = mapper.readerFor(SseEnvelope.class)
                .without(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES);
        this.topic = new ChannelTopic(channel);
    }

    @Override
    public void publish(final SseEnvelope envelope) {
        try {
            log.atTrace()
                    .addKeyValue(SseLogFields.ACTION, "redis_publish")
                    .addKeyValue(SseLogFields.CHANNEL, topic.getTopic())
                    .addKeyValue(SseLogFields.KEY, envelope.key())
                    .addKeyValue(SseLogFields.EVENT_NAME, envelope.message().name())
                    .addKeyValue(SseLogFields.TERMINAL, envelope.message().terminal())
                    .log("Publishing SSE envelope to Redis channel");
            redis.convertAndSend(topic.getTopic(), envelopeWriter.writeValueAsString(envelope));
        } catch (final RuntimeException ex) {
            log.atError()
                    .setCause(ex)
                    .addKeyValue(SseLogFields.ACTION, "redis_publish_failed")
                    .addKeyValue(SseLogFields.CHANNEL, topic.getTopic())
                    .addKeyValue(SseLogFields.KEY, envelope.key())
                    .addKeyValue(SseLogFields.EVENT_NAME, envelope.message().name())
                    .log("Failed to publish SSE envelope to Redis channel");
            throw ex;
        }
    }

    @Override
    public void subscribe(final Consumer<SseEnvelope> listener) {
        final MessageListener next = (message, _) -> dispatch(message, listener);
        final MessageListener previous = registered.getAndSet(next);
        if (previous != null) container.removeMessageListener(previous, topic);
        container.addMessageListener(next, topic);
        log.atInfo()
                .addKeyValue(SseLogFields.ACTION, "redis_subscribed")
                .addKeyValue(SseLogFields.CHANNEL, topic.getTopic())
                .log("Subscribed SSE bus listener to Redis channel");
    }

    @Override
    public void close() {
        final MessageListener current = registered.getAndSet(null);
        if (current != null) {
            container.removeMessageListener(current, topic);
            log.atInfo()
                    .addKeyValue(SseLogFields.ACTION, "redis_unsubscribed")
                    .addKeyValue(SseLogFields.CHANNEL, topic.getTopic())
                    .log("Unsubscribed SSE bus listener from Redis channel");
        }
    }

    private void dispatch(final Message message, final Consumer<SseEnvelope> listener) {
        try {
            final SseEnvelope envelope = envelopeReader.readValue(message.getBody());
            log.atTrace()
                    .addKeyValue(SseLogFields.ACTION, "redis_received")
                    .addKeyValue(SseLogFields.CHANNEL, topic.getTopic())
                    .addKeyValue(SseLogFields.KEY, envelope.key())
                    .addKeyValue(SseLogFields.EVENT_NAME, envelope.message().name())
                    .log("Received SSE envelope from Redis channel");
            listener.accept(envelope);
        } catch (final RuntimeException ex) {
            log.atWarn()
                    .setCause(ex)
                    .addKeyValue(SseLogFields.ACTION, "redis_message_dropped")
                    .addKeyValue(SseLogFields.CHANNEL, topic.getTopic())
                    .addKeyValue(SseLogFields.ERROR_TYPE, ex.getClass().getSimpleName())
                    .log("Dropping malformed SSE bus message from Redis");
        }
    }
}

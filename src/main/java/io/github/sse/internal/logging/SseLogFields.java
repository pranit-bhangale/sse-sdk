package io.github.sse.internal.logging;

/**
 * Standardized structured logging field keys ({@code sse.*}) used across the SDK with SLF4J 2.x
 * {@code LoggingEventBuilder#addKeyValue}.
 */
public final class SseLogFields {

    public static final String ACTION = "sse.action";
    public static final String ASYNC = "sse.async";
    public static final String BACKEND = "sse.backend";
    public static final String BUFFERED_EVENTS = "sse.buffered_events";
    public static final String BUS_TYPE = "sse.bus_type";
    public static final String CHANNEL = "sse.channel";
    public static final String CLOSE_REASON = "sse.close_reason";
    public static final String DURATION_MS = "sse.duration_ms";
    public static final String ERROR_TYPE = "sse.error_type";
    public static final String EVENT_ID = "sse.event_id";
    public static final String EVENT_NAME = "sse.event_name";
    public static final String HAS_SNAPSHOT = "sse.has_snapshot";
    public static final String HEARTBEAT_INTERVAL_MS = "sse.heartbeat_interval_ms";
    public static final String KEY = "sse.key";
    public static final String KEY_SUBSCRIBERS = "sse.key_subscribers";
    public static final String LIMIT_SCOPE = "sse.limit_scope";
    public static final String MAX_SUBSCRIBERS = "sse.max_subscribers";
    public static final String QUEUE_LIMIT = "sse.queue_limit";
    public static final String REMAINING_SUBSCRIBERS = "sse.remaining_subscribers";
    public static final String TERMINAL = "sse.terminal";
    public static final String TOTAL_SUBSCRIBERS = "sse.total_subscribers";

    private SseLogFields() {
    }
}

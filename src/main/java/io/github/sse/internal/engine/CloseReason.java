package io.github.sse.internal.engine;

/**
 * Structured close reasons recorded when an SSE subscriber terminates.
 */
enum CloseReason {
    CONTAINER_COMPLETION,
    CONTAINER_TIMEOUT,
    CONTAINER_ERROR,
    TERMINAL_EVENT,
    SLOW_CONSUMER,
    DELIVERY_ERROR,
    EXPIRED,
    PIPELINE_ERROR,
    SHUTDOWN
}

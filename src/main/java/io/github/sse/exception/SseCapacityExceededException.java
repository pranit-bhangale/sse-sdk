package io.github.sse.exception;

import io.github.sse.api.SseClient;

/** Thrown by {@link SseClient#subscribe} when the per-key subscriber limit is reached. */
public class SseCapacityExceededException extends RuntimeException {

    private final String key;

    public SseCapacityExceededException(final String key, final int max) {
        super("Maximum concurrent SSE subscribers (" + max + ") reached for subscription key: " + key);
        this.key = key;
    }

    public String key() {
        return key;
    }
}

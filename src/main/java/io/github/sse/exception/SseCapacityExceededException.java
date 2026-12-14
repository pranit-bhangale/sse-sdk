package io.github.sse.exception;

import io.github.sse.api.SseClient;

/**
 * Thrown by {@link SseClient#subscribe} or {@link SseClient#subscribeAsync} when the configured
 * maximum number of concurrent local subscribers for a key is reached.
 */
public class SseCapacityExceededException extends RuntimeException {

    private final String key;
    private final int maxSubscribers;

    /**
     * Creates a capacity-exceeded exception for the given subscription key and limit.
     *
     * @param key            subscription key that reached capacity
     * @param maxSubscribers configured subscriber limit
     */
    public SseCapacityExceededException(final String key, final int maxSubscribers) {
        this(key, maxSubscribers,
                "Maximum concurrent SSE subscribers (" + maxSubscribers + ") reached for subscription key: " + key);
    }

    private SseCapacityExceededException(final String key, final int maxSubscribers, final String message) {
        super(message);
        this.key = key;
        this.maxSubscribers = maxSubscribers;
    }

    /**
     * Creates a capacity-exceeded exception when the global local subscriber cap is reached.
     *
     * @param key                 requested subscription key
     * @param maxTotalSubscribers configured global subscriber limit
     * @return exception describing global capacity exhaustion
     */
    public static SseCapacityExceededException globalLimit(final String key, final int maxTotalSubscribers) {
        return new SseCapacityExceededException(
                key,
                maxTotalSubscribers,
                "Maximum total concurrent SSE subscribers (" + maxTotalSubscribers + ") reached while subscribing to key: " + key
        );
    }

    /**
     * Returns the subscription key that exceeded capacity.
     *
     * @return subscription key
     */
    public String key() {
        return key;
    }

    /**
     * Returns the configured per-key subscriber limit.
     *
     * @return maximum subscribers allowed per key
     */
    public int maxSubscribers() {
        return maxSubscribers;
    }
}

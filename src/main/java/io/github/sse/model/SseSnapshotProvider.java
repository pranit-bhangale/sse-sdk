package io.github.sse.model;

import java.util.Optional;

/**
 * Supplies the "current state" event sent right after a client subscribes, so late subscribers
 * do not miss state reached before they connected. Called on the subscribing thread, outside any lock.
 * Live events published concurrently are queued behind the snapshot, never lost or reordered before it.
 */
@FunctionalInterface
public interface SseSnapshotProvider {

    SseSnapshotProvider NONE = _ -> Optional.empty();

    Optional<SseMessage> snapshot(String key);
}

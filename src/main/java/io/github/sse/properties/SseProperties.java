package io.github.sse.properties;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;

@Validated
@ConfigurationProperties("sse.sdk")
public record SseProperties(

        @NotNull @DefaultValue("MEMORY") Backend backend,

        @NotNull @DefaultValue("10m") Duration emitterTimeout,

        @NotNull @DefaultValue("25s") Duration heartbeatInterval,

        @Positive @DefaultValue("100") int maxSubscribersPerKey,

        @Positive @DefaultValue("256") int maxQueuedEventsPerSubscriber,

        @NotNull @DefaultValue Redis redis
) {

    public enum Backend {
        MEMORY,
        REDIS
    }

    public record Redis(
            @NotBlank @DefaultValue("sse:sdk:events") String channel
    ) {
    }
}

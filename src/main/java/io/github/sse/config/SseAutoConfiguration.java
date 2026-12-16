package io.github.sse.config;

import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Import;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/**
 * Spring Boot auto-configuration entry point for the SSE SDK.
 *
 * <p>Activates {@link SseProperties}, selects the {@link SseBusConfiguration} transport strategy,
 * and registers the {@link io.github.sse.api.SseClient} facade via {@link SseServiceConfiguration}.
 */
@AutoConfiguration
@ConditionalOnClass(SseEmitter.class)
@EnableConfigurationProperties(SseProperties.class)
@Import({SseBusConfiguration.class, SseServiceConfiguration.class})
public class SseAutoConfiguration {
}

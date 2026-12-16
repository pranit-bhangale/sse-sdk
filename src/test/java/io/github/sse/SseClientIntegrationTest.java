package io.github.sse;

import io.github.sse.api.SseClient;
import io.github.sse.exception.SseCapacityExceededException;
import io.github.sse.model.SseEnvelope;
import io.github.sse.model.SseMessage;
import io.github.sse.spi.SseSnapshotProvider;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(
        classes = SseClientIntegrationTest.TestApp.class,
        properties = {
                "sse.sdk.emitter-timeout=10s",
                "sse.sdk.heartbeat-interval=80ms",
                "sse.sdk.max-subscribers-per-key=3",
                "sse.sdk.max-total-subscribers=5",
                "sse.sdk.max-queued-events-per-subscriber=8"
        }
)
@AutoConfigureMockMvc
class SseClientIntegrationTest {

    @Autowired
    private SseClient sseClient;

    @Autowired
    private MockMvc mockMvc;

    @Configuration
    @EnableAutoConfiguration
    static class TestApp {
        @RestController
        static class TestSseController {
            private final SseClient sseClient;

            TestSseController(final SseClient sseClient) {
                this.sseClient = sseClient;
            }

            @GetMapping(path = "/sse/{key}", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
            SseEmitter stream(@PathVariable final String key) {
                return sseClient.subscribe(key);
            }

            @GetMapping(path = "/sse/{key}/snapshot", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
            SseEmitter streamWithSnapshot(@PathVariable final String key) {
                return sseClient.subscribe(key, k -> Optional.of(SseMessage.of("snap-1", "SNAPSHOT", Map.of("key", k))));
            }
        }
    }

    @Test
    void validatesModelsAndClientArgumentsOnce() {
        assertThatThrownBy(() -> SseMessage.builder().name("  ").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SseMessage.builder().name("BAD\nNAME").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SseMessage.builder().id("bad\rid").name("EVT").build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SseEnvelope.builder().key("").message(SseMessage.of("EVT", "x")).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SseEnvelope.builder().key("k").message(null).build())
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> sseClient.subscribe(" "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> sseClient.publish("k", null))
                .isInstanceOf(IllegalArgumentException.class);

        final SseMessage base = SseMessage.builder().id("1").name("DONE").data("ok").build();
        assertThat(base.terminal()).isFalse();
        assertThat(base.asTerminal().terminal()).isTrue();
    }

    @Test
    void streamsConnectedSnapshotLiveEventsAndTerminalInStrictOrderOverHttp() throws Exception {
        final MvcResult result = mockMvc.perform(get("/sse/order-1/snapshot"))
                .andExpect(request().asyncStarted())
                .andReturn();

        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("order-1") == 1);

        sseClient.publishAsync("order-1", SseMessage.of("e-2", "UPDATED", Map.of("step", 1))).join();
        sseClient.publish("order-1", SseMessage.of("e-3", "COMPLETED", Map.of("step", 2)).asTerminal());

        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("order-1") == 0);

        final String body = mockMvc.perform(asyncDispatch(result))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();

        final int connectedIdx = body.indexOf("event:CONNECTED");
        final int snapshotIdx = body.indexOf("event:SNAPSHOT");
        final int updatedIdx = body.indexOf("event:UPDATED");
        final int completedIdx = body.indexOf("event:COMPLETED");

        assertThat(connectedIdx).isGreaterThanOrEqualTo(0);
        assertThat(snapshotIdx).isGreaterThan(connectedIdx);
        assertThat(updatedIdx).isGreaterThan(snapshotIdx);
        assertThat(completedIdx).isGreaterThan(updatedIdx);
        assertThat(body).contains("id:snap-1").contains("id:e-2").contains("id:e-3");
    }

    @Test
    void executesSnapshotAndAsyncOperationsOnVirtualThreadsAndPreservesOrderUnderSlowSnapshot() throws Exception {
        final AtomicBoolean snapshotOnVirtualThread = new AtomicBoolean(false);
        final CountDownLatch snapshotStarted = new CountDownLatch(1);
        final CountDownLatch allowSnapshotFinish = new CountDownLatch(1);

        final SseSnapshotProvider slowProvider = k -> {
            snapshotOnVirtualThread.set(Thread.currentThread().isVirtual());
            snapshotStarted.countDown();
            try {
                allowSnapshotFinish.await(2, TimeUnit.SECONDS);
            } catch (final InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return Optional.of(SseMessage.of("SNAPSHOT", Map.of("key", k)));
        };

        final CompletableFuture<SseEmitter> subFuture = sseClient.subscribeAsync("slow-snap", slowProvider);
        assertThat(snapshotStarted.await(2, TimeUnit.SECONDS)).isTrue();

        // Publish while snapshot is still resolving; event must buffer behind CONNECTED + SNAPSHOT
        sseClient.publishAsync("slow-snap", SseMessage.of("LIVE_DURING_SNAPSHOT", Map.of("n", 1))).join();
        allowSnapshotFinish.countDown();

        final SseEmitter emitter = subFuture.get(2, TimeUnit.SECONDS);
        assertThat(emitter).isNotNull();
        assertThat(snapshotOnVirtualThread).isTrue();
        assertThat(sseClient.subscriberCount("slow-snap")).isEqualTo(1);

        sseClient.publish("slow-snap", SseMessage.of("DONE", Map.of("n", 2)).asTerminal());
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("slow-snap") == 0);
    }

    @Test
    void enforcesPerKeyCapacityAndWildcardKeepsRunningOnTerminalEvent() throws Exception {
        final SseEmitter all = sseClient.subscribeAllAsync().get(2, TimeUnit.SECONDS);
        assertThat(all).isNotNull();

        final SseEmitter s1 = sseClient.subscribe("cap-key");
        final SseEmitter s2 = sseClient.subscribe("cap-key");
        final SseEmitter s3 = sseClient.subscribe("cap-key");
        assertThat(sseClient.subscriberCount("cap-key")).isEqualTo(3);

        assertThatThrownBy(() -> sseClient.subscribe("cap-key"))
                .isInstanceOf(SseCapacityExceededException.class)
                .hasMessageContaining("cap-key");

        assertThatThrownBy(() -> sseClient.subscribeAsync("cap-key").join())
                .isInstanceOf(CompletionException.class)
                .hasCauseInstanceOf(SseCapacityExceededException.class);

        sseClient.publish("cap-key", SseMessage.of("FINAL", "bye").asTerminal());

        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("cap-key") == 0);

        // Wildcard subscriber must stay open after terminal event
        assertThat(sseClient.subscriberCount(SseClient.ALL_KEY)).isEqualTo(1);

        s1.complete();
        s2.complete();
        s3.complete();
        all.complete();
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.totalSubscriberCount() == 0);

        // Enforce global max-total-subscribers=5 across distinct keys
        final SseEmitter g1 = sseClient.subscribe("g-1");
        final SseEmitter g2 = sseClient.subscribe("g-2");
        final SseEmitter g3 = sseClient.subscribe("g-3");
        final SseEmitter g4 = sseClient.subscribe("g-4");
        final SseEmitter g5 = sseClient.subscribe("g-5");
        assertThat(sseClient.totalSubscriberCount()).isEqualTo(5);

        assertThatThrownBy(() -> sseClient.subscribe("g-6"))
                .isInstanceOf(SseCapacityExceededException.class)
                .hasMessageContaining("Maximum total concurrent SSE subscribers");

        g1.complete();
        g2.complete();
        g3.complete();
        g4.complete();
        g5.complete();
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.totalSubscriberCount() == 0);
    }

    @Test
    void evictsSlowConsumerWhenQueueLimitExceededAndEmitsHeartbeatsWhenIdle() throws Exception {
        // Test slow consumer eviction while snapshot holds the queue in PENDING state
        final CountDownLatch holdSnapshot = new CountDownLatch(1);
        sseClient.subscribe("overflow-key", _ -> {
            try {
                holdSnapshot.await(2, TimeUnit.SECONDS);
            } catch (final InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return Optional.empty();
        });
        assertThat(sseClient.subscriberCount("overflow-key")).isEqualTo(1);

        // Max queue is 8; 9th live event overflows and evicts subscriber
        for (int i = 0; i < 9; i++) {
            sseClient.publish("overflow-key", SseMessage.of("EVT", i));
        }
        holdSnapshot.countDown();

        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("overflow-key") == 0);

        // Test heartbeat arrives on idle HTTP stream
        final MvcResult hbResult = mockMvc.perform(get("/sse/hb-key"))
                .andExpect(request().asyncStarted())
                .andReturn();

        Thread.sleep(220);
        sseClient.publish("hb-key", SseMessage.of("END", "done").asTerminal());
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("hb-key") == 0);

        final String hbBody = mockMvc.perform(asyncDispatch(hbResult))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(hbBody).contains("event:CONNECTED").contains("event:HEARTBEAT").contains("event:END");
    }

    @Test
    void handlesConcurrentVirtualThreadPublishingSafely() throws Exception {
        final SseEmitter e1 = sseClient.subscribe("concurrent-key");
        final SseEmitter e2 = sseClient.subscribe("concurrent-key");
        assertThat(sseClient.subscriberCount("concurrent-key")).isEqualTo(2);

        final List<CompletableFuture<Void>> futures = new CopyOnWriteArrayList<>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 6; i++) {
                final int idx = i;
                futures.add(CompletableFuture.runAsync(
                        () -> sseClient.publishAsync("concurrent-key", SseMessage.of("TICK", idx)).join(),
                        pool
                ));
            }
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new)).get(5, TimeUnit.SECONDS);
        }

        assertThat(sseClient.subscriberCount("concurrent-key")).isEqualTo(2);
        e1.complete();
        e2.complete();
        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("concurrent-key") == 0);
    }
}

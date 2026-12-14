package io.github.sse.example;

import io.github.sse.api.SseClient;
import io.github.sse.example.model.StreamItem;
import io.github.sse.example.repository.StreamItemRepository;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@SpringBootTest(properties = {
        "sse.sdk.backend=memory",
        "sse.example.continuous-interval-ms=60000",
        "sse.example.seed-on-startup=false",
        "spring.autoconfigure.exclude="
                + "org.springframework.boot.mongodb.autoconfigure.MongoAutoConfiguration,"
                + "org.springframework.boot.data.mongodb.autoconfigure.DataMongoAutoConfiguration,"
                + "org.springframework.boot.data.mongodb.autoconfigure.DataMongoRepositoriesAutoConfiguration"
})
@AutoConfigureMockMvc
class SseExampleControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @Autowired
    private SseClient sseClient;

    @MockitoBean
    private StreamItemRepository repository;

    private final List<StreamItem> store = new CopyOnWriteArrayList<>();

    @BeforeEach
    void setupStore() {
        store.clear();
        when(repository.save(any(StreamItem.class))).thenAnswer(inv -> {
            final StreamItem item = inv.getArgument(0);
            store.add(item);
            return item;
        });
        when(repository.findTopByStreamKeyOrderBySequenceDesc(anyString())).thenAnswer(inv -> {
            final String key = inv.getArgument(0);
            return store.stream()
                    .filter(i -> key.equals(i.streamKey()))
                    .max(Comparator.comparingLong(StreamItem::sequence));
        });
        when(repository.findTop25ByOrderByUpdatedAtDesc()).thenAnswer(_ ->
                store.stream()
                        .sorted(Comparator.comparing(StreamItem::updatedAt).reversed())
                        .limit(25)
                        .toList()
        );
    }

    @Test
    void servesStaticDashboardPage() throws Exception {
        mockMvc.perform(get("/index.html"))
                .andExpect(status().isOk())
                .andExpect(content().string(org.hamcrest.Matchers.containsString("SSE SDK Live Console")));
    }

    @Test
    void persistsCollectionAndStreamsSnapshotSyncAndAsyncEvents() throws Exception {
        // Seed initial state in collection before subscribing
        mockMvc.perform(post("/api/sse/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"key":"order-99","eventName":"ORDER_CREATED","status":"NEW","payload":{"total":42},"terminal":false}
                                """))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.sequence").value(1));

        final MvcResult subResult = mockMvc.perform(get("/api/sse/subscribe-async/order-99"))
                .andExpect(request().asyncStarted())
                .andReturn();

        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("order-99") == 1);

        // Publish async terminal update
        final MvcResult pubAsync = mockMvc.perform(post("/api/sse/publish-async")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"key":"order-99","eventName":"ORDER_COMPLETED","status":"DONE","payload":{"total":42},"terminal":true}
                                """))
                .andExpect(request().asyncStarted())
                .andReturn();
        mockMvc.perform(asyncDispatch(pubAsync))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.sequence").value(2));

        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("order-99") == 0);

        final String sseBody = mockMvc.perform(asyncDispatch(subResult))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();

        assertThat(sseBody)
                .contains("event:CONNECTED")
                .contains("event:SNAPSHOT")
                .contains("event:ORDER_COMPLETED");

        mockMvc.perform(get("/api/collection"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.length()").value(2));

        mockMvc.perform(get("/api/sse/stats").param("key", "order-99"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.totalSubscribers").value(0));
    }

    @Test
    void togglesContinuousMode() throws Exception {
        mockMvc.perform(post("/api/continuous").param("enabled", "false").param("key", "metrics-1"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.enabled").value(false))
                .andExpect(jsonPath("$.targetKey").value("metrics-1"));
    }

    @Test
    void supportsCustomSnapshotProviderAndWildcardAsyncStreams() throws Exception {
        final MvcResult customSub = mockMvc.perform(get("/api/sse/subscribe/custom-1/custom-snapshot"))
                .andExpect(request().asyncStarted())
                .andReturn();
        final MvcResult allSub = mockMvc.perform(get("/api/sse/subscribe-all-async"))
                .andExpect(request().asyncStarted())
                .andReturn();

        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("custom-1") == 1
                        && sseClient.subscriberCount(SseClient.ALL_KEY) == 1);

        mockMvc.perform(post("/api/sse/publish")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"key":"custom-1","eventName":"DONE","status":"FINISHED","payload":{"ok":true},"terminal":true}
                                """))
                .andExpect(status().isOk());

        Awaitility.await().atMost(Duration.ofSeconds(2))
                .until(() -> sseClient.subscriberCount("custom-1") == 0);

        final String customBody = mockMvc.perform(asyncDispatch(customSub))
                .andExpect(status().isOk())
                .andReturn()
                .getResponse()
                .getContentAsString();
        assertThat(customBody).contains("event:CONNECTED").contains("event:CUSTOM_SNAPSHOT").contains("event:DONE");
        assertThat(allSub.getRequest().isAsyncStarted()).isTrue();
    }
}

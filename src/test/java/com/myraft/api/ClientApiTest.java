package com.myraft.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.myraft.api.forwarding.LeaderRequestForwarder;
import com.myraft.api.forwarding.LeaderUnavailableException;
import com.myraft.config.ClusterProperties;
import com.myraft.config.RaftProperties;
import com.myraft.raft.RaftNode;
import com.myraft.raft.fsm.kv.KvCommandsModule;
import com.myraft.raft.fsm.kv.KvStateMachine;
import com.myraft.raft.model.NodeRole;
import com.myraft.raft.model.RaftState;
import com.myraft.raft.rpc.RaftRpcClient;
import com.myraft.raft.rpc.RaftRpcService;
import com.myraft.raft.rpc.dto.AppendEntriesRequest;
import com.myraft.raft.rpc.dto.AppendEntriesResponse;
import com.myraft.raft.rpc.dto.RequestVoteRequest;
import com.myraft.raft.rpc.dto.RequestVoteResponse;
import com.myraft.raft.storage.InMemoryRaftStorage;
import com.myraft.raft.storage.RaftStorage;
import com.myraft.raft.timer.ElectionTimer;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.StringHttpMessageConverter;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.client.RestTemplate;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Тесты клиентского API: запись/чтение KV, пользовательский лог, FastAPI-валидация,
 * forward на лидера и ограничение цепочки пересылок.
 */
class ClientApiTest {

    @Test
    void writeReadAndLogUseClientContract() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();
            MockMvc mvc = node.mvc();

            mvc.perform(postQuery("{\"key\":\"k\",\"value\":\"v\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.leader_log_index").isNumber());

            mvc.perform(get("/query").param("key", "k"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.key").value("k"))
                    .andExpect(jsonPath("$.value").value("v"));

            mvc.perform(postQuery("{\"key\":\"obj\",\"value\":{\"n\":1}}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.leader_log_index").isNumber());

            mvc.perform(get("/query").param("key", "missing"))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.error").value("not_found"))
                    .andExpect(jsonPath("$.leaderId").doesNotExist());

            mvc.perform(get("/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(2)))
                    .andExpect(jsonPath("$[0].key").value("k"))
                    .andExpect(jsonPath("$[0].value").value("v"))
                    .andExpect(jsonPath("$[0].index").doesNotExist())
                    .andExpect(jsonPath("$[1].key").value("obj"))
                    .andExpect(jsonPath("$[1].value.n").value(1));
        }
    }

    @Test
    void clientLogShowsAllPosts() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();
            MockMvc mvc = node.mvc();

            mvc.perform(postQuery("{\"key\":\"a\",\"value\":1}")).andExpect(status().isOk());
            mvc.perform(postQuery("{\"key\":\"b\",\"value\":2}")).andExpect(status().isOk());
            mvc.perform(postQuery("{\"key\":\"a\",\"value\":3}")).andExpect(status().isOk());

            mvc.perform(get("/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(3)))
                    .andExpect(jsonPath("$[0].key").value("a"))
                    .andExpect(jsonPath("$[0].value").value(1))
                    .andExpect(jsonPath("$[1].key").value("b"))
                    .andExpect(jsonPath("$[1].value").value(2))
                    .andExpect(jsonPath("$[2].key").value("a"))
                    .andExpect(jsonPath("$[2].value").value(3));
        }
    }

    @Test
    void followerGetIsNotReadyUntilCaughtUpToLeaderCommit() throws Exception {
        try (Cluster cluster = new Cluster(3)) {
            Node leader = cluster.node("node-1");
            Node follower = cluster.node("node-2");

            // Изолируем follower до выборов: он не получит RequestVote/AppendEntries.
            cluster.disconnect("node-2");

            leader.fireElection();
            await(() -> leader.state.getRole() == NodeRole.LEADER, "leader elected");

            // POST ждёт commit+apply; репликация к node-3 нужна, чтобы лидер получил большинство.
            CompletableFuture<MvcResult> post = CompletableFuture.supplyAsync(
                    () -> {
                        try {
                            return leader.mvc().perform(postQuery("{\"key\":\"k\",\"value\":\"v\"}")).andReturn();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    });
            await(() -> leader.state.lastLogIndex() >= 2, "leader appended NoOp + user entry");
            leader.replicate(); // реплицируем на node-3, node-2 всё ещё offline
            MvcResult postResult = post.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(200, postResult.getResponse().getStatus(), postResult.getResponse().getContentAsString());

            // node-2 не получал AppendEntries => knownLeaderCommit неизвестен.
            cluster.connect("node-2");
            MvcResult getResult = follower.mvc().perform(get("/query").param("key", "k")).andReturn();
            assertApiError(getResult, 503, "leader_unknown", null);

            MvcResult logResult = follower.mvc().perform(get("/log")).andReturn();
            assertApiError(logResult, 503, "leader_unknown", null);

            // После репликации follower догоняет leaderCommit и становится ready.
            leader.replicate();
            leader.replicate();
            await(() -> follower.state.getLastApplied() >= leader.state.getCommitIndex(),
                    "follower caught up and applied");

            follower.mvc().perform(get("/query").param("key", "k"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.key").value("k"))
                    .andExpect(jsonPath("$.value").value("v"));

            follower.mvc().perform(get("/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(1)))
                    .andExpect(jsonPath("$[0].key").value("k"));
        }
    }

    @Test
    void followerReadWaitsForCatchUpThenReturnsResult() throws Exception {
        try (Cluster cluster = new Cluster(3)) {
            Node leader = cluster.node("node-1");
            Node follower = cluster.node("node-2");

            cluster.disconnect("node-2");
            leader.fireElection();
            await(() -> leader.state.getRole() == NodeRole.LEADER, "leader elected");

            CompletableFuture<MvcResult> post = CompletableFuture.supplyAsync(() -> {
                try {
                    return leader.mvc().perform(postQuery("{\"key\":\"late\",\"value\":1}")).andReturn();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            await(() -> leader.state.lastLogIndex() >= 2, "leader appended NoOp + user entry");
            leader.replicate(); // commit on leader + node-3
            MvcResult postResult = post.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(200, postResult.getResponse().getStatus(), postResult.getResponse().getContentAsString());

            cluster.connect("node-2");

            CompletableFuture<MvcResult> get = CompletableFuture.supplyAsync(() -> {
                try {
                    return follower.mvc().perform(get("/query").param("key", "late")).andReturn();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });

            // Дать запросу попасть в ожидание readiness.
            sleep(100);
            assertTrue(!get.isDone(), "GET should wait while follower is not caught up");

            leader.replicate(); // доставляет AppendEntries + leaderCommit
            leader.replicate();

            MvcResult getResult = get.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertEquals(200, getResult.getResponse().getStatus(), getResult.getResponse().getContentAsString());
            assertTrue(getResult.getResponse().getContentAsString().contains("\"key\":\"late\""));
        }
    }

    @Test
    void allJsonValueTypesRoundTripAndJsonNullStaysNull() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();
            MockMvc mvc = node.mvc();

            mvc.perform(postQuery("{\"key\":\"string\",\"value\":\"v\"}")).andExpect(status().isOk());
            mvc.perform(postQuery("{\"key\":\"number\",\"value\":42}")).andExpect(status().isOk());
            mvc.perform(postQuery("{\"key\":\"flag\",\"value\":true}")).andExpect(status().isOk());
            mvc.perform(postQuery("{\"key\":\"array\",\"value\":[1,\"x\"]}")).andExpect(status().isOk());
            mvc.perform(postQuery("{\"key\":\"object\",\"value\":{\"n\":{\"m\":2}}}"))
                    .andExpect(status().isOk());
            mvc.perform(postQuery("{\"key\":\"nil\",\"value\":null}")).andExpect(status().isOk());

            mvc.perform(get("/query").param("key", "number"))
                    .andExpect(jsonPath("$.value").value(42));
            mvc.perform(get("/query").param("key", "flag"))
                    .andExpect(jsonPath("$.value").value(true));
            mvc.perform(get("/query").param("key", "array"))
                    .andExpect(jsonPath("$.value[0]").value(1))
                    .andExpect(jsonPath("$.value[1]").value("x"));
            mvc.perform(get("/query").param("key", "object"))
                    .andExpect(jsonPath("$.value.n.m").value(2));
            mvc.perform(get("/query").param("key", "nil"))
                    .andExpect(jsonPath("$.value").value(nullValue()));

            mvc.perform(get("/log"))
                    .andExpect(jsonPath("$", hasSize(6)))
                    .andExpect(jsonPath("$[0].value").value("v"))
                    .andExpect(jsonPath("$[1].value").value(42))
                    .andExpect(jsonPath("$[2].value").value(true))
                    .andExpect(jsonPath("$[5].value").value(nullValue()));
        }
    }

    @Test
    void validationErrorsUseFastApiShape() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();
            MockMvc mvc = node.mvc();

            MvcResult missingBody = mvc.perform(post("/query").contentType(APPLICATION_JSON))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.detail").isArray())
                    .andReturn();
            assertEquals("body", firstLoc(missingBody), missingBody.getResponse().getContentAsString());

            mvc.perform(postQuery("{\"value\":1}"))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.detail[0].loc[0]").value("body"))
                    .andExpect(jsonPath("$.detail[0].loc[1]").value("key"))
                    .andExpect(jsonPath("$.detail[0].type").value("missing"))
                    .andExpect(jsonPath("$.detail[0].msg").value("Field required"));

            mvc.perform(postQuery("{\"key\":1,\"value\":1}"))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.detail[0].loc[1]").value("key"))
                    .andExpect(jsonPath("$.detail[0].type").value("string_type"));

            mvc.perform(postQuery("{\"key\":\" \",\"value\":1}"))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.detail[0].type").value("string_too_short"))
                    .andExpect(jsonPath("$.detail[0].ctx.min_length").value(1));

            mvc.perform(postQuery("{\"key\":\"k\"}"))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.detail[0].loc[1]").value("value"))
                    .andExpect(jsonPath("$.detail[0].type").value("missing"));

            mvc.perform(post("/query").contentType(APPLICATION_JSON).content("{\"key\":"))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.detail[0].loc[0]").value("body"))
                    .andExpect(jsonPath("$.detail[0].type").value("json_invalid"));

            mvc.perform(get("/query"))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.detail[0].loc[0]").value("query"))
                    .andExpect(jsonPath("$.detail[0].loc[1]").value("key"))
                    .andExpect(jsonPath("$.detail[0].type").value("missing"));

            mvc.perform(get("/query").param("key", " "))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.detail[0].type").value("string_too_short"))
                    .andExpect(jsonPath("$.detail[0].ctx.min_length").value(1));

            mvc.perform(get("/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(0)));
        }
    }

    @Test
    void followerRedirectsWriteToLeaderWith307() throws Exception {
        try (Cluster cluster = new Cluster(2)) {
            Node leader = cluster.node("node-1");
            Node follower = cluster.node("node-2");
            leader.fireElection();
            leader.replicate();
            awaitLeaderId(follower, "node-1", "follower must learn the current leader");

            long before = follower.state.lastLogIndex();
            when(follower.forwarder.leaderUri(anyString(), any()))
                    .thenReturn(URI.create("http://localhost:18080/query"));

            follower.mvc().perform(postQuery("{\"key\":\"redirected\",\"value\":\"v\"}"))
                    .andExpect(status().isTemporaryRedirect())
                    .andExpect(org.springframework.test.web.servlet.result.MockMvcResultMatchers
                            .header().string("Location", "http://localhost:18080/query"))
                    .andExpect(content().string(""));

            verify(follower.forwarder).leaderUri(eq("/query"), isNull());
            verify(follower.forwarder, never()).forward(any(), anyString(), any(), any(), anyInt());
            assertEquals(before, follower.state.lastLogIndex(),
                    "follower must not append a redirected write locally");
        }
    }

    @Test
    void unknownLeaderRedirectMapsTo503() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            when(node.forwarder.leaderUri(anyString(), any()))
                    .thenThrow(new LeaderUnavailableException("leader is unknown", null));

            node.mvc().perform(postQuery("{\"key\":\"k\",\"value\":1}"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.error").value("leader_unknown"));

            verify(node.forwarder).leaderUri(anyString(), any());
            verify(node.forwarder, never()).forward(any(), anyString(), any(), any(), anyInt());
        }
    }

    @Test
    void applyTimeoutReturns503AndUnappliedEntryIsNotInClientLog() throws Exception {
        try (Cluster cluster = new Cluster(3, 100)) {
            Node leader = cluster.node("node-1");
            Node follower = cluster.node("node-2");
            leader.fireElection();
            for (int i = 0; i < 8 && (leader.state.getCommitIndex() < 1
                    || follower.state.getCommitIndex() < 1); i++) {
                leader.replicate();
                sleep(5);
            }
            awaitCommit(leader, 1, "NoOp must be committed on the leader");
            awaitCommit(follower, 1, "NoOp must be committed on the follower");

            cluster.stop("node-2");
            cluster.stop("node-3");

            MvcResult result = leader.mvc().perform(postQuery("{\"key\":\"pending\",\"value\":\"v\"}"))
                    .andReturn();
            assertApiError(result, 503, "apply_timeout", null);

            assertEquals(1, leader.state.getCommitIndex(), "entry must stay uncommitted without quorum");
            leader.mvc().perform(get("/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(0)));
        }
    }

    @Test
    void casCompareAndSwapWorksAndReturnsSpecErrors() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();
            MockMvc mvc = node.mvc();

            mvc.perform(postQuery("{\"key\":\"k\",\"value\":1}")).andExpect(status().isOk());

            mvc.perform(postCas("{\"key\":\"k\",\"expected\":1,\"new\":2}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.leader_log_index").isNumber());
            mvc.perform(get("/query").param("key", "k"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.value").value(2));

            mvc.perform(postCas("{\"key\":\"k\",\"expected\":1,\"new\":3}"))
                    .andExpect(status().isPreconditionFailed())
                    .andExpect(jsonPath("$.error").value("compare_failed"));

            mvc.perform(postCas("{\"key\":\"missing\",\"expected\":1,\"new\":3}"))
                    .andExpect(status().isNotFound())
                    .andExpect(jsonPath("$.error").value("not_found"));

            mvc.perform(postCas("{\"key\":\"k\",\"expected\":2}"))
                    .andExpect(status().isUnprocessableEntity())
                    .andExpect(jsonPath("$.detail[0].loc[1]").value("new"));

            mvc.perform(postQuery("{\"key\":\"nil\",\"value\":null}")).andExpect(status().isOk());
            mvc.perform(postCas("{\"key\":\"nil\",\"expected\":null,\"new\":\"x\"}"))
                    .andExpect(status().isOk());
            mvc.perform(get("/query").param("key", "nil"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.value").value("x"));
        }
    }

    @Test
    void lockAndReleaseFollowLeaseSemantics() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();
            MockMvc mvc = node.mvc();

            mvc.perform(post("/lock").contentType(APPLICATION_JSON)
                            .content("{\"key\":\"res\",\"owner_id\":\"o1\",\"ttl\":30}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.leader_log_index").isNumber());

            mvc.perform(post("/lock").contentType(APPLICATION_JSON)
                            .content("{\"key\":\"res\",\"owner_id\":\"o1\",\"ttl\":30}"))
                    .andExpect(status().isOk());

            mvc.perform(post("/lock").contentType(APPLICATION_JSON)
                            .content("{\"key\":\"res\",\"owner_id\":\"o2\",\"ttl\":30}"))
                    .andExpect(status().isPreconditionFailed())
                    .andExpect(jsonPath("$.error").value("lease_held"));

            mvc.perform(post("/release").contentType(APPLICATION_JSON)
                            .content("{\"key\":\"res\",\"owner_id\":\"o2\"}"))
                    .andExpect(status().isPreconditionFailed())
                    .andExpect(jsonPath("$.error").value("lease_changed"));

            mvc.perform(post("/release").contentType(APPLICATION_JSON)
                            .content("{\"key\":\"res\",\"owner_id\":\"o1\"}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.leader_log_index").isNumber());

            mvc.perform(post("/release").contentType(APPLICATION_JSON)
                            .content("{\"key\":\"res\",\"owner_id\":\"o1\"}"))
                    .andExpect(status().isPreconditionFailed())
                    .andExpect(jsonPath("$.error").value("owner_retired"));
        }
    }

    private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder postQuery(
            String json) {
        return post("/query").contentType(APPLICATION_JSON).content(json);
    }

    private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder postCas(
            String json) {
        return post("/cas").contentType(APPLICATION_JSON).content(json);
    }

    private static String firstLoc(MvcResult result) throws Exception {
        JsonNode body = new ObjectMapper().readTree(result.getResponse().getContentAsString());
        return body.path("detail").path(0).path("loc").path(0).asText();
    }

    private static void assertApiError(MvcResult result, int expectedStatus, String errorContains,
                                       String leaderId) throws Exception {
        MockHttpServletResponse response = result.getResponse();
        assertEquals(expectedStatus, response.getStatus(), response.getContentAsString());
        JsonNode body = new ObjectMapper().readTree(response.getContentAsString());
        assertTrue(body.path("error").asText().contains(errorContains), body.toString());
        if (leaderId == null) {
            assertTrue(body.path("leaderId").isMissingNode() || body.path("leaderId").isNull(), body.toString());
        } else {
            assertEquals(leaderId, body.path("leaderId").asText(), body.toString());
        }
    }

    private static void awaitCommit(Node node, long index, String message) {
        await(() -> node.state.getCommitIndex() >= index, message);
    }

    private static void awaitLeaderId(Node node, String leaderId, String message) {
        await(() -> leaderId.equals(node.state.getLeaderId()), message);
    }

    private static void await(java.util.function.BooleanSupplier condition, String message) {
        long deadline = System.currentTimeMillis() + 2000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() >= deadline) {
                throw new AssertionError(message);
            }
            sleep(5);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    /** Узлы кластера; сеть — прямые вызовы RPC, forward — Mockito-заглушка. */
    private static final class Cluster implements AutoCloseable {
        private final Map<String, Node> nodes = new ConcurrentHashMap<>();
        private final Map<String, RaftStorage> storages = new LinkedHashMap<>();
        private final Set<String> offline = ConcurrentHashMap.newKeySet();
        private final List<Node> stopped = new ArrayList<>();
        private final List<String> allIds;
        private final long applyTimeoutMs;

        private Cluster(int size) {
            this(size, 2000);
        }

        private Cluster(int size, long applyTimeoutMs) {
            this.applyTimeoutMs = applyTimeoutMs;
            List<String> ids = new ArrayList<>();
            for (int i = 1; i <= size; i++) {
                ids.add("node-" + i);
            }
            this.allIds = List.copyOf(ids);
            for (String id : allIds) {
                storages.put(id, new InMemoryRaftStorage());
                create(id);
            }
        }

        private void create(String id) {
            Node node = newNode(id);
            nodes.put(id, node);
            node.node.init();
        }

        private Node newNode(String id) {
            RaftProperties props = new RaftProperties();
            props.setNodeId(id);
            props.setElectionTimeoutMinMs(60_000);
            props.setElectionTimeoutMaxMs(60_000);
            props.setHeartbeatIntervalMs(60_000);

            ClusterProperties peers = new ClusterProperties();
            peers.setPeers(allIds.stream().filter(peer -> !peer.equals(id)).collect(Collectors.toList()));

            RaftState state = new RaftState(storages.get(id));
            ManualTimer timer = new ManualTimer(props);
            RoutingClient client = new RoutingClient(nodes, peers, offline);
            KvStateMachine sm = new KvStateMachine();
            RaftNode node = new RaftNode(state, props, client, timer, sm);
            RaftRpcService service = new RaftRpcService(node, state, props);
            LeaderRequestForwarder forwarder = mock(LeaderRequestForwarder.class);
            ClientApiService clientApiService = new ClientApiService(
                    node, state, sm, forwarder, props, applyTimeoutMs, applyTimeoutMs);
            ClientApiController controller = new ClientApiController(clientApiService, state, props);

            ObjectMapper mapper = new ObjectMapper().registerModule(new KvCommandsModule());
            MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                    .setMessageConverters(
                            new StringHttpMessageConverter(StandardCharsets.UTF_8),
                            new MappingJackson2HttpMessageConverter(mapper))
                    .build();

            return new Node(id, state, node, service, timer, client, sm, forwarder, mvc);
        }

        private Node node(String id) {
            return nodes.get(id);
        }

        private void stop(String id) {
            Node node = nodes.remove(id);
            node.node.shutdown();
            offline.add(id);
            stopped.add(node);
        }

        private void disconnect(String id) {
            offline.add(id);
        }

        private void connect(String id) {
            offline.remove(id);
        }

        @Override
        public void close() {
            for (Node node : nodes.values()) {
                node.node.shutdown();
            }
            for (Node node : stopped) {
                node.node.shutdown();
            }
        }
    }

    private static final class Node {
        private final String id;
        private final RaftState state;
        private final RaftNode node;
        private final RaftRpcService service;
        private final ManualTimer timer;
        private final RoutingClient client;
        private final KvStateMachine kv;
        private final LeaderRequestForwarder forwarder;
        private final MockMvc mvc;

        private Node(String id, RaftState state, RaftNode node, RaftRpcService service,
                     ManualTimer timer, RoutingClient client, KvStateMachine kv,
                     LeaderRequestForwarder forwarder, MockMvc mvc) {
            this.id = id;
            this.state = state;
            this.node = node;
            this.service = service;
            this.timer = timer;
            this.client = client;
            this.kv = kv;
            this.forwarder = forwarder;
            this.mvc = mvc;
        }

        private void fireElection() {
            timer.fire();
        }

        private void replicate() {
            node.replicateNow();
        }

        private MockMvc mvc() {
            return mvc;
        }
    }

    /** Таймер без реальных ожиданий: выборы инициируются тестом. */
    private static final class ManualTimer extends ElectionTimer {
        private Runnable callback;

        private ManualTimer(RaftProperties props) {
            super(props);
        }

        @Override
        public void setTimeoutCallback(Runnable callback) {
            this.callback = callback;
            super.setTimeoutCallback(callback);
        }

        @Override
        public void start() {
        }

        @Override
        public void reset() {
        }

        private void fire() {
            if (callback != null) {
                callback.run();
            }
        }
    }

    /** Маршрутизация RPC по nodeId с возможностью simulated offline. */
    private static final class RoutingClient extends RaftRpcClient {
        private final Map<String, Node> nodes;
        private final Set<String> offline;

        private RoutingClient(Map<String, Node> nodes, ClusterProperties peers, Set<String> offline) {
            super(new RestTemplate(), peers);
            this.nodes = nodes;
            this.offline = offline;
        }

        @Override
        public CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest request) {
            Node target = offline.contains(peer) ? null : nodes.get(peer);
            return CompletableFuture.completedFuture(
                    target == null ? null : target.service.handleRequestVote(request));
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request) {
            Node target = offline.contains(peer) ? null : nodes.get(peer);
            return CompletableFuture.completedFuture(
                    target == null ? null : target.service.handleAppendEntries(request));
        }
    }
}

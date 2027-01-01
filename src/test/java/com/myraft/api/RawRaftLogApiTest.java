package com.myraft.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.myraft.config.ClusterProperties;
import com.myraft.config.RaftProperties;
import com.myraft.raft.RaftNode;
import com.myraft.raft.fsm.kv.KvCommandsModule;
import com.myraft.raft.fsm.kv.KvStateMachine;
import com.myraft.raft.model.NodeRole;
import com.myraft.raft.model.RaftState;
import com.myraft.raft.rpc.RaftTransport;
import com.myraft.raft.rpc.RaftRpcService;
import com.myraft.raft.rpc.dto.AppendEntriesRequest;
import com.myraft.raft.rpc.dto.AppendEntriesResponse;
import com.myraft.raft.rpc.dto.RequestVoteRequest;
import com.myraft.raft.rpc.dto.RequestVoteResponse;
import com.myraft.raft.storage.InMemoryRaftStorage;
import com.myraft.raft.storage.RaftStorage;
import com.myraft.raft.timer.ElectionTimer;
import org.junit.jupiter.api.Test;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.client.RestTemplate;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.http.MediaType.APPLICATION_JSON;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Тесты Raft-level API: сырые payload-ы лога, непрозрачный результат apply,
 * перенаправление на лидера и таймаут ожидания apply. Сеть заменена прямыми
 * вызовами RPC, таймер — ручным.
 */
class RawRaftLogApiTest {

    @Test
    void rawPayloadIsAppendedAndApplied() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();
            assertEquals(NodeRole.LEADER, node.state.getRole());
            MockMvc mvc = node.mvc();

            mvc.perform(put("k", "\"v\""))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.index").value(2))
                    .andExpect(jsonPath("$.term").value(1))
                    .andExpect(jsonPath("$.result.index").value(2))
                    .andExpect(jsonPath("$.result.previousValue").value(nullValue()))
                    .andExpect(jsonPath("$.result.value").value("v"));

            // NoOp на индексе 1 — Raft-маркер, в сырой лог пользователя не попадает.
            mvc.perform(get("/raft/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(1)))
                    .andExpect(jsonPath("$[0].index").value(2))
                    .andExpect(jsonPath("$[0].term").value(1))
                    .andExpect(jsonPath("$[0].payload.type").value("PUT"))
                    .andExpect(jsonPath("$[0].payload.key").value("k"))
                    .andExpect(jsonPath("$[0].payload.value").value("v"))
                    .andExpect(jsonPath("$[0].key").doesNotExist());

            mvc.perform(put("k", "{\"n\":1}"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.index").value(3))
                    .andExpect(jsonPath("$.result.previousValue").value("v"))
                    .andExpect(jsonPath("$.result.value.n").value(1));
        }
    }

    @Test
    void jsonNullPayloadValueIsValid() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();
            MockMvc mvc = node.mvc();

            mvc.perform(put("nil", "null"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.result.value").value(nullValue()));

            mvc.perform(get("/raft/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(1)))
                    .andExpect(jsonPath("$[0].payload.value").value(nullValue()));
        }
    }

    @Test
    void followerWriteReturnsRedirectWithLeaderId() throws Exception {
        try (Cluster cluster = new Cluster(2)) {
            Node leader = cluster.node("node-1");
            Node follower = cluster.node("node-2");
            leader.fireElection();
            leader.replicate();
            awaitLeaderId(follower, "node-1", "follower must learn the current leader");

            follower.mvc().perform(put("k", "\"v\""))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.leaderId").value("node-1"))
                    .andExpect(jsonPath("$.error").value("node is not leader (leaderId=node-1)"));
        }
    }

    @Test
    void unknownPayloadTypesAreRejected() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();

            node.mvc().perform(post("/raft/log")
                            .contentType(APPLICATION_JSON)
                            .content("{\"type\":\"DELETE\",\"key\":\"k\"}"))
                    .andExpect(status().isBadRequest())
                    .andExpect(jsonPath("$.error").exists());

            // NOOP — служебный тип ядра, а не payload пользователя.
            node.mvc().perform(post("/raft/log")
                            .contentType(APPLICATION_JSON)
                            .content("{\"type\":\"NOOP\"}"))
                    .andExpect(status().isBadRequest());
        }
    }

    @Test
    void writeWithoutKnownLeaderIsRedirectedWithNullLeaderId() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            MockMvc mvc = node.mvc();

            MvcResult result = mvc.perform(put("k", "\"v\"")).andReturn();
            assertApiError(result, 503, "node is not leader", null);

            mvc.perform(get("/raft/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(0)));

            node.fireElection();
            mvc.perform(put("k", "\"v\""))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.index").value(2))
                    .andExpect(jsonPath("$.result.value").value("v"));
        }
    }

    @Test
    void applyTimeoutReturns504AndEntryStaysInRawLog() throws Exception {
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

            MvcResult result = leader.mvc().perform(put("pending", "\"v\"")).andReturn();
            assertApiError(result, 504, "apply timeout", null);

            assertEquals(1, leader.state.getCommitIndex(), "entry must stay uncommitted without quorum");
            leader.mvc().perform(get("/raft/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(1)))
                    .andExpect(jsonPath("$[0].index").value(2))
                    .andExpect(jsonPath("$[0].payload.key").value("pending"));

            Node revived = cluster.restart("node-2");
            for (int i = 0; i < 12 && revived.state.getCommitIndex() < 2; i++) {
                leader.replicate();
                sleep(5);
            }
            awaitCommit(revived, 2, "restored follower must catch up and commit");

            // Запись с тем же ключом подтверждает, что предыдущая запись уже применена.
            // Вторую запись коммитим вручную: POST ждёт apply, а heartbeat-поток в тесте выключен.
            CompletableFuture<MvcResult> secondWrite = CompletableFuture.supplyAsync(() -> {
                try {
                    return leader.mvc().perform(put("pending", "\"v2\"")).andReturn();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            });
            long deadline = System.currentTimeMillis() + 1000;
            while (!secondWrite.isDone() && System.currentTimeMillis() < deadline) {
                leader.replicate();
                sleep(2);
            }
            MvcResult responded = secondWrite.get(2, TimeUnit.SECONDS);
            assertEquals(200, responded.getResponse().getStatus(), responded.getResponse().getContentAsString());
            JsonNode body = new ObjectMapper().readTree(responded.getResponse().getContentAsString());
            assertEquals("v", body.path("result").path("previousValue").asText());
            assertEquals("v2", body.path("result").path("value").asText());
        }
    }

    @Test
    void jsonValueTypesRoundTripThroughRawApi() throws Exception {
        try (Cluster cluster = new Cluster(1)) {
            Node node = cluster.node("node-1");
            node.fireElection();
            MockMvc mvc = node.mvc();

            mvc.perform(put("number", "42")).andExpect(status().isOk()).andExpect(jsonPath("$.index").value(2));
            mvc.perform(put("flag", "true")).andExpect(status().isOk()).andExpect(jsonPath("$.index").value(3));
            mvc.perform(put("array", "[1,\"x\"]")).andExpect(status().isOk()).andExpect(jsonPath("$.index").value(4));
            mvc.perform(put("object", "{\"n\":{\"m\":2}}"))
                    .andExpect(status().isOk()).andExpect(jsonPath("$.index").value(5));
            mvc.perform(put("nil", "null")).andExpect(status().isOk()).andExpect(jsonPath("$.index").value(6));

            mvc.perform(get("/raft/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(5)))
                    .andExpect(jsonPath("$[0].payload.value").value(42))
                    .andExpect(jsonPath("$[1].payload.value").value(true))
                    .andExpect(jsonPath("$[2].payload.value[0]").value(1))
                    .andExpect(jsonPath("$[2].payload.value[1]").value("x"))
                    .andExpect(jsonPath("$[3].payload.value.n.m").value(2))
                    .andExpect(jsonPath("$[4].payload.value").value(nullValue()));
        }
    }

    @Test
    void rawLogSurvivesLeaderChangeAndRestart() throws Exception {
        try (Cluster cluster = new Cluster(3, 2000, 10)) {
            Node n1 = cluster.node("node-1");
            Node n2 = cluster.node("node-2");
            Node n3 = cluster.node("node-3");
            n1.fireElection();
            n1.mvc().perform(put("k1", "\"v1\"")).andExpect(status().isOk());
            n1.mvc().perform(put("k2", "\"v2\"")).andExpect(status().isOk());
            for (int i = 0; i < 8 && (n2.state.getCommitIndex() < 3 || n3.state.getCommitIndex() < 3); i++) {
                n1.replicate();
                sleep(5);
            }
            awaitCommit(n2, 3, "follower 2 must commit both writes");
            awaitCommit(n3, 3, "follower 3 must commit both writes");

            cluster.stop("node-1");
            n2.fireElection();
            assertEquals(NodeRole.LEADER, n2.state.getRole());
            n2.mvc().perform(put("k3", "\"v3\"")).andExpect(status().isOk());
            for (int i = 0; i < 8 && n3.state.getCommitIndex() < 5; i++) {
                n2.replicate();
                sleep(5);
            }
            awaitCommit(n3, 5, "new follower must learn the third write");

            assertRawLog(n2.mvc());

            Node revived = cluster.restart("node-1");
            for (int i = 0; i < 12 && revived.state.getCommitIndex() < 5; i++) {
                n2.replicate();
                sleep(5);
            }
            awaitCommit(revived, 5, "restarted node must catch up with the new leader");
            assertRawLog(revived.mvc());
        }
    }

    private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder put(
            String key, String valueJson) {
        return post("/raft/log")
                .contentType(APPLICATION_JSON)
                .content("{\"type\":\"PUT\",\"key\":\"" + key + "\",\"value\":" + valueJson + "}");
    }

    private static void assertRawLog(MockMvc mvc) throws Exception {
        mvc.perform(get("/raft/log"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(3)))
                .andExpect(jsonPath("$[0].index").value(2))
                .andExpect(jsonPath("$[0].term").value(1))
                .andExpect(jsonPath("$[0].payload.key").value("k1"))
                .andExpect(jsonPath("$[1].index").value(3))
                .andExpect(jsonPath("$[1].term").value(1))
                .andExpect(jsonPath("$[1].payload.key").value("k2"))
                .andExpect(jsonPath("$[2].index").value(5))
                .andExpect(jsonPath("$[2].term").value(2))
                .andExpect(jsonPath("$[2].payload.key").value("k3"));
    }

    private static void awaitCommit(Node node, long index, String message) {
        await(() -> node.state.getCommitIndex() >= index, message);
    }

    private static void awaitLeaderId(Node node, String leaderId, String message) {
        await(() -> leaderId.equals(node.state.getLeaderId()), message);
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

    private static void await(BooleanSupplier condition, String message) {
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

    /** Узлы кластера; сеть — прямые вызовы сервисов, без HTTP. */
    private static final class Cluster implements AutoCloseable {
        private final Map<String, Node> nodes = new ConcurrentHashMap<>();
        private final Map<String, RaftStorage> storages = new LinkedHashMap<>();
        private final Set<String> offline = ConcurrentHashMap.newKeySet();
        private final List<Node> stopped = new ArrayList<>();
        private final List<String> allIds;
        private final long applyTimeoutMs;
        private final int heartbeatIntervalMs;

        private Cluster(int size) {
            this(size, 2000);
        }

        private Cluster(int size, long applyTimeoutMs) {
            this(size, applyTimeoutMs, 60_000);
        }

        private Cluster(int size, long applyTimeoutMs, int heartbeatIntervalMs) {
            List<String> ids = new ArrayList<>();
            for (int i = 1; i <= size; i++) {
                ids.add("node-" + i);
            }
            this.allIds = List.copyOf(ids);
            this.applyTimeoutMs = applyTimeoutMs;
            this.heartbeatIntervalMs = heartbeatIntervalMs;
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
            props.setHeartbeatIntervalMs(heartbeatIntervalMs);

            ClusterProperties peers = new ClusterProperties();
            peers.setPeers(allIds.stream().filter(peer -> !peer.equals(id)).collect(Collectors.toList()));

            RaftState state = new RaftState(storages.get(id));
            ManualTimer timer = new ManualTimer(props);
            RoutingClient client = new RoutingClient(nodes, peers, offline);
            KvStateMachine sm = new KvStateMachine();
            RaftNode node = new RaftNode(state, props, client, timer, sm);
            RaftRpcService service = new RaftRpcService(node, state, props);
            RawRaftLogService logService = new RawRaftLogService(node, state, applyTimeoutMs);
            RawRaftLogController controller = new RawRaftLogController(logService, state, props);

            ObjectMapper mapper = new ObjectMapper().registerModule(new KvCommandsModule());
            MockMvc mvc = MockMvcBuilders.standaloneSetup(controller)
                    .setMessageConverters(new MappingJackson2HttpMessageConverter(mapper))
                    .build();

            return new Node(id, state, node, service, timer, client, mvc);
        }

        private Node node(String id) {
            return nodes.get(id);
        }

        private Node stop(String id) {
            Node node = nodes.remove(id);
            node.node.shutdown();
            offline.add(id);
            stopped.add(node);
            return node;
        }

        private Node restart(String id) {
            Node node = newNode(id);
            nodes.put(id, node);
            offline.remove(id);
            node.node.init();
            return node;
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
        private final MockMvc mvc;

        private Node(String id, RaftState state, RaftNode node, RaftRpcService service,
                     ManualTimer timer, RoutingClient client, MockMvc mvc) {
            this.id = id;
            this.state = state;
            this.node = node;
            this.service = service;
            this.timer = timer;
            this.client = client;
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
    private static final class RoutingClient implements RaftTransport {
        private final Map<String, Node> nodes;
        private final ClusterProperties peers;
        private final Set<String> offline;

        private RoutingClient(Map<String, Node> nodes, ClusterProperties peers, Set<String> offline) {
            this.nodes = nodes;
            this.peers = peers;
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

        @Override
        public boolean hasInFlightAppendEntries(String peer) { return false; }

        @Override
        public java.util.List<String> getPeers() { return peers.getPeers(); }
    }
}

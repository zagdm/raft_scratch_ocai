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
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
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
 * Readiness-gate локальных чтений: лидер готов всегда, follower и candidate — после применения
 * до известного leaderCommit. GET /query возвращает 503 leader_unknown, пока
 * leaderCommit неизвестен или лог не догнан. GET /log отдаёт локальный журнал без readiness-gate.
 */
class ClientApiReadinessTest {
    @Test
    void followerGetIsNotReadyUntilCaughtUpToLeaderCommit() throws Exception {
        try (Cluster cluster = new Cluster(3)) {
            Node leader = cluster.node("node-1");
            Node follower = cluster.node("node-2");

            // Изолируем follower до выборов: он не получит RequestVote/AppendEntries.
            cluster.disconnect("node-2");

            leader.fireElection();
            await(() -> leader.state.getRole() == NodeRole.LEADER, "leader elected");
            // Дожидаемся первого (authoritative) heartbeat из RaftNode, иначе он может
            // прийти уже после cluster.connect("node-2") и сделать follower ready раньше времени.
            await(() -> leader.state.getCommitIndex() >= 1, "initial heartbeat committed no-op");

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

            // GET /log не использует readiness-gate: сразу отдаёт локальный журнал (200).
            follower.mvc().perform(get("/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(0)));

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
    void candidateServesReadsAfterCatchingUpToKnownLeaderCommit() throws Exception {
        try (Cluster cluster = new Cluster(3)) {
            Node leader = cluster.node("node-1");
            Node follower = cluster.node("node-2");

            cluster.disconnect("node-2");
            leader.fireElection();
            await(() -> leader.state.getRole() == NodeRole.LEADER, "leader elected");
            await(() -> leader.state.getCommitIndex() >= 1, "leader committed no-op");

            assertStatus(mutate(cluster, leader, postQueryReq(leader, "{\"key\":\"k\",\"value\":\"v\"}")), 200);
            leader.replicate();
            await(() -> leader.state.getCommitIndex() > 1, "leader committed write");

            cluster.connect("node-2");
            leader.replicate();
            leader.replicate();
            await(() -> follower.state.getLastApplied() >= leader.state.getCommitIndex(), "follower caught up");

            follower.mvc().perform(get("/query").param("key", "k"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.value").value("v"));
            follower.mvc().perform(get("/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(1)));

            // Полная изоляция: node-2 не должен получить кворум и стать лидером.
            cluster.disconnect("node-1");
            cluster.disconnect("node-2");
            cluster.disconnect("node-3");
            follower.fireElection();
            await(() -> follower.state.getRole() == NodeRole.CANDIDATE, "isolated follower became candidate");

            // Регрессия stage_3_post_log: изоляция/выборы не должны скрывать применённый префикс.
            follower.mvc().perform(get("/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(1)))
                    .andExpect(jsonPath("$[0].key").value("k"))
                    .andExpect(jsonPath("$[0].value").value("v"));
            follower.mvc().perform(get("/query").param("key", "k"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.value").value("v"));
        }
    }

    @Test
    void candidateIsNotReadyWithoutKnownLeaderCommit() throws Exception {
        try (Cluster cluster = new Cluster(3, 100)) {
            Node leader = cluster.node("node-1");
            Node candidate = cluster.node("node-2");

            cluster.disconnect("node-2");
            leader.fireElection();
            await(() -> leader.state.getRole() == NodeRole.LEADER, "leader elected");
            await(() -> leader.state.getCommitIndex() >= 1, "leader committed no-op");
            assertStatus(mutate(cluster, leader, postQueryReq(leader, "{\"key\":\"k\",\"value\":\"v\"}")), 200);
            leader.replicate();
            await(() -> leader.state.getCommitIndex() > 1, "leader committed write");

            // Полная изоляция: candidate не должен собрать кворум.
            cluster.disconnect("node-1");
            cluster.disconnect("node-3");
            candidate.fireElection();
            await(() -> candidate.state.getRole() == NodeRole.CANDIDATE, "isolated node became candidate");

            candidate.mvc().perform(get("/query").param("key", "k"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(jsonPath("$.error").value("leader_unknown"));
            candidate.mvc().perform(get("/log"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$", hasSize(0)));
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
            await(() -> leader.state.getCommitIndex() >= 1, "initial heartbeat committed no-op");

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

    private static void awaitCommit(Node node, long index, String message) {
        await(() -> node.state.getCommitIndex() >= index, message);
    }

    private static void awaitLeaderId(Node node, String leaderId, String message) {
        await(() -> leaderId.equals(node.state.getLeaderId()), message);
    }

    private static void await(java.util.function.BooleanSupplier condition, String message) {
        long deadline = System.currentTimeMillis() + 5000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() >= deadline) {
                throw new AssertionError("Timed out waiting for: " + message);
            }
            sleep(20);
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

    private static void replicateToQuorum(Cluster cluster) {
        for (String id : cluster.allIds) {
            Node node = cluster.nodes.get(id);
            if (node != null) {
                node.replicate();
            }
        }
        for (String id : cluster.allIds) {
            Node node = cluster.nodes.get(id);
            if (node != null) {
                node.replicate();
            }
        }
    }

    private static org.springframework.test.web.servlet.ResultActions lock(MockMvc mvc, String key, String ownerId, double ttl)
            throws Exception {
        return mvc.perform(post("/lock").contentType(APPLICATION_JSON)
                .content("{\"key\":\"" + key + "\",\"owner_id\":\"" + ownerId + "\",\"ttl\":" + ttl + "}"));
    }

    private static org.springframework.test.web.servlet.ResultActions lock(Node node, String key, String ownerId, double ttl)
            throws Exception {
        return lock(node.mvc(), key, ownerId, ttl);
    }


    private static void assertStatus(MvcResult result, int expected) throws Exception {
        assertEquals(expected, result.getResponse().getStatus(), result.getResponse().getContentAsString());
    }

    private static void assertApiError(MvcResult result, int expectedStatus, String expectedError, String ignoredLeaderId) throws Exception {
        assertEquals(expectedStatus, result.getResponse().getStatus(), result.getResponse().getContentAsString());
        JsonNode body = new ObjectMapper().readTree(result.getResponse().getContentAsString());
        assertEquals(expectedError, body.path("error").asText(), body.toString());
    }

    @FunctionalInterface
    private interface ThrowingSupplier<T> {
        T get() throws Exception;
    }

    private static MvcResult mutate(Cluster cluster, Node node, ThrowingSupplier<MvcResult> action) throws Exception {
        // Индекс до запуска запроса: иначе поток action может дописать команду
        // до чтения before, и await не дождётся репликации (гонка → apply_timeout).
        long before = node.state.lastLogIndex();
        CompletableFuture<MvcResult> future = CompletableFuture.supplyAsync(() -> {
            try {
                return action.get();
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        await(() -> node.state.lastLogIndex() > before || future.isDone(), "command appended or completed");
        while (!future.isDone()) {
            replicateToQuorum(cluster);
            Thread.sleep(10);
        }
        return future.get(10, java.util.concurrent.TimeUnit.SECONDS);
    }

    private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder postQuery(String json) {
        return post("/query").contentType(APPLICATION_JSON).content(json);
    }

    private static org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder postCas(String json) {
        return post("/cas").contentType(APPLICATION_JSON).content(json);
    }

    private static ThrowingSupplier<MvcResult> postQueryReq(Node node, String json) {
        return () -> node.mvc().perform(postQuery(json)).andReturn();
    }

    private static ThrowingSupplier<MvcResult> lockReq(Node node, String key, String ownerId, double ttl) {
        return () -> node.mvc().perform(post("/lock").contentType(APPLICATION_JSON)
                .content("{\"key\":\"" + key + "\",\"owner_id\":\"" + ownerId + "\",\"ttl\":" + ttl + "}"))
                .andReturn();
    }

    private static ThrowingSupplier<MvcResult> releaseReq(Node node, String key, String ownerId) {
        return () -> node.mvc().perform(post("/release").contentType(APPLICATION_JSON)
                .content("{\"key\":\"" + key + "\",\"owner_id\":\"" + ownerId + "\"}"))
                .andReturn();
    }

    private static org.springframework.test.web.servlet.ResultActions release(MockMvc mvc, String key, String ownerId)
            throws Exception {
        return mvc.perform(post("/release").contentType(APPLICATION_JSON)
                .content("{\"key\":\"" + key + "\",\"owner_id\":\"" + ownerId + "\"}"));
    }

    private static org.springframework.test.web.servlet.ResultActions release(Node node, String key, String ownerId)
            throws Exception {
        return release(node.mvc(), key, ownerId);
    }

    private static final class MutableClock extends Clock {
        private final AtomicLong millis;
        private final ZoneId zone;

        private MutableClock(long initialMillis) {
            this(initialMillis, ZoneId.of("UTC"));
        }

        private MutableClock(long initialMillis, ZoneId zone) {
            this.millis = new AtomicLong(initialMillis);
            this.zone = zone;
        }

        @Override
        public ZoneId getZone() {
            return zone;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return new MutableClock(millis.get(), zone);
        }

        @Override
        public Instant instant() {
            return Instant.ofEpochMilli(millis.get());
        }

        @Override
        public long millis() {
            return millis.get();
        }

        private void advanceMillis(long deltaMs) {
            millis.addAndGet(deltaMs);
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
        private final Clock clock;

        private Cluster(int size) {
            this(size, 2000, Clock.systemUTC());
        }

        private Cluster(int size, long applyTimeoutMs) {
            this(size, applyTimeoutMs, Clock.systemUTC());
        }

        private Cluster(int size, long applyTimeoutMs, Clock clock) {
            this.applyTimeoutMs = applyTimeoutMs;
            this.clock = clock;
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
                    node, state, sm, forwarder, props, applyTimeoutMs, applyTimeoutMs, clock);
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

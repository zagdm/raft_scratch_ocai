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
 * Клиентский lease/lock API: семантика lock/release и поведение при смене лидера.
 */
class ClientApiLockTest {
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
                    .andExpect(jsonPath("$.error").value("owner_retired"));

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
    @Test
    void locksSurviveLeaderChangeWithExpiredAndActiveCombinations() throws Exception {
        MutableClock clock = new MutableClock(1_000_000L);
        try (Cluster cluster = new Cluster(3, 2000, clock)) {
            Node leader = cluster.node("node-1");
            Node follower = cluster.node("node-2");
            Node follower3 = cluster.node("node-3");

            leader.fireElection();
            await(() -> leader.state.getRole() == NodeRole.LEADER, "leader elected");
            await(() -> leader.node.isLeaderReadyForClientCommands(), "leader ready for client commands");

            // Базовая KV-запись до failover — sanity-check, что KV тоже живёт.
            assertStatus(mutate(cluster, leader, postQueryReq(leader, "{\"key\":\"kv\",\"value\":\"before-failover\"}")), 200);
            replicateToQuorum(cluster);
            await(() -> follower.state.getLastApplied() >= leader.state.getCommitIndex(), "followers caught up initial kv");

            // Комбинации lock-состояний на лидере A.
            assertStatus(mutate(cluster, leader, lockReq(leader, "k-exp", "o1", 5)), 200);           // истечёт до падения лидера
            assertStatus(mutate(cluster, leader, lockReq(leader, "k-alive", "o2", 60)), 200);        // останется активной
            assertStatus(mutate(cluster, leader, lockReq(leader, "k-renew", "o1", 60)), 200);        // активна, продлим на новом лидере
            assertStatus(mutate(cluster, leader, lockReq(leader, "k-rel", "o1", 60)), 200);          // будет освобождена до падения
            assertStatus(mutate(cluster, leader, releaseReq(leader, "k-rel", "o1")), 200);
            assertStatus(mutate(cluster, leader, lockReq(leader, "k-exp-regrab", "o1", 5)), 200);    // истечёт, перехватим на новом лидере

            replicateToQuorum(cluster);
            long committed = leader.state.getCommitIndex();
            await(() -> follower.state.getLastApplied() >= committed, "follower-2 caught up locks");
            await(() -> follower3.state.getLastApplied() >= committed, "follower-3 caught up locks");

            // TTL k-exp/k-exp-regrab истёк, k-alive/k-renew ещё активны.
            clock.advanceMillis(7_000);

            // Лидер A падает, B выбирается новым лидером.
            cluster.disconnect("node-1");
            follower.fireElection();
            await(() -> follower.state.getRole() == NodeRole.LEADER, "follower became leader");
            // Делаем новый лидер ready (NoOp текущего term закоммичен) на живом большинстве.
            follower.replicate();
            follower.replicate();
            await(() -> follower.node.isLeaderReadyForClientCommands(), "new leader ready for client commands");
            await(() -> follower3.state.getLastApplied() >= follower.state.getCommitIndex(),
                    "node-3 caught up after failover");

            Node newLeader = follower;

            // A. Истекла до failover: старый owner retired, новый может захватить.
            assertApiError(mutate(cluster, newLeader, lockReq(newLeader, "k-exp", "o1", 30)), 412, "owner_retired", null);
            assertApiError(mutate(cluster, newLeader, releaseReq(newLeader, "k-exp", "o1")), 412, "owner_retired", null);
            assertStatus(mutate(cluster, newLeader, lockReq(newLeader, "k-exp", "o2", 30)), 200);
            assertApiError(mutate(cluster, newLeader, releaseReq(newLeader, "k-exp", "o1")), 412, "owner_retired", null);

            // B. Активна после failover: чужой не берёт, owner может renew/release.
            assertApiError(mutate(cluster, newLeader, lockReq(newLeader, "k-alive", "o3", 30)), 412, "lease_held", null);
            assertStatus(mutate(cluster, newLeader, lockReq(newLeader, "k-alive", "o2", 60)), 200); // renew
            assertApiError(mutate(cluster, newLeader, releaseReq(newLeader, "k-alive", "o3")), 412, "owner_retired", null);
            assertStatus(mutate(cluster, newLeader, releaseReq(newLeader, "k-alive", "o2")), 200);
            assertStatus(mutate(cluster, newLeader, lockReq(newLeader, "k-alive", "o3", 30)), 200); // после release свободен

            // C. Активна: renew на новом лидере, чужой блокируется.
            assertStatus(mutate(cluster, newLeader, lockReq(newLeader, "k-renew", "o1", 60)), 200);
            assertApiError(mutate(cluster, newLeader, lockReq(newLeader, "k-renew", "o2", 30)), 412, "lease_held", null);

            // D. Освобождённая до failover: старый токен retired, ключ свободен.
            assertApiError(mutate(cluster, newLeader, lockReq(newLeader, "k-rel", "o1", 30)), 412, "owner_retired", null);
            assertStatus(mutate(cluster, newLeader, lockReq(newLeader, "k-rel", "o2", 30)), 200);

            // E. Истекла, перехватывается на новом лидере.
            assertStatus(mutate(cluster, newLeader, lockReq(newLeader, "k-exp-regrab", "o2", 60)), 200);
            assertStatus(mutate(cluster, newLeader, lockReq(newLeader, "k-exp-regrab", "o2", 60)), 200); // renew новым owner
            assertApiError(mutate(cluster, newLeader, lockReq(newLeader, "k-exp-regrab", "o1", 30)), 412, "lease_held", null);

            // KV-данные, записанные до failover, тоже доступны на новом лидере.
            newLeader.mvc().perform(get("/query").param("key", "kv"))
                    .andExpect(status().isOk())
                    .andExpect(jsonPath("$.value").value("before-failover"));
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

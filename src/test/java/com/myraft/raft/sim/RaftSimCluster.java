package com.myraft.raft.sim;

import com.myraft.config.ClusterProperties;
import com.myraft.config.RaftProperties;
import com.myraft.raft.RaftNode;
import com.myraft.raft.fsm.ApplyResult;
import com.myraft.raft.fsm.Command;
import com.myraft.raft.fsm.StateMachine;
import com.myraft.raft.model.NodeRole;
import com.myraft.raft.model.RaftState;
import com.myraft.raft.rpc.BoundedRaftTransport;
import com.myraft.raft.rpc.RaftRpcService;
import com.myraft.raft.storage.InMemoryRaftStorage;
import com.myraft.raft.storage.RaftStorage;
import com.myraft.raft.timer.ElectionTimer;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.IntUnaryOperator;
import java.util.stream.Collectors;

/**
 * Deterministic in-process Raft cluster: real RaftNode/RaftRpcService/state machine,
 * real BoundedRaftTransport overflow policy, simulated PeerRpc delivery (SimulatedNetwork),
 * manual scheduler/time for elections and heartbeats.
 */
public final class RaftSimCluster implements AutoCloseable {
    private final Map<String, SimNode> nodes = new LinkedHashMap<>();
    private final SimulatedNetwork network = new SimulatedNetwork();
    private final List<String> allIds;
    private final int replicationBatchSize;
    private final int electionTimeoutMinMs;
    private final int electionTimeoutMaxMs;
    private final int heartbeatIntervalMs;
    private final Map<String, RaftStorage> storages = new LinkedHashMap<>();

    public RaftSimCluster(int size) {
        this(size, 500, 150, 300, 50);
    }

    public RaftSimCluster(int size, int replicationBatchSize) {
        this(size, replicationBatchSize, 150, 300, 50);
    }

    public RaftSimCluster(int size, int replicationBatchSize,
                          int electionTimeoutMinMs, int electionTimeoutMaxMs, int heartbeatIntervalMs) {
        this.replicationBatchSize = replicationBatchSize;
        this.electionTimeoutMinMs = electionTimeoutMinMs;
        this.electionTimeoutMaxMs = electionTimeoutMaxMs;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        List<String> ids = new ArrayList<>();
        for (int i = 1; i <= size; i++) ids.add("node-" + i);
        this.allIds = List.copyOf(ids);
        for (String id : allIds) {
            nodes.put(id, newNode(id, new InMemoryRaftStorage()));
        }
    }

    public SimulatedNetwork network() {
        return network;
    }

    public SimNode node(String id) {
        return nodes.get(id);
    }

    public List<SimNode> nodes() {
        return List.copyOf(nodes.values());
    }

    public List<String> ids() {
        return allIds;
    }

    public SimNode leaderOrNull() {
        List<SimNode> leaders = nodes.values().stream()
                .filter(n -> n.state.getRole() == NodeRole.LEADER).toList();
        return leaders.size() == 1 ? leaders.get(0) : null;
    }

    /** Full manual replication round for a node. */
    public void tick(String id) {
        nodes.get(id).node.replicateNow();
    }

    public void fireElection(String id) {
        nodes.get(id).timer.fire();
    }

    /** Stop node (RPCs dropped because service removed from network). */
    public SimNode stop(String id) {
        SimNode n = nodes.remove(id);
        n.node.shutdown();
        network.removeNode(id);
        n.stopped = true;
        return n;
    }

    public SimNode restartFromStorage(String id) {
        if (nodes.containsKey(id)) throw new IllegalStateException("node still running: " + id);
        RaftStorage storage = storages.get(id);
        if (storage == null) throw new IllegalStateException("unknown node: " + id);
        SimNode n = newNode(id, storage);
        nodes.put(id, n);
        n.node.init();
        return n;
    }

    private SimNode newNode(String id, RaftStorage storage) {
        storages.put(id, storage);
        RaftProperties props = new RaftProperties();
        props.setNodeId(id);
        props.setElectionTimeoutMinMs(electionTimeoutMinMs);
        props.setElectionTimeoutMaxMs(electionTimeoutMaxMs);
        props.setHeartbeatIntervalMs(heartbeatIntervalMs);
        props.setReplicationBatchSize(replicationBatchSize);

        ClusterProperties peers = new ClusterProperties();
        peers.setPeers(allIds.stream().filter(p -> !p.equals(id)).collect(Collectors.toList()));

        RaftState state = new RaftState(storage);
        ManualScheduler scheduler = new ManualScheduler();
        ManualElectionTimer timer = new ManualElectionTimer(props, scheduler, electionTimeoutMinMs);
        BoundedRaftTransport transport = new BoundedRaftTransport(network.peerRpc(id), peers);
        RecordingStateMachine sm = new RecordingStateMachine();
        RaftNode node = new RaftNode(state, props, transport, timer, sm, scheduler);
        RaftRpcService service = new RaftRpcService(node, state, props);
        network.addNode(id, service);
        return new SimNode(id, state, node, service, timer, transport, sm, storage, scheduler);
    }

    public void initAll() {
        for (SimNode n : nodes.values()) n.node.init();
    }

    /** Advance virtual time for all running nodes. */
    public void advanceTime(long ms) {
        for (SimNode n : nodes.values()) {
            if (!n.stopped) n.scheduler.advance(ms);
        }
    }

    /** Advance in small steps to interleave node schedulers deterministically. */
    public void advanceTimeStepped(long ms, long stepMs) {
        long remaining = ms;
        while (remaining > 0) {
            long step = Math.min(stepMs, remaining);
            advanceTime(step);
            remaining -= step;
        }
    }

    @Override
    public void close() {
        for (SimNode n : nodes.values()) {
            if (!n.stopped) n.node.shutdown();
        }
    }

    public static final class SimNode {
        public final String id;
        public final RaftState state;
        public final RaftNode node;
        public final RaftRpcService service;
        public final ManualElectionTimer timer;
        public final BoundedRaftTransport transport;
        public final RecordingStateMachine sm;
        public final RaftStorage storage;
        public final ManualScheduler scheduler;
        boolean stopped;

        SimNode(String id, RaftState state, RaftNode node, RaftRpcService service,
                ManualElectionTimer timer, BoundedRaftTransport transport, RecordingStateMachine sm,
                RaftStorage storage, ManualScheduler scheduler) {
            this.id = id;
            this.state = state;
            this.node = node;
            this.service = service;
            this.timer = timer;
            this.transport = transport;
            this.sm = sm;
            this.storage = storage;
            this.scheduler = scheduler;
        }

        public boolean isLeader() { return state.getRole() == NodeRole.LEADER; }
    }

    /** Deterministic election timer: uses ManualScheduler but allows fixed/custom timeout. */
    public static final class ManualElectionTimer extends ElectionTimer {
        private Runnable callback;
        private IntUnaryOperator timeoutFn;

        public ManualElectionTimer(RaftProperties props, ManualScheduler scheduler, int fixedTimeoutMs) {
            super(props, scheduler);
            this.timeoutFn = ignored -> fixedTimeoutMs;
        }

        @Override
        public void setTimeoutCallback(Runnable callback) {
            this.callback = callback;
            super.setTimeoutCallback(callback);
        }

        @Override
        protected int nextTimeoutMs(int min, int max) {
            return timeoutFn.applyAsInt(min);
        }

        public void setFixedTimeoutMs(int timeoutMs) {
            this.timeoutFn = ignored -> timeoutMs;
        }

        /** Manual fire shortcut (no time advance needed). */
        public void fire() {
            if (callback != null) callback.run();
        }
    }

    public static final class RecordingStateMachine implements StateMachine<String> {
        public final List<Long> indexes = new CopyOnWriteArrayList<>();
        @Override
        public ApplyResult<String> apply(long index, Command command) {
            indexes.add(index);
            return new ApplyResult<>(null, "v" + index, index);
        }
    }
}

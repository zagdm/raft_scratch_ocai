package com.myraft.raft.rpc;

import com.myraft.config.ClusterProperties;
import com.myraft.raft.rpc.dto.AppendEntriesRequest;
import com.myraft.raft.rpc.dto.AppendEntriesResponse;
import com.myraft.raft.rpc.dto.RequestVoteRequest;
import com.myraft.raft.rpc.dto.RequestVoteResponse;
import jakarta.annotation.PreDestroy;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Production Raft transport policy: bounds in-flight RPCs per peer and delegates actual
 * delivery to {@link PeerRpc}. This keeps overflow/heartbeat policy testable together
 * with simulated network delivery.
 */
@Component
public class BoundedRaftTransport implements RaftTransport {
    static final int MAX_EMPTY_HEARTBEATS_IN_FLIGHT_PER_PEER = 3;

    private final PeerRpc delivery;
    private final ClusterProperties clusterProperties;
    /** Не более одного непустого AppendEntries в полёте на пира. */
    private final Set<String> appendEntriesInFlight = ConcurrentHashMap.newKeySet();
    /** Счётчик пустых heartbeats в полёте по каждому пиру (лимит выше). */
    private final Map<String, AtomicInteger> emptyHeartbeatsInFlight = new ConcurrentHashMap<>();

    public BoundedRaftTransport(PeerRpc delivery, ClusterProperties clusterProperties) {
        this.delivery = delivery;
        this.clusterProperties = clusterProperties;
    }

    @Override
    public CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest request) {
        try {
            return delivery.requestVote(peer, request);
        } catch (RuntimeException e) {
            return CompletableFuture.completedFuture(null);
        }
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request) {
        int entriesCount = request.getEntries() == null ? 0 : request.getEntries().size();
        boolean nonEmptyBatch = entriesCount > 0;
        AtomicInteger heartbeatCounter = null;
        if (nonEmptyBatch) {
            if (!appendEntriesInFlight.add(peer)) {
                return CompletableFuture.completedFuture(null);
            }
        } else {
            heartbeatCounter = emptyHeartbeatsInFlight.computeIfAbsent(peer, k -> new AtomicInteger());
            if (heartbeatCounter.incrementAndGet() > MAX_EMPTY_HEARTBEATS_IN_FLIGHT_PER_PEER) {
                heartbeatCounter.decrementAndGet();
                return CompletableFuture.completedFuture(null);
            }
        }
        final AtomicInteger permits = heartbeatCounter;
        try {
            CompletableFuture<AppendEntriesResponse> future = delivery.appendEntries(peer, request);
            if (future == null) {
                release(nonEmptyBatch, peer, permits);
                return CompletableFuture.completedFuture(null);
            }
            return future.whenComplete((r, t) -> release(nonEmptyBatch, peer, permits));
        } catch (RuntimeException e) {
            release(nonEmptyBatch, peer, permits);
            throw e;
        }
    }

    private void release(boolean nonEmptyBatch, String peer, AtomicInteger permits) {
        if (nonEmptyBatch) {
            appendEntriesInFlight.remove(peer);
        } else if (permits != null) {
            permits.decrementAndGet();
        }
    }

    @Override
    public boolean hasInFlightAppendEntries(String peer) {
        return appendEntriesInFlight.contains(peer);
    }

    @Override
    public List<String> getPeers() {
        return clusterProperties.getPeers();
    }

    @PreDestroy
    public void shutdown() {
        delivery.shutdown();
    }
}

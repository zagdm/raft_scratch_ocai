package com.myraft.raft.rpc;

import com.myraft.raft.rpc.dto.AppendEntriesRequest;
import com.myraft.raft.rpc.dto.AppendEntriesResponse;
import com.myraft.raft.rpc.dto.RequestVoteRequest;
import com.myraft.raft.rpc.dto.RequestVoteResponse;

import java.util.concurrent.CompletableFuture;

/**
 * Transport seam for Raft RPC between nodes. Production uses HTTP; tests/simulator
 * can replace it to inject delays, drops, partitions and deterministic delivery.
 */
public interface RaftTransport {
    CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest request);

    CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request);

    /** True when a non-empty AppendEntries batch is currently in flight to the peer. */
    boolean hasInFlightAppendEntries(String peer);

    java.util.List<String> getPeers();
}

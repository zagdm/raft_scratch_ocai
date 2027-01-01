package com.myraft.raft.rpc;

import com.myraft.raft.rpc.dto.AppendEntriesRequest;
import com.myraft.raft.rpc.dto.AppendEntriesResponse;
import com.myraft.raft.rpc.dto.RequestVoteRequest;
import com.myraft.raft.rpc.dto.RequestVoteResponse;

import java.util.concurrent.CompletableFuture;

/**
 * Delivery-only RPC seam (no in-flight/overflow policy). Implementations may use HTTP,
 * in-process simulation, delays, drops, partitions, etc.
 */
public interface PeerRpc {
    CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest request);

    CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request);

    default void shutdown() {
    }
}

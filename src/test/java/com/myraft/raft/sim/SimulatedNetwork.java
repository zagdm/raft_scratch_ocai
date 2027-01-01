package com.myraft.raft.sim;

import com.myraft.raft.rpc.PeerRpc;
import com.myraft.raft.rpc.RaftRpcService;
import com.myraft.raft.rpc.dto.AppendEntriesRequest;
import com.myraft.raft.rpc.dto.AppendEntriesResponse;
import com.myraft.raft.rpc.dto.RequestVoteRequest;
import com.myraft.raft.rpc.dto.RequestVoteResponse;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;

/**
 * Deterministic in-process network for Raft tests. Delivery is controlled per directed link:
 * PASS delivers immediately, DROP returns {@code null} (like transport failure), HOLD keeps the
 * RPC in flight until released (models delay/slow peer without consuming policy slots incorrectly).
 *
 * <p>Compose with real {@link com.myraft.raft.rpc.BoundedRaftTransport} to test overflow policy and
 * network faults together.
 */
public final class SimulatedNetwork {

    public enum LinkMode { PASS, DROP, HOLD }

    public enum MessageType {
        REQUEST_VOTE,
        APPEND_ENTRIES_EMPTY,
        APPEND_ENTRIES_NON_EMPTY;

        public static MessageType of(AppendEntriesRequest request) {
            int n = request.getEntries() == null ? 0 : request.getEntries().size();
            return n == 0 ? APPEND_ENTRIES_EMPTY : APPEND_ENTRIES_NON_EMPTY;
        }
    }

    public record Message(MessageType type, String from, String to, Object request) {
        public boolean isNonEmptyAppend() {
            return type == MessageType.APPEND_ENTRIES_NON_EMPTY;
        }

        public boolean isHeartbeat() {
            return type == MessageType.APPEND_ENTRIES_EMPTY;
        }
    }

    public static final class PendingDelivery {
        private final Message message;
        private final CompletableFuture<?> future;
        private final Runnable deliverAction;

        private PendingDelivery(Message message, CompletableFuture<?> future, Runnable deliverAction) {
            this.message = message;
            this.future = future;
            this.deliverAction = deliverAction;
        }

        public Message message() {
            return message;
        }

        public boolean isDone() {
            return future.isDone();
        }

        /** Delivers to target service if not already completed. */
        public void release() {
            if (!future.isDone()) {
                deliverAction.run();
            }
        }

        /** Fails delivery (transport error) if not already completed. */
        public void fail() {
            if (!future.isDone()) {
                ((CompletableFuture<Object>) future).complete(null);
            }
        }
    }

    private static final class LinkRule {
        volatile LinkMode mode = LinkMode.PASS;
        volatile Predicate<Message> holdWhen = m -> true;
        volatile Predicate<Message> dropWhen = m -> true;
    }

    private final Map<String, RaftRpcService> nodes = new ConcurrentHashMap<>();
    private final Map<String, LinkRule> rules = new ConcurrentHashMap<>();
    private final List<PendingDelivery> pending = new CopyOnWriteArrayList<>();
    private final List<Message> sent = new CopyOnWriteArrayList<>();

    public void addNode(String nodeId, RaftRpcService service) {
        nodes.put(nodeId, service);
    }

    public void removeNode(String nodeId) {
        nodes.remove(nodeId);
    }

    public PeerRpc peerRpc(String fromNodeId) {
        return new SimulatedPeerRpc(fromNodeId);
    }

    public void pass(String from, String to) {
        rule(from, to).mode = LinkMode.PASS;
    }

    public void cut(String from, String to) {
        rule(from, to).mode = LinkMode.DROP;
    }

    public void drop(String from, String to, Predicate<Message> when) {
        LinkRule r = rule(from, to);
        r.mode = LinkMode.DROP;
        r.dropWhen = when;
    }

    /** Holds matching messages in flight until {@link #releaseHeld(Predicate)} / {@link #failHeld(Predicate)}. */
    public void hold(String from, String to, Predicate<Message> when) {
        LinkRule r = rule(from, to);
        r.mode = LinkMode.HOLD;
        r.holdWhen = when;
    }

    public void partition(String a, String b) {
        cut(a, b);
        cut(b, a);
    }

    public void heal(String a, String b) {
        pass(a, b);
        pass(b, a);
    }

    public List<Message> sentMessages() {
        return Collections.unmodifiableList(sent);
    }

    public List<PendingDelivery> pendingDeliveries() {
        return pending.stream().filter(p -> !p.isDone()).toList();
    }

    public long countSent(Predicate<Message> filter) {
        return sent.stream().filter(filter).count();
    }

    public int releaseHeld(Predicate<Message> filter) {
        int n = 0;
        for (PendingDelivery p : new ArrayList<>(pending)) {
            if (!p.isDone() && filter.test(p.message())) {
                p.release();
                n++;
            }
        }
        cleanup();
        return n;
    }

    public int failHeld(Predicate<Message> filter) {
        int n = 0;
        for (PendingDelivery p : new ArrayList<>(pending)) {
            if (!p.isDone() && filter.test(p.message())) {
                p.fail();
                n++;
            }
        }
        cleanup();
        return n;
    }

    private void cleanup() {
        pending.removeIf(PendingDelivery::isDone);
    }

    private LinkRule rule(String from, String to) {
        return rules.computeIfAbsent(key(from, to), k -> new LinkRule());
    }

    private static String key(String from, String to) {
        return from + "->" + to;
    }

    private final class SimulatedPeerRpc implements PeerRpc {
        private final String from;

        private SimulatedPeerRpc(String from) {
            this.from = Objects.requireNonNull(from);
        }

        @Override
        public CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest request) {
            Message msg = new Message(MessageType.REQUEST_VOTE, from, peer, request);
            sent.add(msg);
            LinkRule r = rule(from, peer);
            if (r.mode == LinkMode.DROP && r.dropWhen.test(msg)) {
                return CompletableFuture.completedFuture(null);
            }
            CompletableFuture<RequestVoteResponse> future = new CompletableFuture<>();
            Runnable deliver = () -> {
                RaftRpcService target = nodes.get(peer);
                future.complete(target == null ? null : target.handleRequestVote(request));
            };
            if (r.mode == LinkMode.HOLD && r.holdWhen.test(msg)) {
                pending.add(new PendingDelivery(msg, future, deliver));
                return future;
            }
            deliver.run();
            return future;
        }

        @Override
        public CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request) {
            Message msg = new Message(MessageType.of(request), from, peer, request);
            sent.add(msg);
            LinkRule r = rule(from, peer);
            if (r.mode == LinkMode.DROP && r.dropWhen.test(msg)) {
                return CompletableFuture.completedFuture(null);
            }
            CompletableFuture<AppendEntriesResponse> future = new CompletableFuture<>();
            Runnable deliver = () -> {
                RaftRpcService target = nodes.get(peer);
                future.complete(target == null ? null : target.handleAppendEntries(request));
            };
            if (r.mode == LinkMode.HOLD && r.holdWhen.test(msg)) {
                pending.add(new PendingDelivery(msg, future, deliver));
                return future;
            }
            deliver.run();
            return future;
        }
    }
}

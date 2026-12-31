package com.myraft.raft.rpc;

import com.myraft.config.ClusterProperties;
import com.myraft.raft.rpc.dto.AppendEntriesRequest;
import com.myraft.raft.rpc.dto.AppendEntriesResponse;
import com.myraft.raft.rpc.dto.RequestVoteRequest;
import com.myraft.raft.rpc.dto.RequestVoteResponse;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class RaftRpcClient {
    private static final Logger log = LoggerFactory.getLogger(RaftRpcClient.class);
    private static final AtomicInteger RPC_THREAD_SEQ = new AtomicInteger();
    /**
     * Максимум пустых heartbeats в полёте на одного пира: с одной стороны они идут поверх
     * долго реплицирующегося крупного батча и сбрасывают election timer фолловера (с запасом
     * по параллелизму на случай RTT с сетевой задержкой), с другой — на изолированном пире
     * не копится неограниченная очередь и потоки.
     */
    private static final int MAX_EMPTY_HEARTBEATS_IN_FLIGHT_PER_PEER = 3;
    private final RestTemplate restTemplate;
    private final ClusterProperties clusterProperties;
    /** Не более одного непустого AppendEntries в полёте на пира. */
    private final Set<String> appendEntriesInFlight = ConcurrentHashMap.newKeySet();
    /** Счётчик пустых heartbeats в полёте по каждому пиру (лимит выше). */
    private final Map<String, AtomicInteger> emptyHeartbeatsInFlight = new ConcurrentHashMap<>();
    /**
     * Блокирующие HTTP RPC выполняются в отдельном пуле, а не в ForkJoinPool.commonPool():
     * зависшие вызовы к изолированному пиру не должны блокировать потоки общего пула,
     * через которые идут AppendEntries/RequestVote к живым узлам кворума.
     */
    private final ExecutorService rpcExecutor = Executors.newCachedThreadPool(r -> {
        Thread thread = new Thread(r, "raft-rpc-" + RPC_THREAD_SEQ.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    });

    public RaftRpcClient(RestTemplate restTemplate, ClusterProperties clusterProperties) {
        this.restTemplate = restTemplate;
        this.clusterProperties = clusterProperties;
    }

    public CompletableFuture<RequestVoteResponse> requestVote(String peer, RequestVoteRequest request) {
        String url = peer + "/raft/requestVote";
        Map<String, String> mdc = MDC.getCopyOfContextMap();
        return CompletableFuture.supplyAsync(() -> {
            if (mdc != null) {
                MDC.setContextMap(mdc);
            } else {
                MDC.clear();
            }
            try {
                log.debug("RequestVote sent -> {} term={}", peer, request.getTerm());
                RequestVoteResponse response = restTemplate.postForObject(url, request, RequestVoteResponse.class);
                log.debug("RequestVote response from {} term={} granted={}", peer, response == null ? -1 : response.getTerm(), response == null ? null : response.isVoteGranted());
                return response;
            } catch (RestClientException e) {
                log.trace("vote request failed {}: {}", peer, e.getMessage());
                return null;
            } finally {
                MDC.clear();
            }
        }, rpcExecutor);
    }

    public CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request) {
        String url = peer + "/raft/appendEntries";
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
        Map<String, String> mdc = MDC.getCopyOfContextMap();
        try {
            return CompletableFuture.supplyAsync(() -> {
                if (mdc != null) {
                    MDC.setContextMap(mdc);
                } else {
                    MDC.clear();
                }
                try {
                    log.debug("AppendEntries sent -> {} term={} entries={}", peer, request.getTerm(), entriesCount);
                    AppendEntriesResponse response = restTemplate.postForObject(url, request, AppendEntriesResponse.class);
                    log.debug("AppendEntries response from {} term={} success={}", peer, response == null ? -1 : response.getTerm(), response == null ? null : response.isSuccess());
                    return response;
                } catch (RestClientException e) {
                    log.trace("heartbeat failed {}: {}", peer, e.getMessage());
                    return null;
                } finally {
                    if (nonEmptyBatch) {
                        appendEntriesInFlight.remove(peer);
                    } else if (permits != null) {
                        permits.decrementAndGet();
                    }
                    MDC.clear();
                }
            }, rpcExecutor);
        } catch (RuntimeException e) {
            if (nonEmptyBatch) {
                appendEntriesInFlight.remove(peer);
            } else if (permits != null) {
                permits.decrementAndGet();
            }
            throw e;
        }
    }

    public boolean hasInFlightAppendEntries(String peer) {
        return appendEntriesInFlight.contains(peer);
    }

    @PreDestroy
    public void shutdown() {
        rpcExecutor.shutdownNow();
    }

    public java.util.List<String> getPeers() {
        return clusterProperties.getPeers();
    }
}

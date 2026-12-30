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
    private final RestTemplate restTemplate;
    private final ClusterProperties clusterProperties;
    /**
     * Не более одного AppendEntries (включая пустые heartbeats) в полёте на пира:
     * изолированный/зависший пир занимает максимум один RPC-поток и не копит очередь запросов.
     */
    private final Set<String> appendEntriesInFlight = ConcurrentHashMap.newKeySet();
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
        if (!appendEntriesInFlight.add(peer)) {
            return CompletableFuture.completedFuture(null);
        }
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
                    appendEntriesInFlight.remove(peer);
                    MDC.clear();
                }
            }, rpcExecutor);
        } catch (RuntimeException e) {
            appendEntriesInFlight.remove(peer);
            throw e;
        }
    }

    @PreDestroy
    public void shutdown() {
        rpcExecutor.shutdownNow();
    }

    public java.util.List<String> getPeers() {
        return clusterProperties.getPeers();
    }
}

package com.myraft.raft.rpc;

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
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Production delivery over HTTP. No Raft in-flight policy here (see {@link BoundedRaftTransport}).
 */
@Component
public class HttpPeerRpc implements PeerRpc {
    private static final Logger log = LoggerFactory.getLogger(HttpPeerRpc.class);
    private static final AtomicInteger RPC_THREAD_SEQ = new AtomicInteger();

    private final RestTemplate restTemplate;
    /**
     * Блокирующие HTTP RPC выполняются в отдельном пуле, а не в ForkJoinPool.commonPool():
     * зависшие вызовы к изолированному пиру не должны блокировать потоки общего пула.
     */
    private final ExecutorService rpcExecutor = Executors.newCachedThreadPool(r -> {
        Thread thread = new Thread(r, "raft-rpc-" + RPC_THREAD_SEQ.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    });

    public HttpPeerRpc(RestTemplate restTemplate) {
        this.restTemplate = restTemplate;
    }

    @Override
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
                log.debug("RequestVote response from {} term={} granted={}", peer,
                        response == null ? -1 : response.getTerm(), response == null ? null : response.isVoteGranted());
                return response;
            } catch (RestClientException e) {
                log.trace("vote request failed {}: {}", peer, e.getMessage());
                return null;
            } finally {
                MDC.clear();
            }
        }, rpcExecutor);
    }

    @Override
    public CompletableFuture<AppendEntriesResponse> appendEntries(String peer, AppendEntriesRequest request) {
        String url = peer + "/raft/appendEntries";
        int entriesCount = request.getEntries() == null ? 0 : request.getEntries().size();
        Map<String, String> mdc = MDC.getCopyOfContextMap();
        return CompletableFuture.supplyAsync(() -> {
            if (mdc != null) {
                MDC.setContextMap(mdc);
            } else {
                MDC.clear();
            }
            try {
                log.debug("AppendEntries sent -> {} term={} entries={}", peer, request.getTerm(), entriesCount);
                AppendEntriesResponse response = restTemplate.postForObject(url, request, AppendEntriesResponse.class);
                log.debug("AppendEntries response from {} term={} success={}", peer,
                        response == null ? -1 : response.getTerm(), response == null ? null : response.isSuccess());
                return response;
            } catch (RestClientException e) {
                log.trace("heartbeat failed {}: {}", peer, e.getMessage());
                return null;
            } finally {
                MDC.clear();
            }
        }, rpcExecutor);
    }

    @PreDestroy
    @Override
    public void shutdown() {
        rpcExecutor.shutdownNow();
    }
}

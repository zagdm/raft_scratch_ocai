package com.myraft.raft.rpc;

import com.myraft.config.ClusterProperties;
import com.myraft.raft.rpc.dto.AppendEntriesRequest;
import com.myraft.raft.rpc.dto.AppendEntriesResponse;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.springframework.http.converter.json.MappingJackson2HttpMessageConverter;
import org.springframework.web.client.RestTemplate;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Контракт клиента межузлового RPC: single-flight для непустых AppendEntries
 * (не дублировать тяжёлые батчи) и ограниченные параллельные пустые heartbeats
 * (чтобы election timer сбрасывался во время передачи крупного батча, но без
 * неограниченного накопления запросов на мёртвом пире).
 */
class RaftRpcClientTest {

    private static RaftRpcClient newClient() {
        return new RaftRpcClient(new RestTemplate(), new ClusterProperties());
    }

    private static AppendEntriesRequest empty(int term) {
        return new AppendEntriesRequest(term, "l", 0, 0, Collections.emptyList(), 0);
    }

    private static AppendEntriesRequest nonEmpty(int term) {
        return new AppendEntriesRequest(term, "l", 0, 0,
                List.of(new com.myraft.raft.model.LogEntry(1, term,
                        new com.myraft.raft.model.NoOpCommand())), 0);
    }

    @Test
    void nonEmptyBatchIsSingleFlightButEmptyHeartbeatsStillPass() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger calls = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
        server.createContext("/raft/appendEntries", ex -> {
            calls.incrementAndGet();
            try {
                ex.getRequestBody().readAllBytes();
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            byte[] body = "{\"term\":1,\"success\":true,\"lastIndex\":0}".getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(200, body.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(body); }
        });
        server.start();
        String peer = "http://127.0.0.1:" + server.getAddress().getPort();
        RaftRpcClient client = newClient();
        try {
            var first = client.appendEntries(peer, nonEmpty(1));
            // Дождаться, что первый непустой реально ушёл в сеть.
            for (int i = 0; i < 50 && calls.get() < 1; i++) Thread.sleep(20);
            assertEquals(1, calls.get(), "first non-empty batch must be sent");

            var dup = client.appendEntries(peer, nonEmpty(1));
            assertNull(dup.get(500, TimeUnit.MILLISECONDS), "duplicate non-empty batch must be dropped while one is in flight");

            // Пустые heartbeats НЕ должны блокироваться непустым батчем (сбрасывают election timer).
            var hb = client.appendEntries(peer, empty(1));
            for (int i = 0; i < 50 && calls.get() < 2; i++) Thread.sleep(20);
            assertEquals(2, calls.get(), "empty heartbeat must pass while non-empty batch is in flight");

            release.countDown();
            assertNotNull(first.get(2, TimeUnit.SECONDS));
            assertNotNull(hb.get(2, TimeUnit.SECONDS));
        } finally {
            release.countDown();
            server.stop(0);
            client.shutdown();
        }
    }

    @Test
    void emptyHeartbeatSlotIsReleasedAfterCompletion() throws Exception {
        AtomicInteger calls = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(java.util.concurrent.Executors.newCachedThreadPool());
        server.createContext("/raft/appendEntries", ex -> {
            calls.incrementAndGet();
            ex.getRequestBody().readAllBytes();
            byte[] body = "{\"term\":1,\"success\":true,\"lastIndex\":0}".getBytes(StandardCharsets.UTF_8);
            ex.getResponseHeaders().add("Content-Type", "application/json");
            ex.sendResponseHeaders(200, body.length);
            try (OutputStream os = ex.getResponseBody()) { os.write(body); }
        });
        server.start();
        String peer = "http://127.0.0.1:" + server.getAddress().getPort();
        RaftRpcClient client = newClient();
        try {
            for (int i = 0; i < 20; i++) {
                AppendEntriesResponse resp = client.appendEntries(peer, empty(1)).get(2, TimeUnit.SECONDS);
                assertNotNull(resp, "heartbeat should not be starved by leaked permits on iteration " + i);
            }
            assertEquals(20, calls.get());
        } finally {
            server.stop(0);
            client.shutdown();
        }
    }
}

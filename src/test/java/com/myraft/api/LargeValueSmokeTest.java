package com.myraft.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestTemplate;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/** Реальный HTTP-прогон с большими значениями: проверяет таймауты RPC/apply и репликацию. */
class LargeValueSmokeTest {
    @Test
    void largeValuesRoundTripOverRealHttp() throws Exception {
        int[] ports = new int[3];
        for (int i = 0; i < ports.length; i++) {
            try (ServerSocket socket = new ServerSocket(0)) {
                ports[i] = socket.getLocalPort();
            }
        }
        Path dir = Files.createTempDirectory(Path.of(System.getProperty("java.io.tmpdir")), "myraft-large-smoke");
        List<ConfigurableApplicationContext> contexts = new ArrayList<>();
        try {
            for (int i = 0; i < 3; i++) {
                String id = "node-" + (i + 1);
                List<String> peers = new ArrayList<>();
                for (int j = 0; j < 3; j++) {
                    if (j != i) {
                        peers.add("http://127.0.0.1:" + ports[j]);
                    }
                }
                List<String> args = new ArrayList<>(List.of(
                        "--server.address=127.0.0.1",
                        "--server.port=" + ports[i],
                        "--raft.node-id=" + id,
                        "--raft.storage.type=file",
                        "--raft.storage.conf.path=" + dir.resolve(id + ".json")));
                args.add("--cluster.peers=" + String.join(",", peers));
                for (int j = 0; j < 3; j++) {
                    args.add("--cluster.node-urls.node-" + (j + 1) + "=http://127.0.0.1:" + ports[j]);
                }
                contexts.add(new SpringApplicationBuilder(com.myraft.MyRaftApplication.class)
                        .web(WebApplicationType.SERVLET)
                        .run(args.toArray(String[]::new)));
            }

            SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
            factory.setConnectTimeout(1000);
            factory.setReadTimeout(30000);
            RestTemplate http = new RestTemplate(factory);
            ObjectMapper mapper = new ObjectMapper();

            String leader = null;
            long deadline = System.currentTimeMillis() + 20000;
            while (leader == null && System.currentTimeMillis() < deadline) {
                for (int port : ports) {
                    try {
                        JsonNode st = mapper.readTree(http.getForObject("http://127.0.0.1:" + port + "/status", String.class));
                        if ("LEADER".equalsIgnoreCase(st.path("role").asText())) {
                            leader = "http://127.0.0.1:" + port;
                            break;
                        }
                    } catch (Exception ignored) {
                    }
                }
                if (leader == null) {
                    Thread.sleep(100);
                }
            }
            assertNotNull(leader, "leader must be elected");

            String big = "A".repeat(2 * 1024 * 1024);
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            for (int i = 0; i < 3; i++) {
                String body = mapper.writeValueAsString(Map.of("key", "large-" + i, "value", big));
                JsonNode resp = mapper.readTree(
                        http.postForObject(leader + "/query", new HttpEntity<>(body, headers), String.class));
                assertEquals(true, resp.has("leader_log_index"), "write must return leader_log_index");
            }

            // Чтения на фолловерах не линеаризуемы (см. openapi), поэтому ждём догонки.
            for (int port : ports) {
                String url = "http://127.0.0.1:" + port + "/query?key=large-2";
                String value = null;
                long readDeadline = System.currentTimeMillis() + 10000;
                while (System.currentTimeMillis() < readDeadline) {
                    try {
                        value = mapper.readTree(http.getForObject(url, String.class)).path("value").asText();
                        if (big.equals(value)) {
                            break;
                        }
                    } catch (Exception ignored) {
                    }
                    Thread.sleep(100);
                }
                assertEquals(big, value, "value on port " + port);
            }
        } finally {
            for (ConfigurableApplicationContext ctx : contexts) {
                ctx.close();
            }
        }
    }
}

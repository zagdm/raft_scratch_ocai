package com.myraft.api.forwarding;

import com.myraft.config.RaftProperties;
import com.myraft.raft.model.RaftState;
import com.myraft.raft.storage.InMemoryRaftStorage;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.springframework.test.web.client.ExpectedCount.once;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.content;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.header;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.method;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

/**
 * Проверяет сам forwarder без запуска второго узла: адрес лидера, заголовок
 * hop-счётчика и неизменённый статус/тело ответа лидера.
 */
class LeaderRequestForwarderTest {

    @Test
    void forwardsToResolvedLeaderWithIncrementedHops() {
        RestTemplate restTemplate = new RestTemplate();
        MockRestServiceServer server = MockRestServiceServer.bindTo(restTemplate).build();
        server.expect(once(), requestTo("http://localhost:18080/query"))
                .andExpect(method(HttpMethod.POST))
                .andExpect(header(ForwardingHeaders.HOPS, "1"))
                .andExpect(content().json("{\"key\":\"k\",\"value\":1}"))
                .andRespond(withSuccess("", MediaType.APPLICATION_JSON));

        LeaderRequestForwarder forwarder = forwarder(restTemplate, "node-1", "node-2", 18081);
        ResponseEntity<String> response = forwarder.forward(
                HttpMethod.POST, "/query", Map.of("key", "k", "value", 1), null, 0);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        assertNull(response.getBody());
        server.verify();
    }

    @Test
    void passesLeaderErrorStatusAndBodyThrough() {
        RestTemplate restTemplate = new RestTemplate();
        MockRestServiceServer server = MockRestServiceServer.bindTo(restTemplate).build();
        String error = "{\"detail\":[{\"loc\":[\"body\",\"key\"],\"msg\":\"Field required\","
                + "\"type\":\"missing\"}]}";
        server.expect(once(), requestTo("http://localhost:18080/query"))
                .andRespond(withStatus(HttpStatus.UNPROCESSABLE_ENTITY)
                        .contentType(MediaType.APPLICATION_JSON)
                        .body(error));

        LeaderRequestForwarder forwarder = forwarder(restTemplate, "node-1", "node-2", 18081);
        ResponseEntity<String> response = forwarder.forward(
                HttpMethod.POST, "/query", Map.of("key", "k"), null, 0);

        assertEquals(HttpStatus.UNPROCESSABLE_ENTITY, response.getStatusCode());
        assertEquals(error, response.getBody());
        server.verify();
    }

    @Test
    void unknownLeaderFailsWithoutNetworkCall() {
        RestTemplate restTemplate = new RestTemplate();
        MockRestServiceServer server = MockRestServiceServer.bindTo(restTemplate).build();
        LeaderRequestForwarder forwarder = forwarder(restTemplate, null, "node-2", 18081);

        LeaderUnavailableException error = assertThrows(LeaderUnavailableException.class,
                () -> forwarder.forward(HttpMethod.POST, "/query", Map.of("key", "k"), null, 0));

        assertEquals("leader is unknown", error.getMessage());
        server.verify();
    }

    @Test
    void usesConfiguredNodeUrlInsteadOfLocalhostConvention() {
        RestTemplate restTemplate = new RestTemplate();
        MockRestServiceServer server = MockRestServiceServer.bindTo(restTemplate).build();
        server.expect(once(), requestTo("http://10.0.0.5:8080/query"))
                .andExpect(method(HttpMethod.POST))
                .andRespond(withSuccess("", MediaType.APPLICATION_JSON));

        RaftState state = new RaftState(new InMemoryRaftStorage());
        state.setLeaderId("node-1");
        RaftProperties properties = new RaftProperties();
        properties.setNodeId("node-2");
        com.myraft.config.ClusterProperties cluster = new com.myraft.config.ClusterProperties();
        cluster.setNodeUrls(Map.of("node-1", "http://10.0.0.5:8080/"));
        LeaderRequestForwarder forwarder = new LeaderRequestForwarder(restTemplate, state, properties, cluster, 18081);

        ResponseEntity<String> response = forwarder.forward(HttpMethod.POST, "/query", Map.of("k", "v"), null, 0);

        assertEquals(HttpStatus.OK, response.getStatusCode());
        server.verify();
    }

    private static LeaderRequestForwarder forwarder(RestTemplate restTemplate, String leaderId,
                                                    String nodeId, int serverPort) {
        RaftState state = new RaftState(new InMemoryRaftStorage());
        state.setLeaderId(leaderId);
        RaftProperties properties = new RaftProperties();
        properties.setNodeId(nodeId);
        return new LeaderRequestForwarder(restTemplate, state, properties, serverPort);
    }
}

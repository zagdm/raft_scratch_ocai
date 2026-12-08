package com.myraft.api.forwarding;

import com.myraft.config.ClusterProperties;
import com.myraft.config.RaftProperties;
import com.myraft.raft.model.RaftState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.util.MultiValueMap;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;
import org.springframework.web.util.UriComponentsBuilder;

import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Пересылка клиентского HTTP-запроса текущему лидеру.
 * <p>
 * Компонент не знает о конкретном контроллере: его можно переиспользовать как
 * для клиентского API, так и позже для сырого Raft API. Ответ лидера
 * возвращается без перепаковки (статус + тело), а внутренний заголовок
 * {@link ForwardingHeaders#HOPS} ограничивает длину цепочки пересылок.
 */
@Component
public class LeaderRequestForwarder {
    private static final Logger log = LoggerFactory.getLogger(LeaderRequestForwarder.class);
    private static final Pattern NODE_ID = Pattern.compile("^node-(\\d+)$");

    private final RestTemplate restTemplate;
    private final RaftState raftState;
    private final RaftProperties raftProperties;
    private final ClusterProperties clusterProperties;
    private final int serverPort;

    @Autowired
    public LeaderRequestForwarder(
            @Qualifier("clientForwardingRestTemplate") RestTemplate restTemplate,
            RaftState raftState,
            RaftProperties raftProperties,
            ClusterProperties clusterProperties,
            @Value("${server.port:8080}") int serverPort) {
        this.restTemplate = restTemplate;
        this.raftState = raftState;
        this.raftProperties = raftProperties;
        this.clusterProperties = clusterProperties;
        this.serverPort = serverPort;
    }

    /** Backward-compatible constructor for tests/local wiring without node URL map. */
    public LeaderRequestForwarder(RestTemplate restTemplate, RaftState raftState,
                                  RaftProperties raftProperties, int serverPort) {
        this(restTemplate, raftState, raftProperties, new ClusterProperties(), serverPort);
    }

    /**
     * Пересылает запрос лидеру и возвращает его ответ как есть.
     *
     * @param path        путь начиная с {@code /}, например {@code /query}
     * @param body        JSON-тело или {@code null}
     * @param queryParams query-параметры или {@code null}
     * @param hops        уже выполненное число пересылок (для исходящего запроса +1)
     */
    public ResponseEntity<String> forward(HttpMethod method, String path, Object body,
                                          MultiValueMap<String, String> queryParams, int hops) {
        String leaderId = raftState.snapshot().leaderId();
        String baseUrl = leaderBaseUrl(leaderId);
        URI uri = buildUri(baseUrl, path, queryParams);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setAccept(List.of(MediaType.APPLICATION_JSON));
        headers.set(ForwardingHeaders.HOPS, String.valueOf(hops + 1));
        HttpEntity<Object> entity = new HttpEntity<>(body, headers);

        log.info("forwarding request to leader method={} path={} leaderId={} hops={}",
                method, path, leaderId, hops + 1);
        try {
            ResponseEntity<String> response = restTemplate.exchange(uri, method, entity, String.class);
            return copyResponse(response.getStatusCode(), response.getBody());
        } catch (HttpStatusCodeException e) {
            // 4xx/5xx лидера (включая 422 и 503) должны дойти до клиента без изменений.
            return copyResponse(e.getStatusCode(), e.getResponseBodyAsString());
        } catch (RestClientException e) {
            throw new LeaderUnavailableException(
                    "leader request failed leaderId=" + leaderId + ": " + e.getMessage(), leaderId);
        }
    }

    /** URI запроса на текущем лидере (для redirect, без выполнения HTTP-запроса). */
    public URI leaderUri(String path, MultiValueMap<String, String> queryParams) {
        String leaderId = raftState.snapshot().leaderId();
        return buildUri(leaderBaseUrl(leaderId), path, queryParams);
    }

    private ResponseEntity<String> copyResponse(HttpStatusCode status, String body) {
        return ResponseEntity.status(status)
                .contentType(MediaType.APPLICATION_JSON)
                .body(body);
    }

    private URI buildUri(String baseUrl, String path, MultiValueMap<String, String> queryParams) {
        UriComponentsBuilder builder = UriComponentsBuilder.fromHttpUrl(baseUrl + path);
        if (queryParams != null && !queryParams.isEmpty()) {
            builder.queryParams(queryParams);
        }
        return builder.build().encode().toUri();
    }

    private String leaderBaseUrl(String leaderId) {
        if (leaderId == null || leaderId.isBlank()) {
            throw new LeaderUnavailableException("leader is unknown", leaderId);
        }
        String currentNodeId = raftProperties.getNodeId();
        if (leaderId.equals(currentNodeId)) {
            throw new LeaderUnavailableException(
                    "leader is the current node but role is not leader", leaderId);
        }

        Map<String, String> nodeUrls = clusterProperties == null ? Map.of() : clusterProperties.getNodeUrls();
        String configured = nodeUrls.get(leaderId);
        if (configured != null && !configured.isBlank()) {
            return configured.endsWith("/") ? configured.substring(0, configured.length() - 1) : configured;
        }

        int currentIndex = parseNodeIndex(currentNodeId, leaderId);
        int leaderIndex = parseNodeIndex(leaderId, leaderId);
        int basePort = serverPort - (currentIndex - 1);
        int leaderPort = basePort + leaderIndex - 1;
        if (leaderPort < 1 || leaderPort > 65535) {
            throw new LeaderUnavailableException(
                    "cannot resolve leader port leaderId=" + leaderId, leaderId);
        }
        return "http://localhost:" + leaderPort;
    }

    private int parseNodeIndex(String nodeId, String leaderId) {
        Matcher matcher = nodeId == null ? null : NODE_ID.matcher(nodeId);
        if (matcher == null || !matcher.matches()) {
            throw new LeaderUnavailableException(
                    "cannot resolve leader url: unsupported node id '" + nodeId + "'", leaderId);
        }
        return Integer.parseInt(matcher.group(1));
    }
}

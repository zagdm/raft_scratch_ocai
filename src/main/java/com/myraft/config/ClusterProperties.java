package com.myraft.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@ConfigurationProperties(prefix = "cluster")
public class ClusterProperties {
    private List<String> peers = new ArrayList<>();
    /**
     * Необязательное отображение nodeId -> базовый URL (например http://host:8080).
     * Используется для redirect/forwarding на лидера в multi-device конфигурации.
     * Если не задано, используется локальное соглашение node-N/localhost+port.
     */
    private Map<String, String> nodeUrls = new LinkedHashMap<>();

    public List<String> getPeers() {
        return peers;
    }

    public void setPeers(List<String> peers) {
        // Пустые/blank значения (например -Dcluster.peers=) не должны становиться пирами:
        // иначе кворум считается по несуществующему узлу.
        this.peers = peers == null
                ? new ArrayList<>()
                : peers.stream()
                        .filter(peer -> peer != null && !peer.isBlank())
                        .collect(Collectors.toCollection(ArrayList::new));
    }

    public Map<String, String> getNodeUrls() {
        return nodeUrls;
    }

    public void setNodeUrls(Map<String, String> nodeUrls) {
        this.nodeUrls = nodeUrls == null ? new LinkedHashMap<>() : new LinkedHashMap<>(nodeUrls);
    }
}

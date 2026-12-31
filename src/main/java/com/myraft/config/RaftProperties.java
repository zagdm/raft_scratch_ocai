package com.myraft.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.LinkedHashMap;
import java.util.Map;

@ConfigurationProperties(prefix = "raft")
public class RaftProperties {
    private String nodeId = "node-1";
    private int electionTimeoutMinMs = 2500;
    private int electionTimeoutMaxMs = 3500;
    private int heartbeatIntervalMs = 50;
    /** Максимум записей лога в одном AppendEntries/heartbeat (>=1). */
    private int replicationBatchSize = 500;
    private Storage storage = new Storage();

    public String getNodeId() {
        return nodeId;
    }

    public void setNodeId(String nodeId) {
        this.nodeId = nodeId;
    }

    public Storage getStorage() {
        return storage;
    }

    public void setStorage(Storage storage) {
        this.storage = storage;
    }

    public int getElectionTimeoutMinMs() {
        return electionTimeoutMinMs;
    }

    public void setElectionTimeoutMinMs(int electionTimeoutMinMs) {
        this.electionTimeoutMinMs = electionTimeoutMinMs;
    }

    public int getElectionTimeoutMaxMs() {
        return electionTimeoutMaxMs;
    }

    public void setElectionTimeoutMaxMs(int electionTimeoutMaxMs) {
        this.electionTimeoutMaxMs = electionTimeoutMaxMs;
    }

    public int getHeartbeatIntervalMs() {
        return heartbeatIntervalMs;
    }

    public void setHeartbeatIntervalMs(int heartbeatIntervalMs) {
        this.heartbeatIntervalMs = heartbeatIntervalMs;
    }

    public int getReplicationBatchSize() {
        return replicationBatchSize;
    }

    public void setReplicationBatchSize(int replicationBatchSize) {
        this.replicationBatchSize = replicationBatchSize;
    }

    public static class Storage {
        /** Provider key: e.g. "memory", "file". */
        private String type = "memory";
        /**
         * Provider-specific configuration (interpreted by the selected storage backend).
         * Keep secrets out of logs/process args; prefer environment variables.
         */
        private Map<String, String> conf = new LinkedHashMap<>();

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public Map<String, String> getConf() {
            return conf;
        }

        public void setConf(Map<String, String> conf) {
            this.conf = conf == null ? new LinkedHashMap<>() : new LinkedHashMap<>(conf);
        }
    }
}

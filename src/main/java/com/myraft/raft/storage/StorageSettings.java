package com.myraft.raft.storage;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Provider-neutral storage configuration passed to a storage backend.
 * The selected backend interprets {@code conf} (e.g. file.path, nfs.uri, secret).
 * Secrets should be supplied via environment/secret store, not process args; this
 * type redacts values in {@link #toString()}.
 */
public record StorageSettings(String type, Map<String, String> conf, String nodeId) {
    public StorageSettings {
        type = type == null ? "memory" : type;
        conf = conf == null ? Map.of() : Collections.unmodifiableMap(new LinkedHashMap<>(conf));
        nodeId = nodeId == null ? "" : nodeId;
    }

    public String get(String key) {
        return conf.get(key);
    }

    public String require(String key) {
        String value = conf.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("raft.storage.conf." + key + " is required for storage type '" + type + "'");
        }
        return value;
    }

    @Override
    public String toString() {
        return "StorageSettings[type=" + type + ", nodeId=" + nodeId + ", confKeys=" + conf.keySet() + "]";
    }
}

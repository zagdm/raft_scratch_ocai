package com.myraft.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.myraft.raft.storage.RaftStorage;
import com.myraft.raft.storage.RaftStorageProvider;
import com.myraft.raft.storage.StorageSettings;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;
import java.util.Locale;

/**
 * Selects a {@link RaftStorage} backend from {@code raft.storage.*}.
 * The selected provider interprets {@code raft.storage.conf}; core Raft code depends
 * only on {@link RaftStorage}.
 */
@Configuration
public class StorageConfig {
    private static final Logger log = LoggerFactory.getLogger(StorageConfig.class);

    @Bean
    public RaftStorage raftStorage(RaftProperties properties, ObjectMapper objectMapper, List<RaftStorageProvider> providers) {
        RaftProperties.Storage storage = properties.getStorage();
        String type = storage.getType() == null ? "memory" : storage.getType().trim().toLowerCase(Locale.ROOT);
        StorageSettings settings = new StorageSettings(type, storage.getConf(), properties.getNodeId());
        RaftStorageProvider provider = providers.stream()
                .filter(p -> p.type().equalsIgnoreCase(type))
                .findFirst()
                .orElseThrow(() -> new IllegalArgumentException("Unknown raft.storage.type='" + type
                        + "'. Known types: " + providers.stream().map(RaftStorageProvider::type).sorted().toList()));
        log.info("raft storage selected type={} nodeId={} confKeys={}", type, properties.getNodeId(), settings.conf().keySet());
        return provider.create(settings, objectMapper);
    }
}

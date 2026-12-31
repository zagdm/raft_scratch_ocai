package com.myraft.raft.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

@Component
public class InMemoryRaftStorageProvider implements RaftStorageProvider {
    @Override
    public String type() {
        return "memory";
    }

    @Override
    public RaftStorage create(StorageSettings settings, ObjectMapper objectMapper) {
        return new InMemoryRaftStorage();
    }
}

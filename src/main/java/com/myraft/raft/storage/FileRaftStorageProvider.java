package com.myraft.raft.storage;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Component;

import java.nio.file.Path;

@Component
public class FileRaftStorageProvider implements RaftStorageProvider {
    @Override
    public String type() {
        return "file";
    }

    @Override
    public RaftStorage create(StorageSettings settings, ObjectMapper objectMapper) {
        String path = settings.require("path");
        return new FileRaftStorage(Path.of(path), objectMapper);
    }
}

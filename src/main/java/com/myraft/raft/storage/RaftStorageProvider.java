package com.myraft.raft.storage;

import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Factory for a {@link RaftStorage} backend. Implementations interpret
 * {@link StorageSettings#conf()} themselves, so new backends (file/NFS/...) can be
 * added without changing Raft core.
 */
public interface RaftStorageProvider {
    /** Configuration key matched against {@code raft.storage.type}. */
    String type();

    RaftStorage create(StorageSettings settings, ObjectMapper objectMapper);
}

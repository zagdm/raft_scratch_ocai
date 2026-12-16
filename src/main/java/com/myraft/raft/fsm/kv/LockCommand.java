package com.myraft.raft.fsm.kv;

import com.myraft.raft.fsm.Command;

/**
 * Захват/продление lease-блокировки. expiresAtEpochMs вычисляется лидером до append,
 * чтобы все реплики применяли детерминированную команду.
 */
public record LockCommand(String key, String ownerId, double ttlSeconds, long expiresAtEpochMs) implements Command {

    public LockCommand {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("key must not be blank");
        }
        if (ownerId == null || ownerId.isBlank()) {
            throw new IllegalArgumentException("ownerId must not be blank");
        }
        if (ttlSeconds <= 0) {
            throw new IllegalArgumentException("ttlSeconds must be positive");
        }
    }
}

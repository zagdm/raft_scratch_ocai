package com.myraft.raft.fsm.kv;

import com.myraft.raft.fsm.Command;

/**
 * Освобождение lease-блокировки владельцем.
 * commandEpochMs фиксируется лидером для детерминированной проверки expiry на всех репликах.
 */
public record ReleaseCommand(String key, String ownerId, long commandEpochMs) implements Command {

    public ReleaseCommand {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("key must not be blank");
        }
        if (ownerId == null || ownerId.isBlank()) {
            throw new IllegalArgumentException("ownerId must not be blank");
        }
    }
}

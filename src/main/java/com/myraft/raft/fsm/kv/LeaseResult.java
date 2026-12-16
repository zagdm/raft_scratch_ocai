package com.myraft.raft.fsm.kv;

/** Результат применения lock/release команды. */
public record LeaseResult(Status status) {
    public enum Status {
        ACQUIRED,
        RENEWED,
        RELEASED,
        LEASE_HELD,
        OWNER_RETIRED,
        LEASE_CHANGED
    }
}

package com.myraft.raft.storage;

public class InMemoryRaftStorage implements RaftStorage {
    private volatile PersistedState state = PersistedState.EMPTY;

    @Override
    public synchronized PersistedState load() {
        return state;
    }

    @Override
    public synchronized void persist(PersistedState state) {
        this.state = state;
    }
}

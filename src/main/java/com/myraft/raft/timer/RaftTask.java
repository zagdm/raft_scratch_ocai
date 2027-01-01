package com.myraft.raft.timer;

public interface RaftTask {
    void cancel();

    boolean isCancelled();
}

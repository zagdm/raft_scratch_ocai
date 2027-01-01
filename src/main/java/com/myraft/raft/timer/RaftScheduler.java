package com.myraft.raft.timer;

/**
 * Minimal scheduler seam for Raft timers. Production uses real delayed execution;
 * simulator tests can advance virtual time deterministically.
 */
public interface RaftScheduler {
    RaftTask schedule(Runnable command, long delayMs);

    RaftTask scheduleFixedDelay(Runnable command, long initialDelayMs, long delayMs);

    long nowMs();

    default void shutdown() {
    }
}

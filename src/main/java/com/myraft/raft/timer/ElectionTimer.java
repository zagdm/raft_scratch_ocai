package com.myraft.raft.timer;

import com.myraft.config.RaftProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class ElectionTimer {
    private static final Logger log = LoggerFactory.getLogger(ElectionTimer.class);
    private final RaftProperties raftProperties;
    private final RaftScheduler scheduler;
    private final Object lock = new Object();
    private final AtomicLong epoch = new AtomicLong(0);
    private volatile long currentEpoch = -1;
    private RaftTask scheduledTask;
    private volatile Runnable timeoutCallback;
    private final AtomicBoolean running = new AtomicBoolean(false);

    @org.springframework.beans.factory.annotation.Autowired
    public ElectionTimer(RaftProperties raftProperties, RaftScheduler scheduler) {
        this.raftProperties = raftProperties;
        this.scheduler = scheduler;
    }

    /** Convenience for tests that don't care about scheduler. */
    public ElectionTimer(RaftProperties raftProperties) {
        this(raftProperties, new RealTimeRaftScheduler());
    }

    public void setTimeoutCallback(Runnable timeoutCallback) {
        synchronized (lock) {
            this.timeoutCallback = timeoutCallback;
        }
    }

    public void start() {
        synchronized (lock) {
            running.set(true);
            resetInternalLocked();
        }
    }

    public void reset() {
        synchronized (lock) {
            resetInternalLocked();
        }
    }

    private void resetInternalLocked() {
        Runnable cb = timeoutCallback;
        if (cb == null) {
            return;
        }
        long nextEpoch = epoch.incrementAndGet();
        currentEpoch = nextEpoch;

        if (scheduledTask != null) {
            scheduledTask.cancel();
        }

        int min = raftProperties.getElectionTimeoutMinMs();
        int max = raftProperties.getElectionTimeoutMaxMs();
        int timeout = nextTimeoutMs(min, max);
        log.trace("election timer reset timeoutMs={} epoch={}", timeout, nextEpoch);

        final long scheduledEpoch = nextEpoch;
        scheduledTask = scheduler.schedule(() -> onTimeout(scheduledEpoch), timeout);
    }

    protected int nextTimeoutMs(int min, int max) {
        return min + ThreadLocalRandom.current().nextInt(Math.max(1, max - min + 1));
    }

    private void onTimeout(long scheduledEpoch) {
        Runnable cb;
        synchronized (lock) {
            if (scheduledEpoch != currentEpoch) {
                log.trace("raft.election.timeout.ignored epoch={} currentEpoch={}", scheduledEpoch, currentEpoch);
                return;
            }
            cb = timeoutCallback;
        }
        if (cb == null) {
            return;
        }
        // Сам факт таймаута логирует RaftNode.onElectionTimeout: на этом потоке
        // нет MDC (node/term/role), поэтому лог здесь был бы без контекста.
        cb.run();
    }

    public void stop() {
        synchronized (lock) {
            running.set(false);
            if (scheduledTask != null && !scheduledTask.isCancelled()) {
                scheduledTask.cancel();
            }
            scheduledTask = null;
            currentEpoch = epoch.incrementAndGet();
        }
    }
}

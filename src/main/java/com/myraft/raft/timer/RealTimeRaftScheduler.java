package com.myraft.raft.timer;

import org.springframework.stereotype.Component;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

@Component
public class RealTimeRaftScheduler implements RaftScheduler {
    private static final AtomicInteger SEQ = new AtomicInteger();

    private final ScheduledExecutorService executor = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "raft-scheduler-" + SEQ.incrementAndGet());
        t.setDaemon(true);
        return t;
    });

    @Override
    public RaftTask schedule(Runnable command, long delayMs) {
        ScheduledFuture<?> future = executor.schedule(command, Math.max(0, delayMs), TimeUnit.MILLISECONDS);
        return wrap(future);
    }

    @Override
    public RaftTask scheduleFixedDelay(Runnable command, long initialDelayMs, long delayMs) {
        ScheduledFuture<?> future = executor.scheduleWithFixedDelay(command,
                Math.max(0, initialDelayMs), Math.max(1, delayMs), TimeUnit.MILLISECONDS);
        return wrap(future);
    }

    @Override
    public long nowMs() {
        return System.currentTimeMillis();
    }

    @Override
    public void shutdown() {
        executor.shutdownNow();
    }

    private static RaftTask wrap(ScheduledFuture<?> future) {
        return new RaftTask() {
            @Override
            public void cancel() {
                future.cancel(false);
            }

            @Override
            public boolean isCancelled() {
                return future.isCancelled();
            }
        };
    }
}

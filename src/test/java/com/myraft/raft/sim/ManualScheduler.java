package com.myraft.raft.sim;

import com.myraft.raft.timer.RaftScheduler;
import com.myraft.raft.timer.RaftTask;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

/**
 * Deterministic scheduler for tests: tasks run only when {@link #advance(long)} reaches them.
 */
public final class ManualScheduler implements RaftScheduler {
    private static final class Scheduled {
        final long dueMs;
        final long periodMs; // <=0 one-shot
        final Runnable command;
        final Task task;
        final long seq;

        Scheduled(long dueMs, long periodMs, Runnable command, Task task, long seq) {
            this.dueMs = dueMs;
            this.periodMs = periodMs;
            this.command = command;
            this.task = task;
            this.seq = seq;
        }
    }

    private static final class Task implements RaftTask {
        volatile boolean cancelled;

        @Override
        public void cancel() {
            cancelled = true;
        }

        @Override
        public boolean isCancelled() {
            return cancelled;
        }
    }

    private final PriorityQueue<Scheduled> queue = new PriorityQueue<>(
            Comparator.comparingLong((Scheduled s) -> s.dueMs).thenComparingLong(s -> s.seq));
    private long nowMs;
    private long seq;

    @Override
    public synchronized RaftTask schedule(Runnable command, long delayMs) {
        Task task = new Task();
        queue.add(new Scheduled(nowMs + Math.max(0, delayMs), 0, command, task, seq++));
        return task;
    }

    @Override
    public synchronized RaftTask scheduleFixedDelay(Runnable command, long initialDelayMs, long delayMs) {
        Task task = new Task();
        queue.add(new Scheduled(nowMs + Math.max(0, initialDelayMs), Math.max(1, delayMs), command, task, seq++));
        return task;
    }

    @Override
    public synchronized long nowMs() {
        return nowMs;
    }

    /** Advances virtual time and runs due tasks in due order. */
    public void advance(long ms) {
        if (ms < 0) throw new IllegalArgumentException("ms < 0");
        long target = nowMs() + ms;
        while (true) {
            Scheduled next;
            synchronized (this) {
                next = queue.peek();
                if (next == null || next.dueMs > target) {
                    nowMs = target;
                    return;
                }
                queue.poll();
                if (next.task.cancelled) {
                    continue;
                }
                nowMs = next.dueMs;
            }
            // Run outside lock so task can schedule/cancel.
            next.command.run();
            synchronized (this) {
                if (!next.task.cancelled && next.periodMs > 0) {
                    queue.add(new Scheduled(nowMs + next.periodMs, next.periodMs, next.command, next.task, seq++));
                }
            }
        }
    }

    public synchronized int pendingCount() {
        int n = 0;
        for (Scheduled s : queue) if (!s.task.cancelled) n++;
        return n;
    }
}

package com.myraft.raft.sim;

import com.fasterxml.jackson.databind.node.TextNode;
import com.myraft.raft.fsm.kv.PutCommand;
import com.myraft.raft.model.NodeRole;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Deterministic simulator scenarios.
 *
 * <p>Uses real RaftNode + real BoundedRaftTransport overflow policy + simulated
 * PeerRpc delivery, with manual virtual time (scheduler) for elections/heartbeats.
 */
class RaftNetworkSimulatorTest {

    /**
     * Regression for large-value replication fix:
     * while a non-empty AppendEntries batch is in flight (slow/large transfer),
     * leader must keep sending empty heartbeats so follower election timer does not fire.
     *
     * <p>Old broken behavior (no heartbeat substitution / duplicate suppression only in transport)
     * would send no heartbeat during the held batch and follower would start election.
     */
    @Test
    void heartbeatPreventsElectionDuringSlowLargeAppendReplication() {
        try (RaftSimCluster c = new RaftSimCluster(3, 500, 150, 150, 50)) {
            // Deterministic leader: node-1 times out first.
            c.node("node-1").timer.setFixedTimeoutMs(100);
            c.node("node-2").timer.setFixedTimeoutMs(300);
            c.node("node-3").timer.setFixedTimeoutMs(300);
            c.initAll();

            // Election timeout for node-1 only.
            c.advanceTimeStepped(100, 10);
            assertEquals(NodeRole.LEADER, c.node("node-1").state.getRole(),
                    "node-1 should win election after its shorter timeout");

            // Settle initial no-op replication.
            c.advanceTimeStepped(100, 10);

            // Simulate slow large-value transfer to node-3: hold non-empty appends only.
            c.network().hold("node-1", "node-3", SimulatedNetwork.Message::isNonEmptyAppend);
            c.network().pass("node-1", "node-2");

            long before = c.network().sentMessages().size();
            long idx = c.node("node-1").node.appendUserCommand(new PutCommand("big", TextNode.valueOf("payload")));
            assertTrue(idx > 0);

            // Advance well past several heartbeat intervals and past follower election timeout.
            // Heartbeats must keep node-3 follower alive while its non-empty batch is still in flight.
            c.advanceTimeStepped(500, 10);

            long nonEmptyTo3 = c.network().sentMessages().stream().skip(before)
                    .filter(m -> m.from().equals("node-1") && m.to().equals("node-3") && m.isNonEmptyAppend())
                    .count();
            long heartbeatsTo3 = c.network().sentMessages().stream().skip(before)
                    .filter(m -> m.from().equals("node-1") && m.to().equals("node-3") && m.isHeartbeat())
                    .count();

            assertEquals(1, nonEmptyTo3,
                    "non-empty AppendEntries must be single-flight per peer during slow large transfer");
            assertTrue(heartbeatsTo3 >= 2,
                    "leader must keep sending heartbeats while large non-empty batch is in flight, got " + heartbeatsTo3);

            assertEquals(NodeRole.FOLLOWER, c.node("node-3").state.getRole(),
                    "slow follower must not start election when heartbeats are delivered");
            assertEquals(1, c.node("node-3").state.getCurrentTerm(),
                    "slow follower term must not bump due to spurious election");

            assertTrue(c.node("node-1").state.getCommitIndex() >= idx,
                    "leader must commit via majority even when one follower is slow");
            assertTrue(c.node("node-2").state.getLastApplied() >= idx);
            assertTrue(c.node("node-3").state.getLastApplied() < idx,
                    "held large batch must not be applied on slow follower before release");

            // Release slow delivery and let follower catch up.
            c.network().releaseHeld(m -> m.from().equals("node-1") && m.to().equals("node-3") && m.isNonEmptyAppend());
            c.advanceTimeStepped(200, 10);

            assertEquals(NodeRole.FOLLOWER, c.node("node-3").state.getRole());
            assertTrue(c.node("node-3").state.getLastApplied() >= idx,
                    "slow follower must catch up after large batch is released");
            assertEquals(c.node("node-1").state.getCommitIndex(), c.node("node-3").state.getCommitIndex());
        }
    }

    /**
     * Regression for response-handling during heartbeat substitution:
     * heartbeat ACK must not be treated as replication of the held non-empty batch.
     *
     * <p>We hold the first non-empty batch, then fail it (never delivered). Leader must
     * resend the actual entry later; if heartbeat response had falsely advanced matchIndex/nextIndex,
     * leader would stop resending and follower would stay behind.
     */
    @Test
    void heartbeatAckDoesNotMaskLostLargeBatch() {
        try (RaftSimCluster c = new RaftSimCluster(3, 500, 150, 150, 50)) {
            c.node("node-1").timer.setFixedTimeoutMs(100);
            c.node("node-2").timer.setFixedTimeoutMs(300);
            c.node("node-3").timer.setFixedTimeoutMs(300);
            c.initAll();
            c.advanceTimeStepped(100, 10);
            assertTrue(c.node("node-1").isLeader());
            c.advanceTimeStepped(100, 10);

            c.network().hold("node-1", "node-3", SimulatedNetwork.Message::isNonEmptyAppend);
            long idx = c.node("node-1").node.appendUserCommand(new PutCommand("k", TextNode.valueOf("v")));
            assertTrue(idx > 0);

            // Let heartbeats flow while batch is held.
            c.advanceTimeStepped(200, 10);
            assertTrue(c.network().countSent(m -> m.to().equals("node-3") && m.isHeartbeat()) >= 1);

            // The large batch is lost (timeout/drop after being in flight), not delivered.
            int failed = c.network().failHeld(m -> m.from().equals("node-1") && m.to().equals("node-3") && m.isNonEmptyAppend());
            assertTrue(failed >= 1, "held batch should be failed to simulate lost/timeout delivery");

            // Allow normal delivery again; leader must resend actual entry.
            c.network().pass("node-1", "node-3");
            c.advanceTimeStepped(300, 10);

            assertTrue(c.node("node-3").state.getLastApplied() >= idx,
                    "leader must resend lost non-empty batch; heartbeat ACK must not advance replication state falsely");
            assertEquals(c.node("node-1").state.lastLogIndex(), c.node("node-3").state.lastLogIndex());
            assertEquals(c.node("node-1").state.getCommitIndex(), c.node("node-3").state.getCommitIndex());
        }
    }

    /**
     * Regression/overflow: bounded heartbeat policy must not accumulate unbounded in-flight
     * heartbeats to a dead peer while large batch is stuck.
     */
    @Test
    void heartbeatInFlightIsBoundedDuringStuckLargeBatch() {
        try (RaftSimCluster c = new RaftSimCluster(3, 500, 150, 150, 50)) {
            c.node("node-1").timer.setFixedTimeoutMs(100);
            c.node("node-2").timer.setFixedTimeoutMs(300);
            c.node("node-3").timer.setFixedTimeoutMs(300);
            c.initAll();
            c.advanceTimeStepped(100, 10);
            assertTrue(c.node("node-1").isLeader());
            c.advanceTimeStepped(100, 10);

            // Everything to node-3 is stuck in flight (dead/slow peer).
            c.network().hold("node-1", "node-3", m -> true);
            c.network().pass("node-1", "node-2");

            long before = c.network().sentMessages().size();
            c.node("node-1").node.appendUserCommand(new PutCommand("k", TextNode.valueOf("v")));

            // Many heartbeat intervals pass while peer is dead.
            c.advanceTimeStepped(1000, 10);

            long nonEmptyTo3 = c.network().sentMessages().stream().skip(before)
                    .filter(m -> m.from().equals("node-1") && m.to().equals("node-3") && m.isNonEmptyAppend()).count();
            long heartbeatsTo3 = c.network().sentMessages().stream().skip(before)
                    .filter(m -> m.from().equals("node-1") && m.to().equals("node-3") && m.isHeartbeat()).count();

            assertEquals(1, nonEmptyTo3, "non-empty batch must not be duplicated");
            assertTrue(heartbeatsTo3 >= 1, "at least one heartbeat should be attempted");
            assertTrue(heartbeatsTo3 <= 3,
                    "empty heartbeats in flight must be bounded (max 3 per peer), got " + heartbeatsTo3);
        }
    }

    /** Stand-like scenario: partitioned leader cannot commit, after heal followers catch up. */
    @Test
    void partitionBlocksCommitThenHealAllowsReplication() {
        try (RaftSimCluster c = new RaftSimCluster(3, 500, 150, 150, 50)) {
            c.node("node-1").timer.setFixedTimeoutMs(100);
            c.node("node-2").timer.setFixedTimeoutMs(300);
            c.node("node-3").timer.setFixedTimeoutMs(300);
            c.initAll();
            c.advanceTimeStepped(100, 10);
            assertEquals(NodeRole.LEADER, c.node("node-1").state.getRole());
            c.advanceTimeStepped(100, 10);

            c.network().partition("node-1", "node-2");
            c.network().partition("node-1", "node-3");

            long idx = c.node("node-1").node.appendUserCommand(new PutCommand("p", TextNode.valueOf("1")));
            assertTrue(idx > 0);
            c.advanceTimeStepped(200, 10);

            assertTrue(c.node("node-1").state.getCommitIndex() < idx,
                    "leader must not commit without majority");

            c.network().heal("node-1", "node-2");
            c.network().heal("node-1", "node-3");
            c.advanceTimeStepped(300, 10);

            assertTrue(c.node("node-1").state.getCommitIndex() >= idx);
            assertTrue(c.node("node-2").state.getLastApplied() >= idx);
            assertTrue(c.node("node-3").state.getLastApplied() >= idx);
        }
    }

    /**
     * Stand-like scenario: each node becomes leader in turn (partition old leader away,
     * elect next node in majority, heal), then cluster works normally.
     */
    @Test
    void leadershipRotatesAcrossAllNodesAndClusterKeepsWorking() {
        try (RaftSimCluster c = new RaftSimCluster(3, 500, 100, 100, 50)) {
            // node-1 initial leader.
            c.node("node-1").timer.setFixedTimeoutMs(80);
            c.node("node-2").timer.setFixedTimeoutMs(200);
            c.node("node-3").timer.setFixedTimeoutMs(200);
            c.initAll();
            c.advanceTimeStepped(90, 10);
            assertTrue(c.node("node-1").isLeader(), "node-1 should be initial leader");

            // Rotate leadership node-1 -> node-2 -> node-3.
            String[] order = {"node-1", "node-2", "node-3", "node-1"};
            for (int i = 0; i < order.length - 1; i++) {
                String current = order[i];
                String next = order[i + 1];
                String third = c.ids().stream().filter(id -> !id.equals(current) && !id.equals(next)).findFirst().orElseThrow();

                assertTrue(c.node(current).isLeader(), "expected leader before rotation: " + current);

                // Isolate current leader.
                c.network().partition(current, next);
                c.network().partition(current, third);

                // Make next node win in majority.
                c.node(next).timer.setFixedTimeoutMs(80);
                c.node(third).timer.setFixedTimeoutMs(200);
                c.node(next).timer.reset();
                c.node(third).timer.reset();
                c.advanceTimeStepped(150, 10);

                assertTrue(c.node(next).isLeader(), "expected new leader: " + next);
                assertEquals(NodeRole.LEADER, c.node(current).state.getRole(),
                        "isolated old leader stays leader until it sees higher term: " + current);

                // Heal old leader; it must step down.
                c.network().heal(current, next);
                c.network().heal(current, third);
                c.advanceTimeStepped(200, 10);

                assertEquals(NodeRole.FOLLOWER, c.node(current).state.getRole(),
                        "old leader must step down after heal: " + current);
                assertTrue(c.node(current).state.getCurrentTerm() >= c.node(next).state.getCurrentTerm());
                assertEquals(next, c.node(current).state.getLeaderId());
                assertTrue(c.node(next).isLeader(), "next leader should remain leader after heal: " + next);
            }

            // After full rotation, cluster should work normally.
            SimulatedNetwork net = c.network();
            net.pass("node-1", "node-2"); net.pass("node-2", "node-1");
            net.pass("node-1", "node-3"); net.pass("node-3", "node-1");
            net.pass("node-2", "node-3"); net.pass("node-3", "node-2");
            c.advanceTimeStepped(200, 10);

            RaftSimCluster.SimNode leader = c.leaderOrNull();
            assertNotNull(leader, "cluster must have a leader after rotation");

            long idx = leader.node.appendUserCommand(new PutCommand("after-rotation", TextNode.valueOf("ok")));
            assertTrue(idx > 0);
            c.advanceTimeStepped(300, 10);

            for (RaftSimCluster.SimNode n : c.nodes()) {
                assertTrue(n.state.getLastApplied() >= idx, "node did not apply after rotation: " + n.id);
            }
            long leaderTerm = leader.state.getCurrentTerm();
            for (RaftSimCluster.SimNode n : c.nodes()) {
                assertEquals(leaderTerm, n.state.getCurrentTerm(), "term diverged on " + n.id);
            }
        }
    }
}

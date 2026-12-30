package com.myraft.raft.fsm.kv;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.NullNode;
import com.myraft.raft.fsm.ApplyResult;
import com.myraft.raft.fsm.Command;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

class KvStateMachineTest {

    private static final JsonNodeFactory JSON = JsonNodeFactory.instance;

    @Test
    void putReturnsPreviousAndNewValueWithIndex() {
        KvStateMachine sm = new KvStateMachine();

        ApplyResult<Object> first = sm.apply(1, new PutCommand("k", JSON.textNode("v1")));
        assertEquals(JSON.textNode("v1"), first.value());
        assertEquals(JSON.textNode("v1"), sm.get("k"));
        assertNull(first.previousValue());
        assertEquals(1, first.index());

        ApplyResult<Object> second = sm.apply(2, new PutCommand("k", JSON.numberNode(42)));
        assertEquals(JSON.textNode("v1"), second.previousValue());
        assertEquals(JSON.numberNode(42), second.value());
        assertEquals(JSON.numberNode(42), sm.get("k"));
        assertEquals(2, second.index());
    }

    @Test
    void supportsAllJsonValueTypes() {
        KvStateMachine sm = new KvStateMachine();
        List<JsonNode> values = List.of(
                JSON.textNode("string"),
                JSON.numberNode(7),
                JSON.arrayNode().add(1).add("two"),
                JSON.objectNode().put("nested", true),
                JSON.nullNode());

        for (int i = 0; i < values.size(); i++) {
            long index = i + 1L;
            ApplyResult<Object> result = sm.apply(index, new PutCommand("key-" + i, values.get(i)));
            assertEquals(values.get(i), result.value(), "value type at index " + index);
            assertEquals(values.get(i), sm.get("key-" + i));
        }
    }

    @Test
    void javaNullValueIsStoredAsJsonNull() {
        PutCommand command = new PutCommand("k", null);

        assertEquals(NullNode.instance, command.value());
    }

    @Test
    void sameCommandSequenceProducesSameResults() {
        List<Command> sequence = List.of(
                new PutCommand("a", JSON.textNode("1")),
                new PutCommand("b", JSON.numberNode(2)),
                new PutCommand("a", JSON.textNode("3")));
        KvStateMachine first = new KvStateMachine();
        KvStateMachine second = new KvStateMachine();
        List<ApplyResult<Object>> firstResults = applyAll(first, sequence);
        List<ApplyResult<Object>> secondResults = applyAll(second, sequence);

        assertEquals(firstResults, secondResults);
        assertEquals(JSON.textNode("3"), first.get("a"));
        assertEquals(JSON.textNode("3"), second.get("a"));
    }

    @Test
    void rejectsUnknownCommandType() {
        KvStateMachine sm = new KvStateMachine();
        Command unknown = new Command() { };

        assertThrows(IllegalArgumentException.class, () -> sm.apply(1, unknown));
    }

    @Test
    void casReplacesOnlyWhenExpectedMatches() {
        KvStateMachine sm = new KvStateMachine();
        sm.apply(1, new PutCommand("k", JSON.textNode("v1")));

        ApplyResult<Object> ok = sm.apply(2, new CasCommand("k", JSON.textNode("v1"), JSON.textNode("v2")));
        CasResult okResult = (CasResult) ok.value();
        assertEquals(CasResult.Status.OK, okResult.status());
        assertEquals(JSON.textNode("v2"), sm.get("k"));

        ApplyResult<Object> mismatch = sm.apply(3, new CasCommand("k", JSON.textNode("v1"), JSON.textNode("v3")));
        CasResult mismatchResult = (CasResult) mismatch.value();
        assertEquals(CasResult.Status.MISMATCH, mismatchResult.status());
        assertEquals(JSON.textNode("v2"), sm.get("k"));
    }

    @Test
    void casMissingKeyAndNullSemantics() {
        KvStateMachine sm = new KvStateMachine();

        ApplyResult<Object> missing = sm.apply(1, new CasCommand("absent", JSON.textNode("x"), JSON.textNode("y")));
        assertEquals(CasResult.Status.NOT_FOUND, ((CasResult) missing.value()).status());

        sm.apply(2, new PutCommand("nil", null));
        ApplyResult<Object> nullMatch = sm.apply(3, new CasCommand("nil", JSON.nullNode(), JSON.numberNode(1)));
        assertEquals(CasResult.Status.OK, ((CasResult) nullMatch.value()).status());
        assertEquals(JSON.numberNode(1), sm.get("nil"));
    }

    @Test
    void leaseExpiryMakesOwnerRetiredAndAllowsNewOwner() {
        KvStateMachine sm = new KvStateMachine();

        LeaseResult acquired = (LeaseResult) sm.apply(1, new LockCommand("res", "o1", 10, 11_000)).value();
        assertEquals(LeaseResult.Status.ACQUIRED, acquired.status());

        // same owner after expiry -> retired
        LeaseResult retired = (LeaseResult) sm.apply(2, new LockCommand("res", "o1", 10, 31_000)).value();
        assertEquals(LeaseResult.Status.OWNER_RETIRED, retired.status());

        // different owner after expiry -> acquire
        LeaseResult acquired2 = (LeaseResult) sm.apply(3, new LockCommand("res", "o2", 10, 31_000)).value();
        assertEquals(LeaseResult.Status.ACQUIRED, acquired2.status());
    }

    @Test
    void releaseByForeignOrFormerOwnerReturnsOwnerRetired() {
        KvStateMachine sm = new KvStateMachine();

        sm.apply(1, new LockCommand("res", "o1", 10, 11_000));
        // Посторонний владелец никогда не держал аренду -> owner_retired.
        assertEquals(LeaseResult.Status.OWNER_RETIRED,
                ((LeaseResult) sm.apply(2, new ReleaseCommand("res", "stranger", 11_500)).value()).status());

        // Старый владелец после истечения и перехвата ключа другим -> owner_retired.
        sm.apply(3, new LockCommand("res", "o2", 10, 21_000));
        assertEquals(LeaseResult.Status.OWNER_RETIRED,
                ((LeaseResult) sm.apply(4, new ReleaseCommand("res", "o1", 11_500)).value()).status());
        assertEquals(LeaseResult.Status.RELEASED,
                ((LeaseResult) sm.apply(5, new ReleaseCommand("res", "o2", 11_500)).value()).status());
    }

    private static List<ApplyResult<Object>> applyAll(KvStateMachine sm, List<Command> commands) {
        List<ApplyResult<Object>> results = new ArrayList<>();
        for (int i = 0; i < commands.size(); i++) {
            results.add(sm.apply(i + 1L, commands.get(i)));
        }
        return results;
    }
}

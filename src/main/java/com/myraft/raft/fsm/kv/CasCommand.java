package com.myraft.raft.fsm.kv;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.myraft.raft.fsm.Command;

/**
 * Атомарное compare-and-swap для KV: заменить значение, только если текущее равно expected.
 */
public record CasCommand(String key, JsonNode expected, JsonNode newValue) implements Command {

    public CasCommand {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("key must not be blank");
        }
        expected = expected == null ? NullNode.instance : expected;
        newValue = newValue == null ? NullNode.instance : newValue;
    }
}

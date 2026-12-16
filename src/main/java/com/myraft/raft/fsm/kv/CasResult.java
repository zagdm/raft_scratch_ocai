package com.myraft.raft.fsm.kv;

import com.fasterxml.jackson.databind.JsonNode;

/** Результат CAS, возвращаемый state machine внутри ApplyResult. */
public record CasResult(Status status, JsonNode previous, JsonNode current) {
    public enum Status {
        OK,
        NOT_FOUND,
        MISMATCH
    }
}

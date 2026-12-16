package com.myraft.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

/**
 * Вход client API для CAS: expected и new обязательны и могут быть JSON null.
 */
public class HashtableCASInput {
    private JsonNode key;
    private JsonNode expected;
    @JsonProperty("new")
    private JsonNode newValue;

    public HashtableCASInput() {
    }

    public HashtableCASInput(JsonNode key, JsonNode expected, JsonNode newValue) {
        this.key = key;
        this.expected = expected;
        this.newValue = newValue;
    }

    public JsonNode getKey() {
        return key;
    }

    public void setKey(JsonNode key) {
        this.key = key;
    }

    public JsonNode getExpected() {
        return expected;
    }

    public void setExpected(JsonNode expected) {
        this.expected = expected;
    }

    @JsonProperty("new")
    public JsonNode getNewValue() {
        return newValue;
    }

    @JsonProperty("new")
    public void setNewValue(JsonNode newValue) {
        this.newValue = newValue;
    }
}

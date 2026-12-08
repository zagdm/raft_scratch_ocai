package com.myraft.api.dto;

import com.fasterxml.jackson.databind.JsonNode;

/** Ответ на чтение ключа и элемент списка пользовательского лога. */
public class HashtablePostOutput {
    private String key;
    private JsonNode value;

    public HashtablePostOutput() {
    }

    public HashtablePostOutput(String key, JsonNode value) {
        this.key = key;
        this.value = value;
    }

    public String getKey() {
        return key;
    }

    public void setKey(String key) {
        this.key = key;
    }

    public JsonNode getValue() {
        return value;
    }

    public void setValue(JsonNode value) {
        this.value = value;
    }
}

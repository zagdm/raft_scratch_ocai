package com.myraft.api.dto;

import com.fasterxml.jackson.databind.JsonNode;

/**
 * Вход клиентского API для записи значения в хэш-таблицу.
 * <p>
 * {@code key} и {@code value} держим как {@link JsonNode}, чтобы отличать отсутствующее
 * поле от явного JSON {@code null} и не терять исходный тип значения.
 */
public class HashtablePostInput {
    private JsonNode key;
    private JsonNode value;

    public HashtablePostInput() {
    }

    public HashtablePostInput(JsonNode key, JsonNode value) {
        this.key = key;
        this.value = value;
    }

    public JsonNode getKey() {
        return key;
    }

    public void setKey(JsonNode key) {
        this.key = key;
    }

    public JsonNode getValue() {
        return value;
    }

    public void setValue(JsonNode value) {
        this.value = value;
    }
}

package com.myraft.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;

/** Вход client API для захвата/продления lease-блокировки. */
public class LockInput {
    private JsonNode key;
    @JsonProperty("owner_id")
    private JsonNode ownerId;
    private JsonNode ttl;

    public LockInput() {
    }

    public JsonNode getKey() { return key; }
    public void setKey(JsonNode key) { this.key = key; }

    @JsonProperty("owner_id")
    public JsonNode getOwnerId() { return ownerId; }
    @JsonProperty("owner_id")
    public void setOwnerId(JsonNode ownerId) { this.ownerId = ownerId; }

    public JsonNode getTtl() { return ttl; }
    public void setTtl(JsonNode ttl) { this.ttl = ttl; }
}

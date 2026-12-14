package com.myraft.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;

/** Ответ на успешную запись: индекс применённой операции в логе лидера. */
public class HashtableWriteOutput {
    @JsonProperty("leader_log_index")
    private long leaderLogIndex;

    public HashtableWriteOutput() {
    }

    public HashtableWriteOutput(long leaderLogIndex) {
        this.leaderLogIndex = leaderLogIndex;
    }

    @JsonProperty("leader_log_index")
    public long getLeaderLogIndex() {
        return leaderLogIndex;
    }

    @JsonProperty("leader_log_index")
    public void setLeaderLogIndex(long leaderLogIndex) {
        this.leaderLogIndex = leaderLogIndex;
    }
}

package com.myraft.api.dto;

import com.myraft.raft.fsm.Command;

/** Сырая пользовательская запись лога: координаты и payload без KV-проекции. */
public class RawLogEntryResponse {
    private long index;
    private int term;
    private Command payload;

    public RawLogEntryResponse() {
    }

    public RawLogEntryResponse(long index, int term, Command payload) {
        this.index = index;
        this.term = term;
        this.payload = payload;
    }

    public long getIndex() {
        return index;
    }

    public void setIndex(long index) {
        this.index = index;
    }

    public int getTerm() {
        return term;
    }

    public void setTerm(int term) {
        this.term = term;
    }

    public Command getPayload() {
        return payload;
    }

    public void setPayload(Command payload) {
        this.payload = payload;
    }
}

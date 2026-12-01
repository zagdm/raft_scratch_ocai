package com.myraft.api.dto;

import com.myraft.raft.fsm.ApplyResult;

/**
 * Ответ вставки в сырой лог: координаты записи и непрозрачный результат state machine.
 * API не знает конкретного типа значения внутри {@link ApplyResult}.
 */
public class RawLogAppendResponse {
    private long index;
    private int term;
    private ApplyResult<?> result;

    public RawLogAppendResponse() {
    }

    public RawLogAppendResponse(long index, int term, ApplyResult<?> result) {
        this.index = index;
        this.term = term;
        this.result = result;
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

    public ApplyResult<?> getResult() {
        return result;
    }

    public void setResult(ApplyResult<?> result) {
        this.result = result;
    }
}

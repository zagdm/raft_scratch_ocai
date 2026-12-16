package com.myraft.api;

/** Условие операции не выполнено (HTTP 412). */
public class PreconditionFailedException extends RuntimeException {
    private final String code;

    public PreconditionFailedException(String code) {
        super(code);
        this.code = code;
    }

    public String getCode() {
        return code;
    }
}

package com.myraft.api.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.List;
import java.util.Map;

/**
 * Одна ошибка в форме FastAPI/Pydantic.
 * <p>
 * {@code input} включается всегда (может быть {@code null}), а {@code ctx} — только
 * когда он реально есть, чтобы не отдавать {@code "ctx": null} вместо объекта.
 */
public class ValidationError {
    private List<Object> loc;
    private String msg;
    private String type;
    private Object input;
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private Map<String, Object> ctx;

    public ValidationError() {
    }

    public ValidationError(List<Object> loc, String msg, String type, Object input,
                           Map<String, Object> ctx) {
        this.loc = loc;
        this.msg = msg;
        this.type = type;
        this.input = input;
        this.ctx = ctx;
    }

    public List<Object> getLoc() {
        return loc;
    }

    public void setLoc(List<Object> loc) {
        this.loc = loc;
    }

    public String getMsg() {
        return msg;
    }

    public void setMsg(String msg) {
        this.msg = msg;
    }

    public String getType() {
        return type;
    }

    public void setType(String type) {
        this.type = type;
    }

    public Object getInput() {
        return input;
    }

    public void setInput(Object input) {
        this.input = input;
    }

    public Map<String, Object> getCtx() {
        return ctx;
    }

    public void setCtx(Map<String, Object> ctx) {
        this.ctx = ctx;
    }
}

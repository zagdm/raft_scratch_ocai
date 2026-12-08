package com.myraft.api.forwarding;

/** Не удалось переслать запрос лидеру: лидер неизвестен, недоступен или превышен лимит forward-ов. */
public class LeaderUnavailableException extends RuntimeException {
    private final String leaderId;

    public LeaderUnavailableException(String message, String leaderId) {
        super(message);
        this.leaderId = leaderId;
    }

    public String getLeaderId() {
        return leaderId;
    }
}

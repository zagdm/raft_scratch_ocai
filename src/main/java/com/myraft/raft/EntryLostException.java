package com.myraft.raft;

/**
 * Запись была добавлена локально, но узел потерял лидерство/не может подтвердить её применение.
 * Клиентский API маппит это в 409 (entry_lost).
 */
public class EntryLostException extends RuntimeException {

    public EntryLostException(String message) {
        super(message);
    }
}

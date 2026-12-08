package com.myraft.api;

/** Запрошенный ключ отсутствует в хэш-таблице. */
public class KeyNotFoundException extends RuntimeException {
    private final String key;

    public KeyNotFoundException(String key) {
        super("key not found: " + key);
        this.key = key;
    }

    public String getKey() {
        return key;
    }
}

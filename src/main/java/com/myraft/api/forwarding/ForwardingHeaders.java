package com.myraft.api.forwarding;

/**
 * Внутренние заголовки пересылки клиентских запросов.
 * <p>
 * Заголовок не описан в OpenAPI-контракте и не возвращается клиенту:
 * он нужен только для ограничения цепочки forward-ов.
 */
public final class ForwardingHeaders {
    public static final String HOPS = "X-Raft-Forward-Hops";
    public static final int MAX_FORWARD_HOPS = 1;

    private ForwardingHeaders() {
    }
}

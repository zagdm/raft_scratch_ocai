package com.myraft.raft.fsm.kv;

import com.fasterxml.jackson.databind.JsonNode;
import com.myraft.raft.fsm.ApplyResult;
import com.myraft.raft.fsm.Command;
import com.myraft.raft.fsm.StateMachine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * KV-конкретизация {@link StateMachine}. Мутации выполняются под {@code nodeLock},
 * ConcurrentHashMap используется для безопасного чтения будущими read-API без лока.
 */
public class KvStateMachine implements StateMachine<Object> {
    private static final Logger log = LoggerFactory.getLogger(KvStateMachine.class);

    private final Map<String, JsonNode> kv = new ConcurrentHashMap<>();
    private final Map<String, LeaseRecord> leases = new ConcurrentHashMap<>();
    /** Ключ → owner_id, когда-либо владевшие арендой (для различения owner_retired и lease_changed). */
    private final Map<String, Set<String>> previousOwners = new ConcurrentHashMap<>();

    private record LeaseRecord(String ownerId, long expiresAtEpochMs, boolean active) {
        boolean isActiveAt(long nowEpochMs) {
            return active && expiresAtEpochMs > nowEpochMs;
        }
    }

    @Override
    public ApplyResult<Object> apply(long index, Command command) {
        if (command instanceof PutCommand put) {
            JsonNode previous = kv.put(put.key(), put.value());
            log.debug("kv applied index={} key={} op=put", index, put.key());
            return new ApplyResult<>(previous, put.value(), index);
        }
        if (command instanceof CasCommand cas) {
            if (!kv.containsKey(cas.key())) {
                log.debug("kv applied index={} key={} op=cas status=not_found", index, cas.key());
                return new ApplyResult<>(null, new CasResult(CasResult.Status.NOT_FOUND, null, null), index);
            }
            JsonNode previous = kv.get(cas.key());
            if (previous.equals(cas.expected())) {
                kv.put(cas.key(), cas.newValue());
                log.debug("kv applied index={} key={} op=cas status=ok", index, cas.key());
                return new ApplyResult<>(previous, new CasResult(CasResult.Status.OK, previous, cas.newValue()), index);
            }
            log.debug("kv applied index={} key={} op=cas status=mismatch", index, cas.key());
            return new ApplyResult<>(previous, new CasResult(CasResult.Status.MISMATCH, previous, previous), index);
        }
        if (command instanceof LockCommand lock) {
            long now = lock.expiresAtEpochMs() - (long) (lock.ttlSeconds() * 1000L);
            LeaseRecord current = leases.get(lock.key());
            if (current != null && current.isActiveAt(now)) {
                if (current.ownerId().equals(lock.ownerId())) {
                    leases.put(lock.key(), new LeaseRecord(lock.ownerId(), lock.expiresAtEpochMs(), true));
                    rememberOwner(lock.key(), lock.ownerId());
                    log.debug("kv applied index={} key={} op=lock status=renewed", index, lock.key());
                    return new ApplyResult<>(null, new LeaseResult(LeaseResult.Status.RENEWED), index);
                }
                log.debug("kv applied index={} key={} op=lock status=lease_held", index, lock.key());
                return new ApplyResult<>(null, new LeaseResult(LeaseResult.Status.LEASE_HELD), index);
            }
            if (current != null && current.ownerId().equals(lock.ownerId())) {
                // Тот же токен, но аренда уже не активна (истекла/освобождена) — retired.
                log.debug("kv applied index={} key={} op=lock status=owner_retired", index, lock.key());
                return new ApplyResult<>(null, new LeaseResult(LeaseResult.Status.OWNER_RETIRED), index);
            }
            leases.put(lock.key(), new LeaseRecord(lock.ownerId(), lock.expiresAtEpochMs(), true));
            rememberOwner(lock.key(), lock.ownerId());
            log.debug("kv applied index={} key={} op=lock status=acquired", index, lock.key());
            return new ApplyResult<>(null, new LeaseResult(LeaseResult.Status.ACQUIRED), index);
        }
        if (command instanceof ReleaseCommand release) {
            long now = release.commandEpochMs();
            LeaseRecord current = leases.get(release.key());
            if (current == null || !current.ownerId().equals(release.ownerId())) {
                // lease_changed только для бывшего владельца этого ключа: чужая аренда
                // этого владельца никогда не действовала => owner_retired.
                boolean wasOwner = previousOwners.getOrDefault(release.key(), Set.of())
                        .contains(release.ownerId());
                if (current != null && current.isActiveAt(now) && wasOwner) {
                    log.debug("kv applied index={} key={} op=release status=lease_changed", index, release.key());
                    return new ApplyResult<>(null, new LeaseResult(LeaseResult.Status.LEASE_CHANGED), index);
                }
                log.debug("kv applied index={} key={} op=release status=owner_retired", index, release.key());
                return new ApplyResult<>(null, new LeaseResult(LeaseResult.Status.OWNER_RETIRED), index);
            }
            if (!current.isActiveAt(now)) {
                log.debug("kv applied index={} key={} op=release status=owner_retired", index, release.key());
                return new ApplyResult<>(null, new LeaseResult(LeaseResult.Status.OWNER_RETIRED), index);
            }
            leases.put(release.key(), new LeaseRecord(release.ownerId(), current.expiresAtEpochMs(), false));
            log.debug("kv applied index={} key={} op=release status=released", index, release.key());
            return new ApplyResult<>(null, new LeaseResult(LeaseResult.Status.RELEASED), index);
        }
        throw new IllegalArgumentException("unsupported KV command type: "
                + (command == null ? "null" : command.getClass().getName()));
    }

    private void rememberOwner(String key, String ownerId) {
        previousOwners.computeIfAbsent(key, ignored -> ConcurrentHashMap.newKeySet()).add(ownerId);
    }

    /** Чтение текущего значения; мутации по-прежнему идут только через apply. */
    public JsonNode get(String key) {
        return kv.get(key);
    }

    /** Отличает отсутствующий ключ от ключа со значением JSON {@code null}. */
    public boolean contains(String key) {
        return kv.containsKey(key);
    }
}

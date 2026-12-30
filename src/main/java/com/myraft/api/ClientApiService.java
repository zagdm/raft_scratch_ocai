package com.myraft.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.myraft.api.dto.HashtableCASInput;
import com.myraft.api.dto.HashtablePostInput;
import com.myraft.api.dto.HashtablePostOutput;
import com.myraft.api.dto.HashtableWriteOutput;
import com.myraft.api.dto.LockInput;
import com.myraft.api.dto.ReleaseInput;
import com.myraft.api.dto.ValidationError;
import com.myraft.api.forwarding.LeaderRequestForwarder;
import com.myraft.api.forwarding.LeaderUnavailableException;
import com.myraft.config.RaftProperties;
import com.myraft.raft.RaftNode;
import com.myraft.raft.fsm.kv.CasCommand;
import com.myraft.raft.fsm.kv.CasResult;
import com.myraft.raft.fsm.kv.KvStateMachine;
import com.myraft.raft.fsm.kv.LeaseResult;
import com.myraft.raft.fsm.kv.LockCommand;
import com.myraft.raft.fsm.kv.PutCommand;
import com.myraft.raft.fsm.kv.ReleaseCommand;
import com.myraft.raft.model.LogEntry;
import com.myraft.raft.model.NodeRole;
import com.myraft.raft.model.RaftLog;
import com.myraft.raft.model.RaftState;
import com.myraft.raft.model.RaftState.RaftStateSnapshot;
import com.myraft.raft.model.UserCommand;
import com.myraft.raft.fsm.ApplyResult;
import com.myraft.raft.fsm.Command;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;

import java.net.URI;
import java.time.Clock;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Клиентский API хэш-таблицы поверх replicated log.
 * <p>
 * Запись на лидере идёт через обычный Raft append + ожидание apply; не-лидер
 * отвечает {@code 307 Temporary Redirect} на лидера. Чтение и список лога обслуживаются локально.
 */
@Service
public class ClientApiService {
    private static final Logger log = LoggerFactory.getLogger(ClientApiService.class);

    private final RaftNode raftNode;
    private final RaftState raftState;
    private final KvStateMachine kvStateMachine;
    private final LeaderRequestForwarder forwarder;
    private final RaftProperties raftProperties;
    private final long applyTimeoutMs;
    private final long readTimeoutMs;
    private final Clock clock;

    @Autowired
    public ClientApiService(RaftNode raftNode,
                            RaftState raftState,
                            KvStateMachine kvStateMachine,
                            LeaderRequestForwarder forwarder,
                            RaftProperties raftProperties,
                            @Value("${raft.client.apply-timeout-ms:10000}") long applyTimeoutMs,
                            @Value("${raft.client.read-timeout-ms:10000}") long readTimeoutMs) {
        this(raftNode, raftState, kvStateMachine, forwarder, raftProperties, applyTimeoutMs, readTimeoutMs, Clock.systemUTC());
    }

    ClientApiService(RaftNode raftNode,
                     RaftState raftState,
                     KvStateMachine kvStateMachine,
                     LeaderRequestForwarder forwarder,
                     RaftProperties raftProperties,
                     long applyTimeoutMs,
                     long readTimeoutMs,
                     Clock clock) {
        this.raftNode = raftNode;
        this.raftState = raftState;
        this.kvStateMachine = kvStateMachine;
        this.forwarder = forwarder;
        this.raftProperties = raftProperties;
        this.applyTimeoutMs = applyTimeoutMs;
        this.readTimeoutMs = readTimeoutMs;
        this.clock = clock;
    }

    /**
     * Записывает значение в хэш-таблицу. На лидере ждёт commit+apply, иначе
     * отвечает 307 redirect на лидера.
     */
    public ResponseEntity<?> post(HashtablePostInput input) {
        RaftStateSnapshot snapshot = raftState.snapshot();
        updateMdc(snapshot);
        try {
            ValidatedInput validated = validateInput(input);
            if (snapshot.role() != NodeRole.LEADER) {
                return redirectToLeader(snapshot.leaderId(), "/query");
            }

            long index = raftNode.appendUserCommand(new PutCommand(validated.key(), validated.value()));
            // RaftNode.appendUserCommand() выставляет/очищает MDC внутри себя.
            updateMdc(raftState.snapshot());
            if (index < 0) {
                // Лидерство могло измениться между snapshot и append под nodeLock.
                RaftStateSnapshot after = raftState.snapshot();
                if (after.role() == NodeRole.LEADER) {
                    throw new LeaderUnavailableException("leader_unknown", after.leaderId());
                }
                return redirectToLeader(after.leaderId(), "/query");
            }

            int term = raftState.logSnapshot().termAt(index);
            log.info("client write accepted index={} term={} key={}", index, term, validated.key());
            raftNode.awaitApplied(index, applyTimeoutMs);
            updateMdc(raftState.snapshot());
            log.info("client write applied index={} term={} key={}", index, term, validated.key());
            return ResponseEntity.ok(new HashtableWriteOutput(index));
        } finally {
            clearMdc();
        }
    }

    /** Атомарный compare-and-swap. */
    public ResponseEntity<?> cas(HashtableCASInput input) {
        RaftStateSnapshot snapshot = raftState.snapshot();
        updateMdc(snapshot);
        try {
            ValidatedCasInput validated = validateCasInput(input);
            if (snapshot.role() != NodeRole.LEADER) {
                return redirectToLeader(snapshot.leaderId(), "/cas");
            }

            long index = raftNode.appendUserCommand(new CasCommand(validated.key(), validated.expected(), validated.newValue()));
            updateMdc(raftState.snapshot());
            if (index < 0) {
                RaftStateSnapshot after = raftState.snapshot();
                if (after.role() == NodeRole.LEADER) {
                    throw new LeaderUnavailableException("leader_unknown", after.leaderId());
                }
                return redirectToLeader(after.leaderId(), "/cas");
            }

            int term = raftState.logSnapshot().termAt(index);
            log.info("client cas accepted index={} term={} key={}", index, term, validated.key());
            ApplyResult<?> result = raftNode.awaitApplied(index, applyTimeoutMs);
            updateMdc(raftState.snapshot());
            if (!(result.value() instanceof CasResult casResult)) {
                throw new IllegalStateException("unexpected CAS apply result: " + result.value());
            }
            if (casResult.status() == CasResult.Status.NOT_FOUND) {
                throw new KeyNotFoundException(validated.key());
            }
            if (casResult.status() == CasResult.Status.MISMATCH) {
                throw new PreconditionFailedException("mismatch");
            }
            log.info("client cas applied index={} term={} key={}", index, term, validated.key());
            return ResponseEntity.ok(new HashtableWriteOutput(index));
        } finally {
            clearMdc();
        }
    }

    /** Захват/продление распределённой lease-блокировки. */
    public ResponseEntity<?> lock(LockInput input) {
        RaftStateSnapshot snapshot = raftState.snapshot();
        updateMdc(snapshot);
        try {
            ValidatedLockInput validated = validateLockInput(input);
            if (snapshot.role() != NodeRole.LEADER) {
                return redirectToLeader(snapshot.leaderId(), "/lock");
            }
            if (!raftNode.isLeaderReadyForClientCommands()) {
                throw new LeaderUnavailableException("leader_not_ready", raftProperties.getNodeId());
            }

            long now = clock.millis();
            long expiresAt = now + (long) (validated.ttlSeconds() * 1000L);
            long index = raftNode.appendUserCommand(
                    new LockCommand(validated.key(), validated.ownerId(), validated.ttlSeconds(), expiresAt));
            updateMdc(raftState.snapshot());
            if (index < 0) {
                RaftStateSnapshot after = raftState.snapshot();
                if (after.role() == NodeRole.LEADER) {
                    throw new LeaderUnavailableException("leader_not_ready", after.leaderId());
                }
                return redirectToLeader(after.leaderId(), "/lock");
            }

            int term = raftState.logSnapshot().termAt(index);
            log.info("client lock accepted index={} term={} key={} owner={}", index, term, validated.key(), validated.ownerId());
            ApplyResult<?> result = raftNode.awaitApplied(index, applyTimeoutMs);
            updateMdc(raftState.snapshot());
            LeaseResult leaseResult = expectLeaseResult(result);
            return switch (leaseResult.status()) {
                case ACQUIRED, RENEWED -> {
                    log.info("client lock applied index={} term={} key={} status={}", index, term, validated.key(), leaseResult.status());
                    yield ResponseEntity.ok(new HashtableWriteOutput(index));
                }
                case LEASE_HELD -> throw new PreconditionFailedException("lease_held");
                case OWNER_RETIRED -> throw new PreconditionFailedException("owner_retired");
                case RELEASED, LEASE_CHANGED -> throw new IllegalStateException("unexpected lock result: " + leaseResult.status());
            };
        } finally {
            clearMdc();
        }
    }

    /** Освобождение распределённой lease-блокировки. */
    public ResponseEntity<?> release(ReleaseInput input) {
        RaftStateSnapshot snapshot = raftState.snapshot();
        updateMdc(snapshot);
        try {
            ValidatedReleaseInput validated = validateReleaseInput(input);
            if (snapshot.role() != NodeRole.LEADER) {
                return redirectToLeader(snapshot.leaderId(), "/release");
            }
            if (!raftNode.isLeaderReadyForClientCommands()) {
                throw new LeaderUnavailableException("leader_not_ready", raftProperties.getNodeId());
            }

            long now = clock.millis();
            long index = raftNode.appendUserCommand(new ReleaseCommand(validated.key(), validated.ownerId(), now));
            updateMdc(raftState.snapshot());
            if (index < 0) {
                RaftStateSnapshot after = raftState.snapshot();
                if (after.role() == NodeRole.LEADER) {
                    throw new LeaderUnavailableException("leader_not_ready", after.leaderId());
                }
                return redirectToLeader(after.leaderId(), "/release");
            }

            int term = raftState.logSnapshot().termAt(index);
            log.info("client release accepted index={} term={} key={} owner={}", index, term, validated.key(), validated.ownerId());
            ApplyResult<?> result = raftNode.awaitApplied(index, applyTimeoutMs);
            updateMdc(raftState.snapshot());
            LeaseResult leaseResult = expectLeaseResult(result);
            return switch (leaseResult.status()) {
                case RELEASED -> {
                    log.info("client release applied index={} term={} key={}", index, term, validated.key());
                    yield ResponseEntity.ok(new HashtableWriteOutput(index));
                }
                case OWNER_RETIRED -> throw new PreconditionFailedException("owner_retired");
                case LEASE_CHANGED -> throw new PreconditionFailedException("lease_changed");
                case ACQUIRED, RENEWED, LEASE_HELD -> throw new IllegalStateException("unexpected release result: " + leaseResult.status());
            };
        } finally {
            clearMdc();
        }
    }

    /** Читает значение локально; отсутствующий ключ возвращает 404. */
    public HashtablePostOutput get(String key) {
        RaftStateSnapshot snapshot = raftState.snapshot();
        updateMdc(snapshot);
        try {
            requireReadReady(snapshot);
            String validatedKey = validateQueryKey(key);
            if (!kvStateMachine.contains(validatedKey)) {
                throw new KeyNotFoundException(validatedKey);
            }
            return new HashtablePostOutput(validatedKey, kvStateMachine.get(validatedKey));
        } finally {
            clearMdc();
        }
    }

    /**
     * Пользовательские PUT-команды из локального лога в порядке индекса; NoOp, CAS,
     * lock/release и координаты не отдаём. Без readiness-gate и фильтра по lastApplied:
     * по контракту docs/openapi_bench_v2.json узел сразу отдаёт весь локальный журнал,
     * включая ещё не зафиксированные и не применённые записи.
     */
    public List<HashtablePostOutput> log() {
        RaftStateSnapshot stateSnapshot = raftState.snapshot();
        updateMdc(stateSnapshot);
        try {
            RaftLog snapshot = raftState.logSnapshot();
            List<HashtablePostOutput> result = new ArrayList<>();
            for (LogEntry entry : snapshot.entries()) {
                if (entry.command() instanceof UserCommand user
                        && user.payload() instanceof PutCommand put) {
                    result.add(new HashtablePostOutput(put.key(), put.value()));
                }
            }
            log.info("client log read count={} lastIndex={}", result.size(), snapshot.lastIndex());
            return result;
        } finally {
            clearMdc();
        }
    }

    /**
     * Лидер готов всегда; follower и candidate отдают локальные чтения после применения до
     * известного leaderCommit. Если лидер неизвестен/лог не догнан, ждём; по таймауту — 503.
     */
    private void requireReadReady(RaftStateSnapshot snapshot) {
        if (raftNode.awaitReadReady(readTimeoutMs)) {
            return;
        }
        RaftStateSnapshot fresh = raftState.snapshot();
        throw new LeaderUnavailableException("leader_unknown", fresh.leaderId());
    }

    private ResponseEntity<?> redirectToLeader(String leaderId, String path) {
        URI location = forwarder.leaderUri(path, null);
        log.info("client write redirected leaderId={} location={}", leaderId, location);
        return ResponseEntity.status(HttpStatus.TEMPORARY_REDIRECT).location(location).build();
    }

    private ValidatedInput validateInput(HashtablePostInput input) {
        if (input == null) {
            throw validationError(List.of("body"), "Field required", "missing", null, null);
        }

        List<ValidationError> errors = new ArrayList<>();
        JsonNode keyNode = input.getKey();
        String key = null;
        if (keyNode == null) {
            errors.add(error(List.of("body", "key"), "Field required", "missing", null, null));
        } else if (!keyNode.isTextual()) {
            errors.add(error(List.of("body", "key"),
                    "Input should be a valid string", "string_type", keyNode, null));
        } else if (keyNode.asText().isBlank()) {
            errors.add(error(List.of("body", "key"),
                    "String should have at least 1 character", "string_too_short",
                    keyNode.asText(), Map.of("min_length", 1)));
        } else {
            key = keyNode.asText();
        }

        if (input.getValue() == null) {
            errors.add(error(List.of("body", "value"), "Field required", "missing", null, null));
        }

        if (!errors.isEmpty()) {
            throw new ClientValidationException(errors);
        }
        return new ValidatedInput(key, input.getValue());
    }

    private String validateQueryKey(String key) {
        if (key == null) {
            throw validationError(List.of("query", "key"), "Field required", "missing", null, null);
        }
        if (key.isBlank()) {
            throw validationError(List.of("query", "key"),
                    "String should have at least 1 character", "string_too_short",
                    key, Map.of("min_length", 1));
        }
        return key;
    }

    private static ClientValidationException validationError(List<Object> loc, String msg,
                                                             String type, Object input,
                                                             Map<String, Object> ctx) {
        return new ClientValidationException(List.of(error(loc, msg, type, input, ctx)));
    }

    private static ValidationError error(List<Object> loc, String msg, String type,
                                         Object input, Map<String, Object> ctx) {
        return new ValidationError(loc, msg, type, input, ctx);
    }

    private void updateMdc(RaftStateSnapshot snapshot) {
        try {
            if (raftProperties != null) {
                MDC.put("nodeId", raftProperties.getNodeId());
            }
            if (snapshot != null) {
                MDC.put("term", String.valueOf(snapshot.currentTerm()));
                if (snapshot.role() != null) {
                    MDC.put("role", String.valueOf(snapshot.role()));
                }
            }
        } catch (Exception ignored) {
        }
    }

    private void clearMdc() {
        try {
            MDC.remove("nodeId");
            MDC.remove("term");
            MDC.remove("role");
        } catch (Exception ignored) {
        }
    }

    private LeaseResult expectLeaseResult(ApplyResult<?> result) {
        if (result != null && result.value() instanceof LeaseResult leaseResult) {
            return leaseResult;
        }
        throw new IllegalStateException("unexpected lease apply result: " + (result == null ? "null" : result.value()));
    }

    private ValidatedLockInput validateLockInput(LockInput input) {
        if (input == null) {
            throw validationError(List.of("body"), "Field required", "missing", null, null);
        }
        List<ValidationError> errors = new ArrayList<>();
        String key = validateRequiredString(errors, input.getKey(), "key");
        String ownerId = validateRequiredString(errors, input.getOwnerId(), "owner_id");
        Double ttl = validateTtl(errors, input.getTtl());
        if (!errors.isEmpty()) {
            throw new ClientValidationException(errors);
        }
        return new ValidatedLockInput(key, ownerId, ttl);
    }

    private ValidatedReleaseInput validateReleaseInput(ReleaseInput input) {
        if (input == null) {
            throw validationError(List.of("body"), "Field required", "missing", null, null);
        }
        List<ValidationError> errors = new ArrayList<>();
        String key = validateRequiredString(errors, input.getKey(), "key");
        String ownerId = validateRequiredString(errors, input.getOwnerId(), "owner_id");
        if (!errors.isEmpty()) {
            throw new ClientValidationException(errors);
        }
        return new ValidatedReleaseInput(key, ownerId);
    }

    private String validateRequiredString(List<ValidationError> errors, JsonNode node, String field) {
        if (node == null) {
            errors.add(error(List.of("body", field), "Field required", "missing", null, null));
            return null;
        }
        if (!node.isTextual()) {
            errors.add(error(List.of("body", field), "Input should be a valid string",
                    "string_type", node.toString(), null));
            return null;
        }
        String value = node.asText();
        if (value.isEmpty()) {
            errors.add(error(List.of("body", field), "String should have at least 1 character",
                    "string_too_short", value, Map.of("min_length", 1)));
            return null;
        }
        return value;
    }

    private Double validateTtl(List<ValidationError> errors, JsonNode node) {
        if (node == null) {
            errors.add(error(List.of("body", "ttl"), "Field required", "missing", null, null));
            return null;
        }
        if (!node.isNumber()) {
            errors.add(error(List.of("body", "ttl"), "Input should be a valid number",
                    "float_type", node.toString(), null));
            return null;
        }
        double ttl = node.asDouble();
        if (ttl <= 0 || ttl > 86400) {
            errors.add(error(List.of("body", "ttl"), "ttl must be > 0 and <= 86400",
                    "value_error", node.toString(), Map.of("gt", 0, "le", 86400)));
            return null;
        }
        return ttl;
    }

    private ValidatedCasInput validateCasInput(HashtableCASInput input) {
        if (input == null) {
            throw validationError(List.of("body"), "Field required", "missing", null, null);
        }
        List<ValidationError> errors = new ArrayList<>();
        JsonNode keyNode = input.getKey();
        String key = null;
        if (keyNode == null) {
            errors.add(error(List.of("body", "key"), "Field required", "missing", null, null));
        } else if (!keyNode.isTextual()) {
            errors.add(error(List.of("body", "key"), "Input should be a valid string",
                    "string_type", keyNode.toString(), null));
        } else {
            key = keyNode.asText();
            if (key.isEmpty()) {
                errors.add(error(List.of("body", "key"),
                        "String should have at least 1 character", "string_too_short",
                        key, Map.of("min_length", 1)));
            }
        }

        JsonNode expected = input.getExpected();
        if (expected == null) {
            errors.add(error(List.of("body", "expected"), "Field required", "missing", null, null));
        }

        JsonNode newValue = input.getNewValue();
        if (newValue == null) {
            errors.add(error(List.of("body", "new"), "Field required", "missing", null, null));
        }

        if (!errors.isEmpty()) {
            throw new ClientValidationException(errors);
        }
        return new ValidatedCasInput(key, expected, newValue);
    }

    private record ValidatedInput(String key, JsonNode value) {
    }

    private record ValidatedCasInput(String key, JsonNode expected, JsonNode newValue) {
    }

    private record ValidatedLockInput(String key, String ownerId, double ttlSeconds) {
    }

    private record ValidatedReleaseInput(String key, String ownerId) {
    }
}

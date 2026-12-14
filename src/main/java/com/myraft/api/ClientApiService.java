package com.myraft.api;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.myraft.api.dto.HashtablePostInput;
import com.myraft.api.dto.HashtablePostOutput;
import com.myraft.api.dto.HashtableWriteOutput;
import com.myraft.api.dto.ValidationError;
import com.myraft.api.forwarding.LeaderRequestForwarder;
import com.myraft.api.forwarding.LeaderUnavailableException;
import com.myraft.config.RaftProperties;
import com.myraft.raft.RaftNode;
import com.myraft.raft.fsm.kv.KvStateMachine;
import com.myraft.raft.fsm.kv.PutCommand;
import com.myraft.raft.model.LogEntry;
import com.myraft.raft.model.NodeRole;
import com.myraft.raft.model.RaftLog;
import com.myraft.raft.model.RaftState;
import com.myraft.raft.model.RaftState.RaftStateSnapshot;
import com.myraft.raft.model.UserCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;

import java.net.URI;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Клиентский API хэш-таблицы поверх replicated log.
 * <p>
 * Запись на лидере идёт через обычный Raft append + ожидание apply; не-лидер
 * пересылает запрос лидеру. Чтение и список лога обслуживаются локально.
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

    public ClientApiService(RaftNode raftNode,
                            RaftState raftState,
                            KvStateMachine kvStateMachine,
                            LeaderRequestForwarder forwarder,
                            RaftProperties raftProperties,
                            @Value("${raft.client.apply-timeout-ms:5000}") long applyTimeoutMs) {
        this.raftNode = raftNode;
        this.raftState = raftState;
        this.kvStateMachine = kvStateMachine;
        this.forwarder = forwarder;
        this.raftProperties = raftProperties;
        this.applyTimeoutMs = applyTimeoutMs;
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
                return redirectToLeader(snapshot.leaderId());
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
                return redirectToLeader(after.leaderId());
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

    /** Пользовательские PUT-команды в порядке индекса; NoOp и координаты не отдаём. */
    public List<HashtablePostOutput> log() {
        RaftStateSnapshot stateSnapshot = raftState.snapshot();
        updateMdc(stateSnapshot);
        try {
            requireReadReady(stateSnapshot);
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
     * Follower отдаёт локальные чтения только после применения до известного leaderCommit.
     * До этого возвращаем 503 leader_unknown, чтобы не раздавать stale/пустое состояние после рестарта.
     */
    private void requireReadReady(RaftStateSnapshot snapshot) {
        if (!raftNode.canServeClientRead()) {
            throw new LeaderUnavailableException("leader_unknown", snapshot.leaderId());
        }
    }

    private ResponseEntity<?> redirectToLeader(String leaderId) {
        URI location = forwarder.leaderUri("/query", null);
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

    private record ValidatedInput(String key, JsonNode value) {
    }
}

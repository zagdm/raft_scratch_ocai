package com.myraft.api;

import com.myraft.api.dto.ApiErrorResponse;
import com.myraft.api.dto.HashtableCASInput;
import com.myraft.api.dto.HashtablePostInput;
import com.myraft.api.dto.HashtablePostOutput;
import com.myraft.api.dto.HttpValidationError;
import com.myraft.api.dto.LockInput;
import com.myraft.api.dto.ReleaseInput;
import com.myraft.api.dto.ValidationError;
import com.myraft.api.forwarding.LeaderUnavailableException;
import com.myraft.config.RaftProperties;
import com.myraft.raft.ApplyTimeoutException;
import com.myraft.raft.EntryLostException;
import com.myraft.raft.model.RaftState;
import com.myraft.raft.model.RaftState.RaftStateSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Клиентский REST API (контракт {@code docs/openapi_bench_v2.json}: /query, /cas, /lock, /release, /log).
 * <p>
 * Старый Raft-level API ({@code /raft/log}) остаётся отдельным и не меняется.
 */
@RestController
public class ClientApiController {
    private static final Logger log = LoggerFactory.getLogger(ClientApiController.class);

    private final ClientApiService clientApiService;
    private final RaftState raftState;
    private final RaftProperties raftProperties;

    public ClientApiController(ClientApiService clientApiService, RaftState raftState,
                               RaftProperties raftProperties) {
        this.clientApiService = clientApiService;
        this.raftState = raftState;
        this.raftProperties = raftProperties;
    }

    @PostMapping("/query")
    public ResponseEntity<?> post(@RequestBody(required = false) HashtablePostInput input) {
        return clientApiService.post(input);
    }

    @PostMapping("/cas")
    public ResponseEntity<?> cas(@RequestBody(required = false) HashtableCASInput input) {
        return clientApiService.cas(input);
    }

    @PostMapping("/lock")
    public ResponseEntity<?> lock(@RequestBody(required = false) LockInput input) {
        return clientApiService.lock(input);
    }

    @PostMapping("/release")
    public ResponseEntity<?> release(@RequestBody(required = false) ReleaseInput input) {
        return clientApiService.release(input);
    }

    @GetMapping("/query")
    public ResponseEntity<HashtablePostOutput> get(
            @RequestParam(value = "key", required = false) String key) {
        return ResponseEntity.ok(clientApiService.get(key));
    }

    /**
     * Контракт docs/openapi_bench_v2.json: узел отдаёт свой локальный журнал (200) независимо
     * от роли, известного лидера и кворума. Ошибки операции — только 500 {"error":"internal_error"}
     * (и 503 log_unavailable, если журнал недоступен); 307/404/409/412/422 и коды
     * leader_unknown/leader_not_ready/apply_timeout запрещены, поэтому исключения
     * перехватываются локально, не попадая в общие @ExceptionHandler.
     */
    @GetMapping("/log")
    public ResponseEntity<?> log() {
        try {
            return ResponseEntity.ok(clientApiService.log());
        } catch (Exception e) {
            log.warn("GET /log failed to read local journal", e);
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                    .body(ApiErrorResponse.of("internal_error"));
        }
    }

    @ExceptionHandler(ClientValidationException.class)
    public ResponseEntity<HttpValidationError> validation(ClientValidationException e) {
        return ResponseEntity.unprocessableEntity()
                .body(new HttpValidationError(e.getDetails()));
    }

    @ExceptionHandler(KeyNotFoundException.class)
    public ResponseEntity<ApiErrorResponse> keyNotFound(KeyNotFoundException e) {
        return errorResponse(HttpStatus.NOT_FOUND, e.getMessage(), null);
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<HttpValidationError> unreadableBody(HttpMessageNotReadableException e) {
        ValidationError error = new ValidationError(
                List.of("body"), "Invalid JSON body", "json_invalid", null, null);
        return ResponseEntity.unprocessableEntity()
                .body(new HttpValidationError(List.of(error)));
    }

    @ExceptionHandler(IllegalArgumentException.class)
    public ResponseEntity<HttpValidationError> illegalArgument(IllegalArgumentException e) {
        ValidationError error = new ValidationError(
                List.of("body"), e.getMessage(), "value_error", null, null);
        return ResponseEntity.unprocessableEntity()
                .body(new HttpValidationError(List.of(error)));
    }

    @ExceptionHandler(LeaderUnavailableException.class)
    public ResponseEntity<ApiErrorResponse> leaderUnavailable(LeaderUnavailableException e) {
        String msg = e.getMessage();
        String code = "leader_not_ready".equals(msg) ? "leader_not_ready" : "leader_unknown";
        return errorResponse(HttpStatus.SERVICE_UNAVAILABLE, code, null);
    }

    @ExceptionHandler(NotLeaderException.class)
    public ResponseEntity<ApiErrorResponse> notLeader(NotLeaderException e) {
        return errorResponse(HttpStatus.SERVICE_UNAVAILABLE, "leader_unknown", null);
    }

    @ExceptionHandler(ApplyTimeoutException.class)
    public ResponseEntity<ApiErrorResponse> applyTimeout(ApplyTimeoutException e) {
        // По новой спецификации apply_timeout возвращается 503 (результат неизвестен).
        return errorResponse(HttpStatus.SERVICE_UNAVAILABLE, "apply_timeout", null);
    }

    @ExceptionHandler(EntryLostException.class)
    public ResponseEntity<ApiErrorResponse> entryLost(EntryLostException e) {
        return errorResponse(HttpStatus.CONFLICT, "entry_lost", null);
    }

    @ExceptionHandler(PreconditionFailedException.class)
    public ResponseEntity<ApiErrorResponse> preconditionFailed(PreconditionFailedException e) {
        return errorResponse(HttpStatus.PRECONDITION_FAILED, e.getCode(), null);
    }

    private ResponseEntity<ApiErrorResponse> errorResponse(HttpStatus status, String message,
                                                           String leaderId) {
        RaftStateSnapshot snapshot = raftState.snapshot();
        updateMdc(snapshot);
        try {
            return ResponseEntity.status(status).body(new ApiErrorResponse(message, leaderId));
        } finally {
            clearMdc();
        }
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
}

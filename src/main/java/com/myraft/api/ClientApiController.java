package com.myraft.api;

import com.myraft.api.dto.ApiErrorResponse;
import com.myraft.api.dto.HashtablePostInput;
import com.myraft.api.dto.HashtablePostOutput;
import com.myraft.api.dto.HttpValidationError;
import com.myraft.api.dto.ValidationError;
import com.myraft.api.forwarding.ForwardingHeaders;
import com.myraft.api.forwarding.LeaderUnavailableException;
import com.myraft.config.RaftProperties;
import com.myraft.raft.ApplyTimeoutException;
import com.myraft.raft.model.RaftState;
import com.myraft.raft.model.RaftState.RaftStateSnapshot;
import org.slf4j.MDC;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Клиентский REST API хэш-таблицы по контракту {@code docs/client_openapi.json}.
 * <p>
 * Старый Raft-level API ({@code /raft/log}) остаётся отдельным и не меняется.
 */
@RestController
public class ClientApiController {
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
    public ResponseEntity<String> post(
            @RequestBody(required = false) HashtablePostInput input,
            @RequestHeader(value = ForwardingHeaders.HOPS, required = false) String hopsHeader) {
        return clientApiService.post(input, parseHops(hopsHeader));
    }

    @GetMapping("/query")
    public ResponseEntity<HashtablePostOutput> get(
            @RequestParam(value = "key", required = false) String key) {
        return ResponseEntity.ok(clientApiService.get(key));
    }

    @GetMapping("/log")
    public ResponseEntity<List<HashtablePostOutput>> log() {
        return ResponseEntity.ok(clientApiService.log());
    }

    @ExceptionHandler(ClientValidationException.class)
    public ResponseEntity<HttpValidationError> validation(ClientValidationException e) {
        return ResponseEntity.unprocessableEntity()
                .body(new HttpValidationError(e.getDetails()));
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
        return errorResponse(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage(), e.getLeaderId());
    }

    @ExceptionHandler(NotLeaderException.class)
    public ResponseEntity<ApiErrorResponse> notLeader(NotLeaderException e) {
        return errorResponse(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage(), e.getLeaderId());
    }

    @ExceptionHandler(ApplyTimeoutException.class)
    public ResponseEntity<ApiErrorResponse> applyTimeout(ApplyTimeoutException e) {
        return errorResponse(HttpStatus.GATEWAY_TIMEOUT, e.getMessage(), null);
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

    private static int parseHops(String header) {
        if (header == null || header.isBlank()) {
            return 0;
        }
        try {
            return Math.max(0, Integer.parseInt(header.trim()));
        } catch (NumberFormatException e) {
            return 0;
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

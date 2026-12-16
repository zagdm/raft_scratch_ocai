package com.myraft.api;

import com.myraft.api.dto.ApiErrorResponse;
import com.myraft.api.dto.RawLogAppendResponse;
import com.myraft.api.dto.RawLogEntryResponse;
import com.myraft.config.RaftProperties;
import com.myraft.raft.ApplyTimeoutException;
import com.myraft.raft.EntryLostException;
import com.myraft.raft.fsm.Command;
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
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

/**
 * Внешний API самого Raft: запись и чтение сырых payload-ов реплицируемого лога.
 * Ничего не знает о конкретной state machine и о типе её результата.
 */
@RestController
@RequestMapping("/raft")
public class RawRaftLogController {
    private final RawRaftLogService rawLogService;
    private final RaftState raftState;
    private final RaftProperties raftProperties;

    public RawRaftLogController(RawRaftLogService rawLogService, RaftState raftState,
                                RaftProperties raftProperties) {
        this.rawLogService = rawLogService;
        this.raftState = raftState;
        this.raftProperties = raftProperties;
    }

    @PostMapping("/log")
    public ResponseEntity<RawLogAppendResponse> append(@RequestBody Command command) {
        RaftStateSnapshot snapshot = raftState.snapshot();
        updateMdc(snapshot);
        try {
            return ResponseEntity.ok(rawLogService.append(command));
        } finally {
            clearMdc();
        }
    }

    @GetMapping("/log")
    public ResponseEntity<List<RawLogEntryResponse>> readLog() {
        RaftStateSnapshot snapshot = raftState.snapshot();
        updateMdc(snapshot);
        try {
            return ResponseEntity.ok(rawLogService.readLog());
        } finally {
            clearMdc();
        }
    }

    @ExceptionHandler(NotLeaderException.class)
    public ResponseEntity<ApiErrorResponse> notLeader(NotLeaderException e) {
        return errorResponse(HttpStatus.SERVICE_UNAVAILABLE, e.getMessage(), e.getLeaderId());
    }

    @ExceptionHandler(ApplyTimeoutException.class)
    public ResponseEntity<ApiErrorResponse> applyTimeout(ApplyTimeoutException e) {
        return errorResponse(HttpStatus.GATEWAY_TIMEOUT, e.getMessage(), null);
    }

    @ExceptionHandler(EntryLostException.class)
    public ResponseEntity<ApiErrorResponse> entryLost(EntryLostException e) {
        return errorResponse(HttpStatus.CONFLICT, e.getMessage(), null);
    }

    @ExceptionHandler({IllegalArgumentException.class, HttpMessageNotReadableException.class})
    public ResponseEntity<ApiErrorResponse> badRequest(Exception e) {
        return errorResponse(HttpStatus.BAD_REQUEST, e.getMessage(), null);
    }

    private ResponseEntity<ApiErrorResponse> errorResponse(HttpStatus status, String message, String leaderId) {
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

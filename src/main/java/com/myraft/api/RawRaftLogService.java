package com.myraft.api;

import com.myraft.api.dto.RawLogAppendResponse;
import com.myraft.api.dto.RawLogEntryResponse;
import com.myraft.raft.RaftNode;
import com.myraft.raft.fsm.ApplyResult;
import com.myraft.raft.fsm.Command;
import com.myraft.raft.model.LogEntry;
import com.myraft.raft.model.NodeRole;
import com.myraft.raft.model.RaftLog;
import com.myraft.raft.model.RaftState;
import com.myraft.raft.model.RaftState.RaftStateSnapshot;
import com.myraft.raft.model.UserCommand;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

/**
 * Raft-level API над сырым реплицируемым логом.
 * <p>
 * Сервис не знает про KV state machine: он передаёт в ядро непрозрачный {@link Command},
 * а результат apply возвращает как {@link ApplyResult}{@code <?>}. Ожидание apply пока
 * сохраняется; в следующем этапе клиентский API может взять эту ответственность на себя.
 */
@Service
public class RawRaftLogService {
    private static final Logger log = LoggerFactory.getLogger(RawRaftLogService.class);

    private final RaftNode raftNode;
    private final RaftState raftState;
    private final long applyTimeoutMs;

    public RawRaftLogService(RaftNode raftNode, RaftState raftState,
                             @Value("${raft.client.apply-timeout-ms:10000}") long applyTimeoutMs) {
        this.raftNode = raftNode;
        this.raftState = raftState;
        this.applyTimeoutMs = applyTimeoutMs;
    }

    /** Добавляет payload в лог лидера и возвращает координаты записи с результатом apply. */
    public RawLogAppendResponse append(Command command) {
        if (command == null) {
            throw new IllegalArgumentException("command must not be null");
        }
        RaftStateSnapshot before = raftState.snapshot();
        if (before.role() != NodeRole.LEADER) {
            log.info("client redirected leaderId={}", before.leaderId());
            throw new NotLeaderException(before.leaderId());
        }

        long index = raftNode.appendUserCommand(command);
        if (index < 0) { //?
            // Лидерство могло измениться между проверкой снимка и append под nodeLock.
            RaftStateSnapshot after = raftState.snapshot();
            log.info("client redirected leaderId={}", after.leaderId());
            throw new NotLeaderException(after.leaderId());
        }
        int term = raftState.logSnapshot().termAt(index);
        log.info("raw log entry accepted index={} term={}", index, term);

        ApplyResult<?> result = raftNode.awaitApplied(index, applyTimeoutMs);
        log.info("raw log append responded index={} term={}", index, term);
        return new RawLogAppendResponse(index, term, result);
    }

    /** Пользовательские payload-ы в порядке индекса; Raft-маркеры NOOP не включаются. */
    public List<RawLogEntryResponse> readLog() {
        RaftLog snapshot = raftState.logSnapshot();
        List<RawLogEntryResponse> entries = new ArrayList<>();
        for (LogEntry entry : snapshot.entries()) {
            if (entry.command() instanceof UserCommand user) {
                entries.add(new RawLogEntryResponse(entry.index(), entry.term(), user.payload()));
            }
        }
        log.info("raw log read count={} lastIndex={}", entries.size(), snapshot.lastIndex());
        return entries;
    }
}

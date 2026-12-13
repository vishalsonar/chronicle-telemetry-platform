package io.github.telemetry.server.service;

import io.github.telemetry.common.TelemetryRecord;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.*;
import java.util.concurrent.*;

@Slf4j
@Service
@RequiredArgsConstructor
public class AuditBatchWriter {

    private static final int MAX_BATCH_SIZE = 200;
    private static final long FLUSH_INTERVAL_MS = 100L;

    private final JdbcTemplate jdbcTemplate;
    private final BlockingQueue<AuditEnvelope> buffer = new LinkedBlockingQueue<>(50_000);
    private final ConcurrentHashMap<String, Long> committedCheckpoints = new ConcurrentHashMap<>();
    private ScheduledExecutorService flusher;

    private record AuditEnvelope(TelemetryRecord record, String partitionName, long tailerIndex) {}

    @PostConstruct
    public void init() {
        jdbcTemplate.execute("""
            CREATE TABLE IF NOT EXISTS audit_events (
                event_id VARCHAR(128) PRIMARY KEY,
                app_name VARCHAR(128) NOT NULL,
                instance_id VARCHAR(64),
                event_ts TIMESTAMP NOT NULL,
                payload CLOB,
                partition_name VARCHAR(128),
                tailer_index BIGINT
            )
        """);

        jdbcTemplate.execute("""
            CREATE TABLE IF NOT EXISTS audit_checkpoints (
                partition_name VARCHAR(128) PRIMARY KEY,
                committed_index BIGINT NOT NULL,
                updated_at TIMESTAMP NOT NULL
            )
        """);

        this.flusher = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "audit-jdbc-batch-flusher");
            t.setDaemon(true);
            return t;
        });
        flusher.scheduleWithFixedDelay(this::flushBatch, FLUSH_INTERVAL_MS, FLUSH_INTERVAL_MS, TimeUnit.MILLISECONDS);
    }

    public void enqueue(TelemetryRecord record, String partitionName, long tailerIndex) {
        AuditEnvelope env = new AuditEnvelope(
                TelemetryRecord.builder()
                        .eventId(record.getEventId() != null ? record.getEventId() : UUID.randomUUID().toString())
                        .appName(record.getAppName())
                        .instanceId(record.getInstanceId())
                        .timestampEpochMs(record.getTimestampEpochMs())
                        .message(record.getMessage())
                        .build(),
                partitionName,
                tailerIndex
        );
        buffer.offer(env);
        if (buffer.size() >= MAX_BATCH_SIZE) {
            flushBatch();
        }
    }

    public synchronized void flushBatch() {
        if (buffer.isEmpty()) return;

        List<AuditEnvelope> batch = new ArrayList<>(MAX_BATCH_SIZE);
        buffer.drainTo(batch, MAX_BATCH_SIZE);
        if (batch.isEmpty()) return;

        try {
            // Idempotent upsert keyed by event_id
            jdbcTemplate.batchUpdate("""
                MERGE INTO audit_events (event_id, app_name, instance_id, event_ts, payload, partition_name, tailer_index)
                KEY (event_id)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, new BatchPreparedStatementSetter() {
                @Override
                public void setValues(PreparedStatement ps, int i) throws SQLException {
                    AuditEnvelope env = batch.get(i);
                    TelemetryRecord r = env.record();
                    ps.setString(1, r.getEventId());
                    ps.setString(2, r.getAppName());
                    ps.setString(3, r.getInstanceId());
                    ps.setTimestamp(4, new Timestamp(r.getTimestampEpochMs()));
                    ps.setString(5, r.getMessage());
                    ps.setString(6, env.partitionName());
                    ps.setLong(7, env.tailerIndex());
                }

                @Override
                public int getBatchSize() {
                    return batch.size();
                }
            });

            // Advance committed tailer checkpoints ONLY after successful DB persistence
            Map<String, Long> maxIndexPerPartition = new HashMap<>();
            for (AuditEnvelope env : batch) {
                maxIndexPerPartition.merge(env.partitionName(), env.tailerIndex(), Math::max);
            }
            for (Map.Entry<String, Long> entry : maxIndexPerPartition.entrySet()) {
                committedCheckpoints.put(entry.getKey(), entry.getValue());
                jdbcTemplate.update("""
                    MERGE INTO audit_checkpoints (partition_name, committed_index, updated_at)
                    KEY (partition_name)
                    VALUES (?, ?, CURRENT_TIMESTAMP)
                """, entry.getKey(), entry.getValue());
            }
        } catch (Exception e) {
            log.error("Failed persisting audit batch of {} records; re-queueing", batch.size(), e);
            buffer.addAll(batch);
        }
    }

    public void flushSync() {
        while (!buffer.isEmpty()) {
            flushBatch();
        }
    }

    public Map<String, Long> getCommittedCheckpoints() {
        return Map.copyOf(committedCheckpoints);
    }

    @PreDestroy
    public void shutdown() {
        flushSync();
        if (flusher != null) {
            flusher.shutdownNow();
        }
    }
}

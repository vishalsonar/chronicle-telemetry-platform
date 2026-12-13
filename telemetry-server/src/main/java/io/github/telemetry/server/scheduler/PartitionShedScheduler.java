package io.github.telemetry.server.scheduler;

import io.github.telemetry.server.cluster.PartitionWorker;
import io.github.telemetry.server.data.ClusterRuntimeState;
import io.github.telemetry.server.service.AuditBatchWriter;
import io.github.telemetry.server.service.ClusterPartitionSnapshotService;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;

@Slf4j
@Component
@RequiredArgsConstructor
public class PartitionShedScheduler {

    private static final long WORKER_RELEASE_TIMEOUT_MS = 5_000L;

    private final ClusterPartitionSnapshotService snapshotService;
    private final AuditBatchWriter auditBatchWriter;
    private final ClusterRuntimeState runtimeState;

    @PostConstruct
    public void init() throws IOException {
        snapshotService.ensureDirectories();
        shedExcess();
    }

    @Scheduled(fixedRate = 2500, initialDelay = 250)
    public synchronized void shedExcess() {
        if (runtimeState.isShuttingDown()) {
            return;
        }
        var plan = snapshotService.computeAndRecordPlan();
        shedExcessPartitions(runtimeState.serverId(), plan.fairShare());
    }

    private void shedExcessPartitions(String serverId, int fairShare) {
        List<PartitionWorker> activeOwned = snapshotService.activeOwnedWorkers();
        if (activeOwned.size() <= fairShare) {
            return;
        }

        int toShed = activeOwned.size() - fairShare;
        log.info("Server {} owns {} active partitions (fairShare={}); shedding {} partitions",
                serverId, activeOwned.size(), fairShare, toShed);

        List<PartitionWorker> victims = new ArrayList<>(toShed);
        for (int i = 0; i < toShed; i++) {
            PartitionWorker victim = activeOwned.get(i);
            runtimeState.ownedWorkers().remove(victim.getPartitionName());
            victims.add(victim);
        }
        stopAndReleaseWorkers(victims);
    }

    private void stopAndReleaseWorkers(Collection<PartitionWorker> workers) {
        for (PartitionWorker worker : workers) {
            worker.stopAndAwaitRelease(WORKER_RELEASE_TIMEOUT_MS);
        }
    }

    public Set<String> getOwnedPartitions() {
        return Set.copyOf(runtimeState.ownedWorkers().keySet());
    }

    public long getTotalLagBytes() {
        return runtimeState.ownedWorkers().values().stream()
                .mapToLong(w -> w.getUnconsumedBytesEstimate().get())
                .sum();
    }

    @PreDestroy
    public void gracefulShutdown() {
        String serverId = runtimeState.serverId();
        log.info("Initiating graceful zero-overlap scale-down drain on server {}...", serverId);
        runtimeState.setShuttingDown(true);

        List<PartitionWorker> workers = new ArrayList<>(runtimeState.ownedWorkers().values());
        runtimeState.ownedWorkers().clear();
        stopAndReleaseWorkers(workers);

        auditBatchWriter.flushSync();
        runtimeState.close();
        log.info("Graceful shutdown complete for server {}.", serverId);
    }
}

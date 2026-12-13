package io.github.telemetry.server.scheduler;

import io.github.telemetry.common.ChronicleConstants;
import io.github.telemetry.server.cluster.PartitionWorker;
import io.github.telemetry.server.data.ClusterRuntimeState;
import io.github.telemetry.server.interfaces.PartitionWorkerFactory;
import io.github.telemetry.server.service.ClusterPartitionSnapshotService;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;

@Slf4j
@Component
@RequiredArgsConstructor
public class PartitionClaimScheduler {

    private final ClusterPartitionSnapshotService snapshotService;
    private final ClusterRuntimeState runtimeState;
    private final PartitionWorkerFactory partitionWorkerFactory;

    @PostConstruct
    public void init() throws IOException {
        snapshotService.ensureDirectories();
        claimPartitions();
    }

    @Scheduled(fixedRate = 2500, initialDelay = 500)
    public synchronized void claimPartitions() {
        if (runtimeState.isShuttingDown()) {
            return;
        }
        var plan = snapshotService.computeAndRecordPlan();
        claimUnownedPartitions(plan.allStreamDirs(), plan.fairShare());
    }

    private void claimUnownedPartitions(List<Path> allDirs, int fairShare) {
        for (Path dir : allDirs) {
            String folderName = dir.getFileName().toString();
            if (runtimeState.ownedWorkers().containsKey(folderName)) {
                continue;
            }
            if (!snapshotService.isDraining(dir) && snapshotService.activeOwnedWorkers().size() >= fairShare) {
                continue;
            }
            tryClaimDirectory(folderName, dir);
        }
    }

    private void tryClaimDirectory(String folderName, Path dir) {
        if (!Files.exists(dir)) {
            return;
        }
        Path lockPath = dir.resolve(ChronicleConstants.OWNER_LOCK_FILE);
        FileChannel channel = null;
        try {
            channel = FileChannel.open(lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
            FileLock lock = channel.tryLock();
            if (lock == null) {
                snapshotService.closeQuietly(channel);
                return;
            }

            PartitionWorker worker = partitionWorkerFactory.create(folderName, dir, channel, lock);
            runtimeState.ownedWorkers().put(folderName, worker);
            runtimeState.workerExecutor().submit(worker);
        } catch (OverlappingFileLockException | IOException e) {
            snapshotService.closeQuietly(channel);
        }
    }
}

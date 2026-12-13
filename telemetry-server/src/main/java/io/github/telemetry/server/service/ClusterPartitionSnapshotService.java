package io.github.telemetry.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.telemetry.common.ChronicleConstants;
import io.github.telemetry.server.cluster.PartitionWorker;
import io.github.telemetry.server.data.ClusterRuntimeState;
import io.github.telemetry.server.data.ServerHeartbeat;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

@Slf4j
@Component
@RequiredArgsConstructor
public class ClusterPartitionSnapshotService {

    private static final long HEARTBEAT_TTL_MS = 10_000L;

    @Value("${chronicle.base-dir:/var/chronicle}")
    private String baseDir;

    private final ObjectMapper objectMapper;
    private final ClusterRuntimeState runtimeState;

    public record PartitionPlan(int fairShare, List<Path> allStreamDirs) {
    }

    public void ensureDirectories() throws IOException {
        Files.createDirectories(ChronicleConstants.streamsPath(baseDir));
        Files.createDirectories(ChronicleConstants.clusterPath(baseDir));
    }

    public PartitionPlan computeAndRecordPlan() {
        int liveServers = countLiveServersAndCleanStale();
        runtimeState.setLastKnownLiveServers(liveServers);
        List<Path> allDirs = listStreamDirectories();
        long activeDirCount = allDirs.stream().filter(d -> !isDraining(d)).count();
        int fairShare = (int) Math.ceil((double) activeDirCount / liveServers);
        runtimeState.setLastComputedFairShare(fairShare);
        return new PartitionPlan(fairShare, allDirs);
    }

    public List<PartitionWorker> activeOwnedWorkers() {
        return runtimeState.ownedWorkers().values().stream().filter(w -> !w.isDraining()).toList();
    }

    public boolean isDraining(Path dir) {
        return Files.exists(dir.resolve(ChronicleConstants.DRAINING_MARKER_FILE));
    }

    public void closeQuietly(FileChannel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.close();
        } catch (IOException ignored) {
        }
    }

    private int countLiveServersAndCleanStale() {
        long now = System.currentTimeMillis();
        int liveCount = 0;
        try (Stream<Path> files = Files.list(ChronicleConstants.clusterPath(baseDir))) {
            for (Path p : files.toList()) {
                String name = p.getFileName().toString();
                if (!name.startsWith("heartbeat-") || !name.endsWith(".json")) {
                    continue;
                }
                if (isHeartbeatAlive(p, now)) {
                    liveCount++;
                } else {
                    deleteQuietly(p);
                }
            }
        } catch (IOException ignored) {
        }
        return Math.max(1, liveCount);
    }

    private boolean isHeartbeatAlive(Path heartbeatPath, long now) {
        try {
            ServerHeartbeat hb = objectMapper.readValue(Files.readString(heartbeatPath), ServerHeartbeat.class);
            return now - hb.timestampEpochMs() <= HEARTBEAT_TTL_MS;
        } catch (Exception e) {
            return false;
        }
    }

    private List<Path> listStreamDirectories() {
        try (Stream<Path> s = Files.list(ChronicleConstants.streamsPath(baseDir))) {
            return s.filter(Files::isDirectory)
                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                    .toList();
        } catch (IOException e) {
            return List.of();
        }
    }

    private void deleteQuietly(Path path) {
        try {
            Files.deleteIfExists(path);
        } catch (IOException ignored) {
        }
    }

    public void releaseLockSafely(FileLock fileLock, FileChannel lockChannel) {
        try {
            if (fileLock != null && fileLock.isValid()) {
                fileLock.release();
            }
        } catch (IOException ignored) {
        }
        closeQuietly(lockChannel);
    }

    public void deleteDirectoryRecursively(Path dir) {
        if (!Files.exists(dir)) {
            return;
        }
        try {
            Files.walkFileTree(dir, new SimpleFileVisitor<>() {
                @Override
                public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) throws IOException {
                    Files.deleteIfExists(file);
                    return FileVisitResult.CONTINUE;
                }

                @Override
                public FileVisitResult postVisitDirectory(Path d, IOException exc) throws IOException {
                    Files.deleteIfExists(d);
                    return FileVisitResult.CONTINUE;
                }
            });
            log.info("Recursively deleted drained partition directory: {}", dir);
        } catch (IOException e) {
            log.warn("Failed deleting drained directory {}", dir, e);
        }
    }

}

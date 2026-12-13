package io.github.telemetry.server.cluster;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.telemetry.common.ChronicleConstants;
import io.github.telemetry.server.service.AuditBatchWriter;
import io.github.telemetry.server.service.LogRoutingService;
import io.github.telemetry.server.service.MetricAggregatorService;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.stream.Stream;

//@Slf4j
//@Service
//@RequiredArgsConstructor
public class ClusterCoordinatorService {

//    @Value("${chronicle.base-dir:/var/chronicle}")
//    private String baseDir;
//
//    private final LogRoutingService logRoutingService;
//    private final MetricAggregatorService metricAggregatorService;
//    private final AuditBatchWriter auditBatchWriter;
//    private final ObjectMapper objectMapper;
//
//    @Getter
//    private final String serverId = Optional.ofNullable(System.getenv("HOSTNAME"))
//            .orElseGet(() -> UUID.randomUUID().toString().substring(0, 8));
//
//    private final ConcurrentHashMap<String, PartitionWorker> ownedWorkers = new ConcurrentHashMap<>();
//    private final ExecutorService workerExecutor = Executors.newCachedThreadPool(r -> {
//        Thread t = new Thread(r, "partition-tailer-" + serverId);
//        t.setDaemon(false);
//        return t;
//    });
//
//    private volatile boolean shuttingDown = false;
//    @Getter
//    private volatile int lastKnownLiveServers = 1;
//    @Getter
//    private volatile int lastComputedFairShare = 1;
//
//    @Data
//    @NoArgsConstructor
//    @AllArgsConstructor
//    public static class ServerHeartbeat {
//        private String serverId;
//        private long timestampEpochMs;
//        private int ownedPartitions;
//    }
//
//    @PostConstruct
//    public void init() throws IOException {
//        Files.createDirectories(ChronicleConstants.streamsPath(baseDir));
//        Files.createDirectories(ChronicleConstants.clusterPath(baseDir));
//        writeHeartbeat();
//        rebalance();
//    }
//
//    @Scheduled(fixedRate = 2500)
//    public void heartbeatAndRebalance() {
//        if (shuttingDown) return;
//        writeHeartbeat();
//        rebalance();
//    }
//
//    private void writeHeartbeat() {
//        try {
//            Path hbFile = ChronicleConstants.clusterPath(baseDir)
//                    .resolve("heartbeat-" + serverId + ".json");
//            Path tmpFile = ChronicleConstants.clusterPath(baseDir)
//                    .resolve("heartbeat-" + serverId + ".tmp");
//            ServerHeartbeat hb = new ServerHeartbeat(serverId, System.currentTimeMillis(), ownedWorkers.size());
//            Files.writeString(tmpFile, objectMapper.writeValueAsString(hb));
//            Files.move(tmpFile, hbFile, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
//        } catch (IOException e) {
//            log.warn("Failed writing cluster heartbeat for {}", serverId, e);
//        }
//    }
//
//    private int countLiveServersAndCleanStale() {
//        long now = System.currentTimeMillis();
//        int liveCount = 0;
//        try (Stream<Path> files = Files.list(ChronicleConstants.clusterPath(baseDir))) {
//            for (Path p : files.toList()) {
//                String name = p.getFileName().toString();
//                if (!name.startsWith("heartbeat-") || !name.endsWith(".json")) continue;
//                try {
//                    ServerHeartbeat hb = objectMapper.readValue(Files.readString(p), ServerHeartbeat.class);
//                    if (now - hb.getTimestampEpochMs() <= 10_000L) {
//                        liveCount++;
//                    } else {
//                        Files.deleteIfExists(p);
//                    }
//                } catch (Exception e) {
//                    Files.deleteIfExists(p);
//                }
//            }
//        } catch (IOException ignored) {
//        }
//        return Math.max(1, liveCount);
//    }
//
//    public synchronized void rebalance() {
//        if (shuttingDown) return;
//
//        int liveServers = countLiveServersAndCleanStale();
//        this.lastKnownLiveServers = liveServers;
//
//        List<Path> allDirs = listStreamDirectories();
//        // Exclude .draining folders from fair-share calculation
//        List<Path> activeDirs = allDirs.stream()
//                .filter(d -> !Files.exists(d.resolve(ChronicleConstants.DRAINING_MARKER_FILE)))
//                .toList();
//
//        int fairShare = (int) Math.ceil((double) activeDirs.size() / liveServers);
//        this.lastComputedFairShare = fairShare;
//
//        // 1. Scale-up shedding: if we hold more active partitions than fairShare, shed excess cleanly
//        List<PartitionWorker> activeOwned = ownedWorkers.values().stream()
//                .filter(w -> !w.isDraining())
//                .toList();
//
//        if (activeOwned.size() > fairShare) {
//            int toShed = activeOwned.size() - fairShare;
//            log.info("Server {} owns {} active partitions (fairShare={}); shedding {} partitions",
//                    serverId, activeOwned.size(), fairShare, toShed);
//            for (int i = 0; i < toShed; i++) {
//                PartitionWorker victim = activeOwned.get(i);
//                ownedWorkers.remove(victim.getPartitionName());
//                victim.stopAndAwaitRelease(5000);
//            }
//        }
//
//        // 2. Claim unclaimed directories (always claim .draining dirs so they drain & delete promptly)
//        for (Path dir : allDirs) {
//            String folderName = dir.getFileName().toString();
//            if (ownedWorkers.containsKey(folderName)) {
//                continue;
//            }
//            boolean isDraining = Files.exists(dir.resolve(ChronicleConstants.DRAINING_MARKER_FILE));
//            long currentActiveOwned = ownedWorkers.values().stream().filter(w -> !w.isDraining()).count();
//
//            if (!isDraining && currentActiveOwned >= fairShare) {
//                continue;
//            }
//            tryClaimDirectory(folderName, dir);
//        }
//    }
//
//    private void tryClaimDirectory(String folderName, Path dir) {
//        Path lockPath = dir.resolve(ChronicleConstants.OWNER_LOCK_FILE);
//        FileChannel channel = null;
//        try {
//            if (!Files.exists(dir)) return;
//            channel = FileChannel.open(lockPath,
//                    StandardOpenOption.CREATE,
//                    StandardOpenOption.WRITE);
//            FileLock lock = channel.tryLock();
//            if (lock == null) {
//                channel.close();
//                return; // Locked by another server process
//            }
//
//            FileChannel finalChannel = channel;
//            PartitionWorker worker = new PartitionWorker(
//                    folderName,
//                    dir,
//                    finalChannel,
//                    lock,
//                    logRoutingService,
//                    metricAggregatorService,
//                    auditBatchWriter,
//                    () -> ownedWorkers.remove(folderName)
//            );
//            ownedWorkers.put(folderName, worker);
//            workerExecutor.submit(worker);
//        } catch (OverlappingFileLockException | IOException e) {
//            if (channel != null) {
//                try { channel.close(); } catch (IOException ignored) {}
//            }
//        }
//    }
//
//    private List<Path> listStreamDirectories() {
//        try (Stream<Path> s = Files.list(ChronicleConstants.streamsPath(baseDir))) {
//            return s.filter(Files::isDirectory)
//                    .sorted(Comparator.comparing(p -> p.getFileName().toString()))
//                    .toList();
//        } catch (IOException e) {
//            return List.of();
//        }
//    }
//
//    public Set<String> getOwnedPartitions() {
//        return Set.copyOf(ownedWorkers.keySet());
//    }
//
//    public long getTotalLagBytes() {
//        return ownedWorkers.values().stream()
//                .mapToLong(w -> w.getUnconsumedBytesEstimate().get())
//                .sum();
//    }
//
//    @PreDestroy
//    public void gracefulShutdown() {
//        log.info("Initiating graceful zero-overlap scale-down drain on server {}...", serverId);
//        shuttingDown = true;
//
//        // Remove heartbeat file immediately so peers recalculate fairShare right away
//        try {
//            Files.deleteIfExists(ChronicleConstants.clusterPath(baseDir)
//                    .resolve("heartbeat-" + serverId + ".json"));
//        } catch (IOException ignored) {
//        }
//
//        // Stop all workers sequentially/concurrently, flushing tailer offsets before unlocking
//        List<PartitionWorker> workers = new ArrayList<>(ownedWorkers.values());
//        ownedWorkers.clear();
//        for (PartitionWorker w : workers) {
//            w.stopAndAwaitRelease(5000);
//        }
//
//        auditBatchWriter.flushSync();
//        workerExecutor.shutdownNow();
//        log.info("Graceful shutdown complete for server {}.", serverId);
//    }
}

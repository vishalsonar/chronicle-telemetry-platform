package io.github.telemetry.server.cluster;

import io.github.telemetry.common.ChronicleConstants;
import io.github.telemetry.common.ControlMessage;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

//@Slf4j
//@Service
//@RequiredArgsConstructor
public class ClientRegistryAndWatchdogService {

//    @Value("${chronicle.base-dir:$(pwd)/chronicle}")
//    private String baseDir;
//
//    @Value("${chronicle.backpressure.disk-usage-threshold-pct:85.0}")
//    private double diskThresholdPct;
//
//    @Value("${chronicle.backpressure.lag-bytes-threshold:104857600}")
//    private long lagBytesThreshold;
//
//    private final ClusterCoordinatorService clusterCoordinator;
//
//    private final ConcurrentHashMap<String, ClientInstanceInfo> registry = new ConcurrentHashMap<>();
//    private ChronicleQueue controlQueue;
//    private ExcerptTailer controlTailer;
//    private volatile boolean backpressureActive = false;
//
//    @Data
//    @AllArgsConstructor
//    public static class ClientInstanceInfo {
//        private String appName;
//        private String instanceId;
//        private int activePartitions;
//        private String logLevel;
//        private long lastHeartbeatEpochMs;
//    }
//
//    @PostConstruct
//    public void init() throws IOException {
//        Files.createDirectories(ChronicleConstants.controlQueuePath(baseDir));
//        this.controlQueue = SingleChronicleQueueBuilder
//                .binary(ChronicleConstants.controlQueuePath(baseDir).toFile())
//                .rollCycle(RollCycles.FAST_HOURLY)
//                .build();
//        this.controlTailer = controlQueue.createTailer();
//    }
//
//    @Scheduled(fixedDelay = 500)
//    public void pollControlQueue() {
//        if (controlTailer == null) return;
//        ControlMessage msg = new ControlMessage();
//        while (controlTailer.readBytes(msg)) {
//            if (msg.getType() == ControlMessage.Type.HEARTBEAT) {
//                String key = msg.getAppName() + ":" + msg.getInstanceId();
//                registry.put(key, new ClientInstanceInfo(
//                        msg.getAppName(),
//                        msg.getInstanceId(),
//                        msg.getActivePartitions(),
//                        msg.getLogLevel(),
//                        msg.getTimestampEpochMs()
//                ));
//            }
//        }
//    }
//
//    @Scheduled(fixedRate = 3000)
//    public void evictDeadClientsWatchdog() {
//        long now = System.currentTimeMillis();
//        registry.entrySet().removeIf(entry -> {
//            boolean expired = (now - entry.getValue().getLastHeartbeatEpochMs()) > 15_000L;
//            if (expired) {
//                log.warn("Evicting dead client instance {} (heartbeat exceeded 15s)", entry.getKey());
//            }
//            return expired;
//        });
//    }
//
//    @Scheduled(fixedRate = 5000)
//    public void diskAndLagBackpressureWatchdog() {
//        File dir = new File(baseDir);
//        long total = dir.getTotalSpace();
//        long free = dir.getUsableSpace();
//        double usedPct = total > 0 ? ((double) (total - free) / total) * 100.0 : 0.0;
//        long lagBytes = clusterCoordinator.getTotalLagBytes();
//
//        boolean highLoad = usedPct >= diskThresholdPct || lagBytes >= lagBytesThreshold;
//        if (highLoad && !backpressureActive) {
//            backpressureActive = true;
//            log.warn("BACKPRESSURE ENGAGED (disk={}%, lag={}B): Throttling DEBUG/INFO logs across clients.",
//                    String.format("%.1f", usedPct), lagBytes);
//            broadcastControlCommand(ControlMessage.builder()
//                    .type(ControlMessage.Type.SET_THROTTLE)
//                    .timestampEpochMs(System.currentTimeMillis())
//                    .appName("*")
//                    .minAllowedLevel("WARN")
//                    .dropRatio(1.0)
//                    .build());
//        } else if (!highLoad && backpressureActive) {
//            backpressureActive = false;
//            log.info("BACKPRESSURE CLEARED: Restoring normal DEBUG/INFO log ingestion.");
//            broadcastControlCommand(ControlMessage.builder()
//                    .type(ControlMessage.Type.SET_THROTTLE)
//                    .timestampEpochMs(System.currentTimeMillis())
//                    .appName("*")
//                    .minAllowedLevel("TRACE")
//                    .dropRatio(0.0)
//                    .build());
//        }
//    }
//
//    public synchronized void broadcastControlCommand(ControlMessage command) {
//        command.setTimestampEpochMs(System.currentTimeMillis());
//        ExcerptAppender appender = controlQueue.createAppender();
//        appender.writeBytes(command);
//    }
//
//    public Map<String, ClientInstanceInfo> getRegisteredServices() {
//        return Map.copyOf(registry);
//    }
//
//    public boolean isBackpressureActive() {
//        return backpressureActive;
//    }
//
//    @PreDestroy
//    public void shutdown() {
//        if (controlQueue != null) {
//            controlQueue.close();
//        }
//    }
}

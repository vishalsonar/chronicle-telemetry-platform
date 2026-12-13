package io.github.telemetry.client;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.LoggerContext;
import io.github.telemetry.common.ChronicleConstants;
import io.github.telemetry.common.ControlMessage;
import io.github.telemetry.common.EventType;
import io.github.telemetry.common.TelemetryRecord;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import net.openhft.chronicle.queue.ChronicleQueue;
import net.openhft.chronicle.queue.ExcerptAppender;
import net.openhft.chronicle.queue.ExcerptTailer;
import net.openhft.chronicle.queue.RollCycles;
import net.openhft.chronicle.queue.impl.single.SingleChronicleQueueBuilder;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Slf4j
@Component
public class ChronicleClientPublisher {

    @Getter
    private static volatile ChronicleClientPublisher instance;

    @Value("${chronicle.base-dir:/var/chronicle}")
    private String baseDir;

    @Value("${spring.application.name:unknown-service}")
    private String appName;

    @Value("${chronicle.partitions:1}")
    private int initialPartitions;

    @Getter
    private final String instanceId = UUID.randomUUID().toString().substring(0, 8);

    private final AtomicInteger activePartitions = new AtomicInteger(1);
    private final AtomicInteger roundRobin = new AtomicInteger(0);
    private final ConcurrentHashMap<Integer, ChronicleQueue> partitionQueues = new ConcurrentHashMap<>();
    private final ThreadLocal<ConcurrentHashMap> threadLocalAppenders = ThreadLocal.withInitial(ConcurrentHashMap::new);

    private final AtomicReference<String> currentLogLevel = new AtomicReference<>("INFO");
    private final AtomicReference<String> minAllowedLevel = new AtomicReference<>("TRACE");
    private volatile double dropRatio = 0.0;

    private ChronicleQueue controlQueue;
    private ScheduledExecutorService scheduler;

    @PostConstruct
    public void init() throws IOException {
        Files.createDirectories(ChronicleConstants.streamsPath(baseDir));
        Files.createDirectories(ChronicleConstants.controlQueuePath(baseDir));

        this.controlQueue = SingleChronicleQueueBuilder
                .binary(ChronicleConstants.controlQueuePath(baseDir).toFile())
                .rollCycle(RollCycles.FAST_HOURLY)
                .build();

        resizePartitions(Math.max(1, initialPartitions));
        instance = this;

        this.scheduler = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "chronicle-client-ctrl");
            t.setDaemon(true);
            return t;
        });

        // Send heartbeats every 4 seconds (server evicts after 15s)
        scheduler.scheduleAtFixedRate(this::sendHeartbeat, 0, 4, TimeUnit.SECONDS);
        // Poll control queue for dynamic commands
        scheduler.scheduleWithFixedDelay(this::pollControlQueue, 500, 500, TimeUnit.MILLISECONDS);
    }

    public synchronized void resizePartitions(int targetPartitions) {
        int target = Math.max(1, targetPartitions);
        int previous = activePartitions.get();

        // Provision new partitions
        for (int p = 0; p < target; p++) {
            partitionQueues.computeIfAbsent(p, this::openPartitionQueue);
        }
        activePartitions.set(target);

        // Retire excess partitions cleanly by placing .draining marker
        if (target < previous) {
            for (int p = target; p < previous; p++) {
                ChronicleQueue q = partitionQueues.remove(p);
                if (q != null) {
                    q.close();
                }
                Path dir = ChronicleConstants.streamsPath(baseDir)
                        .resolve(ChronicleConstants.partitionFolderName(appName, p));
                try {
                    if (Files.exists(dir)) {
                        Files.writeString(dir.resolve(ChronicleConstants.DRAINING_MARKER_FILE),
                                String.valueOf(System.currentTimeMillis()));
                    }
                } catch (IOException ignored) {
                }
            }
        }
    }

    private ChronicleQueue openPartitionQueue(int partition) {
        Path dir = ChronicleConstants.streamsPath(baseDir)
                .resolve(ChronicleConstants.partitionFolderName(appName, partition));
        try {
            Files.createDirectories(dir);
            Files.deleteIfExists(dir.resolve(ChronicleConstants.DRAINING_MARKER_FILE));
        } catch (IOException e) {
            throw new IllegalStateException("Failed creating partition directory: " + dir, e);
        }
        return SingleChronicleQueueBuilder.binary(dir.toFile())
                .rollCycle(RollCycles.FAST_HOURLY)
                .build();
    }

    public void publish(TelemetryRecord record) {
        if (shouldThrottle(record)) {
            return;
        }
        record.setAppName(appName);
        record.setInstanceId(instanceId);
        if (record.getTimestampEpochMs() == 0L) {
            record.setTimestampEpochMs(System.currentTimeMillis());
        }

        int count = activePartitions.get();
        int partition = Math.floorMod(roundRobin.getAndIncrement(), count);
        ChronicleQueue queue = partitionQueues.get(partition);
        if (queue == null) {
            queue = partitionQueues.computeIfAbsent(partition, this::openPartitionQueue);
        }

        Map<Integer, ExcerptAppender> appenderMap = threadLocalAppenders.get();
        ExcerptAppender appender = appenderMap.get(partition);
        if (appender == null) {
            appender = queue.createAppender();
            appenderMap.put(partition, appender);
        }

        synchronized (appender) {
            appender.writeBytes(record);
        }
    }

    public void publishMetric(String name, double value, Map<String, String> tags) {
        publish(TelemetryRecord.builder()
                .eventType(EventType.METRIC)
                .timestampEpochMs(System.currentTimeMillis())
                .metricName(name)
                .metricValue(value)
                .mdc(tags != null ? tags : Map.of())
                .build());
    }

    public void publishAudit(String eventId, String actionJson) {
        Map<String, String> mdc = MDC.getCopyOfContextMap();
        publish(TelemetryRecord.builder()
                .eventType(EventType.AUDIT)
                .timestampEpochMs(System.currentTimeMillis())
                .eventId(eventId != null ? eventId : UUID.randomUUID().toString())
                .level("AUDIT")
                .message(actionJson)
                .mdc(mdc != null ? mdc : Map.of())
                .build());
    }

    private boolean shouldThrottle(TelemetryRecord record) {
        if (record.getEventType() != EventType.LOG) {
            return false; // Never drop METRIC or AUDIT
        }
        String lvl = record.getLevel();
        if ("WARN".equalsIgnoreCase(lvl) || "ERROR".equalsIgnoreCase(lvl)) {
            return false; // Always preserve WARN and ERROR
        }
        String min = minAllowedLevel.get();
        if ("WARN".equalsIgnoreCase(min) || "ERROR".equalsIgnoreCase(min)) {
            return true;
        }
        return dropRatio > 0.0 && ThreadLocalRandom.current().nextDouble() < dropRatio;
    }

    private void sendHeartbeat() {
        try {
            ExcerptAppender appender = controlQueue.createAppender();
            ControlMessage hb = ControlMessage.builder()
                    .type(ControlMessage.Type.HEARTBEAT)
                    .timestampEpochMs(System.currentTimeMillis())
                    .appName(appName)
                    .instanceId(instanceId)
                    .activePartitions(activePartitions.get())
                    .logLevel(currentLogLevel.get())
                    .build();
            appender.writeBytes(hb);
        } catch (Exception ignored) {
        }
    }

    private ExcerptTailer controlTailer;

    private void pollControlQueue() {
        try {
            if (controlTailer == null) {
                controlTailer = controlQueue.createTailer().toEnd();
            }
            ControlMessage msg = new ControlMessage();
            while (controlTailer.readBytes(msg)) {
                if (msg.getAppName() != null && !msg.getAppName().equals(appName) && !"*".equals(msg.getAppName())) {
                    continue;
                }
                switch (msg.getType()) {
                    case SET_LOG_LEVEL -> applyLogLevel(msg.getLogLevel());
                    case SET_THROTTLE -> {
                        if (msg.getMinAllowedLevel() != null) {
                            minAllowedLevel.set(msg.getMinAllowedLevel());
                        }
                        this.dropRatio = msg.getDropRatio();
                    }
                    case SET_PARTITIONS -> {
                        if (msg.getActivePartitions() > 0) {
                            resizePartitions(msg.getActivePartitions());
                        }
                    }
                    default -> {
                    }
                }
            }
        } catch (Exception ignored) {
        }
    }

    private void applyLogLevel(String levelStr) {
        if (levelStr == null) return;
        currentLogLevel.set(levelStr.toUpperCase());
        if (LoggerFactory.getILoggerFactory() instanceof LoggerContext ctx) {
            ctx.getLogger(org.slf4j.Logger.ROOT_LOGGER_NAME).setLevel(Level.toLevel(levelStr, Level.INFO));
        }
    }

    @PreDestroy
    public void shutdown() {
        instance = null;
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
        partitionQueues.values().forEach(ChronicleQueue::close);
        if (controlQueue != null) {
            controlQueue.close();
        }
    }
}

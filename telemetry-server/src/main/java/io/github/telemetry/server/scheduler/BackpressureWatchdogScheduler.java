package io.github.telemetry.server.scheduler;

import io.github.telemetry.common.ControlMessage;
import io.github.telemetry.server.data.BackpressureState;
import io.github.telemetry.server.data.ClusterRuntimeState;
import io.github.telemetry.server.interfaces.ControlCommandBroadcaster;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.File;

@Slf4j
@Component
public class BackpressureWatchdogScheduler {

    @Value("${chronicle.base-dir:$(pwd)/chronicle}")
    private String baseDir;

    @Value("${chronicle.backpressure.disk-usage-threshold-pct:85.0}")
    private double diskThresholdPct;

    @Value("${chronicle.backpressure.lag-bytes-threshold:104857600}")
    private long lagBytesThreshold;

    @Autowired
    private ClusterRuntimeState runtimeState;

    @Autowired
    private BackpressureState backpressureState;

    @Autowired
    private ControlCommandBroadcaster controlCommandBroadcaster;

    @Scheduled(fixedRate = 5000)
    public void runDiskAndLagWatchdog() {
        double usedPct = calculateDiskUsagePct();
        long lagBytes = getTotalLagBytes();
        boolean highLoad = isHighLoad(usedPct, lagBytes);
        if (highLoad && backpressureState.engageIfInactive()) {
            log.warn("BACKPRESSURE ENGAGED (disk={}%, lag={}B): Throttling DEBUG/INFO logs across clients.", String.format("%.1f", usedPct), lagBytes);
            publishThrottleCommand("WARN", 1.0);
        } else if (!highLoad && backpressureState.clearIfActive()) {
            log.info("BACKPRESSURE CLEARED: Restoring normal DEBUG/INFO log ingestion.");
            publishThrottleCommand("TRACE", 0.0);
        }
    }

    private double calculateDiskUsagePct() {
        File dir = new File(baseDir);
        long total = dir.getTotalSpace();
        long free = dir.getUsableSpace();
        return total > 0 ? ((double) (total - free) / total) * 100.0 : 0.0;
    }

    private boolean isHighLoad(double usedPct, long lagBytes) {
        return usedPct >= diskThresholdPct || lagBytes >= lagBytesThreshold;
    }

    private void publishThrottleCommand(String minAllowedLevel, double dropRatio) {
        controlCommandBroadcaster.broadcast(ControlMessage.builder()
                .type(ControlMessage.Type.SET_THROTTLE)
                .appName("*")
                .minAllowedLevel(minAllowedLevel)
                .dropRatio(dropRatio)
                .build());
    }

    public long getTotalLagBytes() {
        return runtimeState.ownedWorkers().values().stream()
                .mapToLong(w -> w.getUnconsumedBytesEstimate().get())
                .sum();
    }
}

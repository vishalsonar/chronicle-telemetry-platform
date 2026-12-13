package io.github.telemetry.server.data;

public record ClientInstanceInfo(
        String appName,
        String instanceId,
        int activePartitions,
        String logLevel,
        long lastHeartbeatEpochMs
) {
}

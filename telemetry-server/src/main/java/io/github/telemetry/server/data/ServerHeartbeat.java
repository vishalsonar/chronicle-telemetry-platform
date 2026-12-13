package io.github.telemetry.server.data;

public record ServerHeartbeat(
        String serverId,
        long timestampEpochMs,
        int ownedPartitions
) {
    public static ServerHeartbeat empty() {
        return new ServerHeartbeat("", 0L, 0);
    }
}


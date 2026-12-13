package io.github.telemetry.common;

import java.nio.file.Path;

public final class ChronicleConstants {
    private ChronicleConstants() {}

    public static final String DEFAULT_BASE_DIR = "$(pwd)/chronicle";
    public static final String STREAMS_DIR = "streams";
    public static final String CONTROL_QUEUE_DIR = "control-queue";
    public static final String CLUSTER_DIR = "cluster";

    public static final String OWNER_LOCK_FILE = ".owner.lock";
    public static final String DRAINING_MARKER_FILE = ".draining";
    public static final String CENTRAL_TAILER_NAME = "central-consumer";

    public static Path streamsPath(String baseDir) {
        return Path.of(baseDir, STREAMS_DIR);
    }

    public static Path controlQueuePath(String baseDir) {
        return Path.of(baseDir, CONTROL_QUEUE_DIR);
    }

    public static Path clusterPath(String baseDir) {
        return Path.of(baseDir, CLUSTER_DIR);
    }

    public static String partitionFolderName(String appName, int partition) {
        return appName + "__p" + partition;
    }
}

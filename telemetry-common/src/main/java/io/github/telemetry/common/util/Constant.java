package io.github.telemetry.common.util;

import org.slf4j.event.Level;

import java.nio.file.StandardOpenOption;
import java.util.Map;

public final class Constant {

    private Constant() {
    }

    // Telemetry Client Constant
    public static final String CLIENT_PROPERTIES_FILE_NAME = "telemetry-client-defaults.properties";
    public static final String LOGGING_PREFIX = "logging.";
    public static final String LOGGING_CONFIG_FILE_NAME = "logging.config";
    public static final String LOCK_FILE_NAME = ".lock";
    public static final String META_FILE_NAME = "meta.config";

    public static final String APPENDER_NAME = "TELEMETRY_CHRONICLE";
    public static final String PROP_BASE_DIR = "telemetry.client.queue.dir.base";
    public static final String DEFAULT_BASE_DIR = "chronicle";
    public static final String PROP_STREAM_DIR = "telemetry.client.queue.dir.stream";
    public static final String DEFAULT_STREAM_DIR = "stream";
    public static final String PROP_ROLL_CYCLE = "telemetry.client.queue.roll-cycle";
    public static final String DEFAULT_ROLL_CYCLE = "DAILY";
    public static final String PROP_CLIENT_ENABLED = "telemetry.client.enabled";

    public static final String PROP_SPRING_APPLICATION_NAME = "spring.application.name";
    public static final String PROP_CLIENT_QUEUE_ROLL_CYCLE = "telemetry.client.queue.roll-cycle";

    // Telemetry Server Constant
    public static final Map<String, Level> LEVEL_LOOKUP = Map.ofEntries(
            Map.entry(Level.TRACE.name(), Level.TRACE),
            Map.entry(Level.DEBUG.name(), Level.DEBUG),
            Map.entry(Level.INFO.name(), Level.INFO),
            Map.entry(Level.WARN.name(), Level.WARN),
            Map.entry(Level.ERROR.name(), Level.ERROR),
            Map.entry("WARNING", Level.WARN),
            Map.entry("SEVERE", Level.ERROR)
    );

    public static final StandardOpenOption[] OPEN_OPTIONS = {StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE};
    public static final String DEFAULT_LOG_PATTERN = "%d{yyyy-MM-dd HH:mm:ss.SSS} %-5level [%thread] %logger{36} traceId=%X{traceId:-} orderId=%X{orderId:-} - %msg%n";
    public static final String RAW_MESSAGE_PATTERN = "%msg%n";

    public static final String PROP_FILE_NAME = "logging.file.name";
    public static final String PROP_FILE_PATTERN = "logging.logback.rollingpolicy.file-name-pattern";
    public static final String PROP_FILE_PATTERN_LAYOUT = "logging.pattern.file";
    public static final String PROP_LEVEL_PREFIX = "logging.level.";
    public static final String PROP_LEVEL_ROOT = "logging.level.root";
    public static final String PROP_MAX_FILE_SIZE = "logging.logback.rollingpolicy.max-file-size";
    public static final String PROP_MAX_HISTORY = "logging.logback.rollingpolicy.max-history";
    public static final String PROP_TOTAL_SIZE_CAP = "logging.logback.rollingpolicy.total-size-cap";
    public static final String DEFAULT_MAX_FILE_SIZE = "100MB";
    public static final String DEFAULT_MAX_HISTORY = "14";
    public static final String DEFAULT_TOTAL_SIZE_CAP = "2GB";
    public static final String APPENDER_FILE = "FILE";

}

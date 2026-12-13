package io.github.telemetry.server.service;

import io.github.telemetry.common.TelemetryRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

@Service
public class LogRoutingService {

    private static final Logger ROUTED_LOGGER = LoggerFactory.getLogger("ROUTED_APP_LOG");
    private static final DateTimeFormatter ISO_FMT = DateTimeFormatter.ISO_INSTANT.withZone(ZoneOffset.UTC);

    public void routeLog(TelemetryRecord record) {
        String appName = record.getAppName() != null ? record.getAppName() : "unknown-app";
        try {
            if (record.getMdc() != null) {
                record.getMdc().forEach(MDC::put);
            }
            MDC.put("appName", appName);
            MDC.put("instanceId", record.getInstanceId() != null ? record.getInstanceId() : "-");
            MDC.put("origTimestamp", ISO_FMT.format(Instant.ofEpochMilli(record.getTimestampEpochMs())));
            MDC.put("origLevel", record.getLevel() != null ? record.getLevel() : "INFO");
            MDC.put("origThread", record.getThreadName() != null ? record.getThreadName() : "-");
            MDC.put("origLogger", record.getLoggerName() != null ? record.getLoggerName() : "-");

            String msg = record.getMessage() != null ? record.getMessage() : "";
            String lvl = record.getLevel() != null ? record.getLevel().toUpperCase() : "INFO";
            switch (lvl) {
                case "ERROR" -> ROUTED_LOGGER.error(msg);
                case "WARN" -> ROUTED_LOGGER.warn(msg);
                case "DEBUG" -> ROUTED_LOGGER.debug(msg);
                case "TRACE" -> ROUTED_LOGGER.trace(msg);
                default -> ROUTED_LOGGER.info(msg);
            }
        } finally {
            MDC.clear();
        }
    }
}

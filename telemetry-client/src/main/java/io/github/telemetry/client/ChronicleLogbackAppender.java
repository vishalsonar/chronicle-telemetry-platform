package io.github.telemetry.client;

import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.github.telemetry.common.EventType;
import io.github.telemetry.common.TelemetryRecord;

import java.util.HashMap;

public class ChronicleLogbackAppender extends AppenderBase<ILoggingEvent> {

    @Override
    protected void append(ILoggingEvent event) {
        ChronicleClientPublisher publisher = ChronicleClientPublisher.getInstance();
        if (publisher == null) {
            return;
        }
        TelemetryRecord record = TelemetryRecord.builder()
                .eventType(EventType.LOG)
                .timestampEpochMs(event.getTimeStamp())
                .level(event.getLevel().toString())
                .loggerName(event.getLoggerName())
                .threadName(event.getThreadName())
                .message(event.getFormattedMessage())
                .mdc(event.getMDCPropertyMap() != null ? new HashMap<>(event.getMDCPropertyMap()) : new HashMap<>())
                .build();
        publisher.publish(record);
    }
}

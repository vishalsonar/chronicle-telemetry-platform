package io.github.telemetry.common;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesMarshallable;
import net.openhft.chronicle.bytes.BytesOut;
import net.openhft.chronicle.core.io.IORuntimeException;

import java.util.HashMap;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class TelemetryRecord implements BytesMarshallable {

    private EventType eventType;
    private long timestampEpochMs;
    private String appName;
    private String instanceId;
    private String level;        // TRACE, DEBUG, INFO, WARN, ERROR
    private String loggerName;
    private String threadName;
    private String message;      // Also JSON payload for AUDIT
    private String metricName;   // Used for METRIC
    private double metricValue;  // Used for METRIC
    private String eventId;      // Idempotency key for AUDIT
    @Builder.Default
    private Map<String, String> mdc = new HashMap<>();

    @Override
    public void writeMarshallable(BytesOut<?> bytes) {
        bytes.writeByte(eventType != null ? eventType.code() : EventType.LOG.code());
        bytes.writeLong(timestampEpochMs);
        bytes.writeUtf8(appName);
        bytes.writeUtf8(instanceId);
        bytes.writeUtf8(level);
        bytes.writeUtf8(loggerName);
        bytes.writeUtf8(threadName);
        bytes.writeUtf8(message);
        bytes.writeUtf8(metricName);
        bytes.writeDouble(metricValue);
        bytes.writeUtf8(eventId);

        if (mdc == null || mdc.isEmpty()) {
            bytes.writeInt(0);
        } else {
            bytes.writeInt(mdc.size());
            for (Map.Entry<String, String> entry : mdc.entrySet()) {
                bytes.writeUtf8(entry.getKey());
                bytes.writeUtf8(entry.getValue());
            }
        }
    }

    @Override
    public void readMarshallable(BytesIn<?> bytes) throws IORuntimeException {
        this.eventType = EventType.fromCode(bytes.readByte());
        this.timestampEpochMs = bytes.readLong();
        this.appName = bytes.readUtf8();
        this.instanceId = bytes.readUtf8();
        this.level = bytes.readUtf8();
        this.loggerName = bytes.readUtf8();
        this.threadName = bytes.readUtf8();
        this.message = bytes.readUtf8();
        this.metricName = bytes.readUtf8();
        this.metricValue = bytes.readDouble();
        this.eventId = bytes.readUtf8();

        int mdcSize = bytes.readInt();
        if (this.mdc == null) {
            this.mdc = new HashMap<>(Math.max(mdcSize, 4));
        } else {
            this.mdc.clear();
        }
        for (int i = 0; i < mdcSize; i++) {
            String k = bytes.readUtf8();
            String v = bytes.readUtf8();
            if (k != null) {
                this.mdc.put(k, v != null ? v : "");
            }
        }
    }
}
